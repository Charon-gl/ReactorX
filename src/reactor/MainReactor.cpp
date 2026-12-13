#include "reactor/MainReactor.hpp"
#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <string>
#include <unordered_set>
#include <utility>
#include <arpa/inet.h>
#include <sys/eventfd.h>
#include "utils/CpuAffinity.hpp"
#include "utils/Err_Manager.hpp"


namespace
{
[[noreturn]] void affinity_fatal(const std::string& message)
{
    std::cerr << "[MainReactor] affinity error: " << message << std::endl;
    std::exit(1);
}
}


/*-------------MainReactor--------------*/
MainReactor::MainReactor(uint16_t port, int core_num, Dispatcher& dispatcher,
                         AffinityConfig affinity)
    : affinity_(std::move(affinity))
{
    sub_reactor_threads.reserve(core_num);
    sub_reactors.reserve(core_num);
    active_listeners.reserve(MAX_PER_CONNECTION);

    resolve_affinity(core_num);

    // subreactor
    for (int i = 0; i < core_num; ++i)
    {
        add_sub_reactor(std::ref(dispatcher), static_cast<uint32_t>(i));
    }
    
    // 开一个listener
    auto res = add_listener(port);
    if(!res)
        exit(1);    // 初始化失败，直接终止程序
    
    round_ptr = sub_reactors.begin();
}

void MainReactor::run()
{
    if (!pin_current_thread(affinity_.main_cpus))
    {
        affinity_fatal("failed to pin main reactor thread to "
                       + cpu_list_to_string(affinity_.main_cpus)
                       + ": " + std::strerror(errno));
    }

    ReactorBase::run();
}

void MainReactor::resolve_affinity(int core_num)
{
    std::vector<int> allowed = current_allowed_cpus();
    if (allowed.empty())
        affinity_fatal("cannot read allowed CPU set");

    std::unordered_set<int> allowed_set(allowed.begin(), allowed.end());

    auto validate_cpu = [&allowed_set](int cpu)
    {
        if (allowed_set.find(cpu) == allowed_set.end())
        {
            affinity_fatal("cpu " + std::to_string(cpu)
                           + " is outside the process allowed CPU set");
        }
    };

    if (affinity_.main_cpus.empty())
        affinity_.main_cpus.push_back(allowed.front());

    for (int cpu : affinity_.main_cpus)
        validate_cpu(cpu);

    if (affinity_.sub_cpus.empty())
    {
        for (int cpu : allowed)
        {
            if (std::find(affinity_.main_cpus.begin(),
                          affinity_.main_cpus.end(), cpu) != affinity_.main_cpus.end())
                continue;

            affinity_.sub_cpus.push_back(cpu);
            if (static_cast<int>(affinity_.sub_cpus.size()) == core_num)
                break;
        }
    }

    if (static_cast<int>(affinity_.sub_cpus.size()) != core_num)
    {
        affinity_fatal("need exactly " + std::to_string(core_num)
                       + " sub reactor CPUs, got "
                       + std::to_string(affinity_.sub_cpus.size()));
    }

    std::unordered_set<int> used;
    for (int cpu : affinity_.main_cpus)
    {
        if (!used.insert(cpu).second)
            affinity_fatal("duplicate main cpu " + std::to_string(cpu));
    }

    for (int cpu : affinity_.sub_cpus)
    {
        validate_cpu(cpu);
        if (!used.insert(cpu).second)
            affinity_fatal("duplicate cpu " + std::to_string(cpu)
                           + " between main and sub reactors");
    }
}

void MainReactor::round_dispatch(int fd)
{
    round_ptr->second->dispatch_event(NewConnectionEvent{fd});
    update_round_ptr();
}

void MainReactor::update_round_ptr()
{
    ++round_ptr;
    if (round_ptr == sub_reactors.end())    // 说明迭代器失效/轮询到最后一个了
        round_ptr = sub_reactors.begin();
}

void MainReactor::add_sub_reactor(Dispatcher& dispatcher, uint32_t sub_index)
{
    uint32_t num = reactor_counter.get();
    const int sub_cpu = affinity_.sub_cpus[sub_index];

    auto subreactor = std::make_unique<SubReactor>(num, dispatcher);
    subreactor->set_call_main_reactor([this](ReactorFatalEvent event) { 
        dispatch_event(event); 
    });
    std::thread t([subreactor = subreactor.get(), sub_cpu] {
        if (!pin_current_thread(sub_cpu))
        {
            affinity_fatal("failed to pin sub reactor " + std::to_string(sub_cpu)
                           + ": " + std::strerror(errno));
        }
        subreactor->run(); 
    });
    
    sub_reactor_threads.emplace(num, std::make_unique<std::thread>(std::move(t)));
    sub_reactors.emplace(num, std::move(subreactor));
    reactor_counter.inc();
    round_ptr = sub_reactors.begin();
}

bool MainReactor::add_listener(uint16_t port)
{
    // 初始化,然后加入active_listeners
    auto acceptor = std::make_unique<Acceptor>(this);
    int lfd  = acceptor->init_listen_fd(port);
    if(lfd == -1) 
        return false;

    auto channel = try_get_channel(lfd);
    acceptor->activate(channel);
    active_listeners.emplace(lfd, std::move(acceptor));

    return true;
}

void MainReactor::remove_listener(int fd, CloseReason reason, int err_no)
{
    auto it = active_listeners.find(fd);
    if(it != active_listeners.end() && it->second)
    {
        unregister_channel(fd);
        active_listeners.erase(it);
    }

    if(active_listeners.empty())        // 已经没有acceptor了，程序退出，若是调用自reactor_fatal_event，则stop_epoll不会改变fatal_error
        stop_epoll(); 
}

void MainReactor::reactor_close_event(uint32_t reactor_id, int err_no)
{
    auto it = sub_reactors.find(reactor_id);
    if(it == sub_reactors.end())
        return;
        
    // 记录日志

    sub_reactor_threads[reactor_id]->join();
    sub_reactors.erase(it);
    sub_reactor_threads.erase(reactor_id);
    
    round_ptr = sub_reactors.begin();

    if(sub_reactor_threads.empty())         // 已经没有subreactor了，因此也需要全站关闭
    {
        stop_epoll();
    }
}

void MainReactor::reactor_fatal_event()
{
    // 先停止所有listener
    if(!active_listeners.empty())
    {
        std::vector<int> listeners;
        listeners.reserve(active_listeners.size());
    
        for (const auto &i : active_listeners)
            listeners.push_back(i.first);
    
        for(int fd : listeners)
            remove_listener(fd, CloseReason::EPOLL_FATAL, fatal_errno);
    }

    // 再停止从reactor
    for (auto &i : sub_reactors)
    {
        i.second->dispatch_event(ReactorFatalEvent{i.first, fatal_errno});
    }
    for(auto& i : sub_reactor_threads)
        i.second->join();

    sub_reactors.clear();
    sub_reactor_threads.clear();
}


MainReactor::~MainReactor()
{
    reactor_fatal_event();      // 若是mainreator因为acceptor或subreactor耗尽导致的全站关闭，则会从这里进行资源回收
}

