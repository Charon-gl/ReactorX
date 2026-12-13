// rebenchmark 纯 TCP Benchmark 服务端
// 固定拓扑：1 MainReactor + 4 SubReactor；Async 追加 4 Worker。
#include "reactor/MainReactor.hpp"
#include "net/Dispatcher.hpp"
#include "core/ReactorEvent.hpp"
#include "utils/CpuAffinity.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <memory>
#include <mutex>
#include <queue>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include <sys/resource.h>
#include <time.h>
#include <unistd.h>

namespace
{
constexpr size_t kMaxWorkers = 16;

struct TokenHash
{
    size_t operator()(const ConnectionToken& token) const noexcept
    {
        size_t h = std::hash<uint32_t>{}(token.reactor_id);
        h = h * 0x9e3779b97f4a7c15ULL + std::hash<uint32_t>{}(token.slot);
        h = h * 0x9e3779b97f4a7c15ULL + std::hash<uint64_t>{}(token.generation);
        return h;
    }
};

struct ServerOptions
{
    uint16_t port = 17000;
    int sub = 4;
    std::string model = "sync";
    int workers = 4;
    std::string protocol = "raw";
    size_t frame_size = 0;
    bool sink = false;
    std::string stats_file;

    std::vector<int> main_cpus{0};
    std::vector<int> sub_cpus{2, 4, 6, 8};
    std::vector<int> worker_cpus{12, 13, 14, 15};
};

struct WorkQueue
{
    std::queue<std::function<void()>> tasks;
    std::mutex mutex;
    std::condition_variable cv;
    bool stopping = false;
};

thread_local std::unordered_map<ConnectionToken, std::string, TokenHash> tls_frame_buffers;

uint64_t now_ns()
{
    timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL + ts.tv_nsec;
}

uint64_t process_cpu_ns()
{
    timespec ts;
    clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL + ts.tv_nsec;
}

struct TcpSnapshot
{
    uint64_t established = 0;
    uint64_t tx_queue_bytes = 0;
    uint64_t rx_queue_bytes = 0;
};

TcpSnapshot read_tcp_snapshot(uint16_t server_port)
{
    TcpSnapshot snapshot;
    std::ifstream in("/proc/net/tcp");
    std::string line;
    if (!in || !std::getline(in, line))
        return snapshot;

    while (std::getline(in, line))
    {
        std::istringstream row(line);
        std::string slot;
        std::string local;
        std::string remote;
        std::string state;
        std::string queues;
        if (!(row >> slot >> local >> remote >> state >> queues))
            continue;
        if (state != "01") // TCP_ESTABLISHED
            continue;

        const size_t colon = local.rfind(':');
        if (colon == std::string::npos)
            continue;

        try
        {
            const uint64_t port = std::stoull(local.substr(colon + 1),
                                               nullptr, 16);
            if (port != server_port)
                continue;

            const size_t queue_colon = queues.find(':');
            if (queue_colon == std::string::npos)
                continue;
            const uint64_t tx = std::stoull(queues.substr(0, queue_colon),
                                            nullptr, 16);
            const uint64_t rx = std::stoull(queues.substr(queue_colon + 1),
                                            nullptr, 16);
            ++snapshot.established;
            snapshot.tx_queue_bytes += tx;
            snapshot.rx_queue_bytes += rx;
        }
        catch (...)
        {
            continue;
        }
    }
    return snapshot;
}

void raise_nofile()
{
    rlimit limit{};
    if (getrlimit(RLIMIT_NOFILE, &limit) == 0)
        setrlimit(RLIMIT_NOFILE, &limit);
}

bool parse_cpu_list(const std::string& text, std::vector<int>& cpus)
{
    cpus.clear();
    std::stringstream ss(text);
    std::string item;
    while (std::getline(ss, item, ','))
    {
        if (item.empty())
            return false;
        try
        {
            size_t pos = 0;
            int cpu = std::stoi(item, &pos);
            if (pos != item.size() || cpu < 0)
                return false;
            cpus.push_back(cpu);
        }
        catch (...)
        {
            return false;
        }
    }
    return !cpus.empty();
}

void usage(const char* argv0)
{
    std::cout
        << "Usage: " << argv0 << " [options]\n"
        << "  --port <n>             listen port (default 17000)\n"
        << "  --sub <n>              sub reactors, must be 4 (default 4)\n"
        << "  --model <sync|async>   execution model (default sync)\n"
        << "  --workers <n>          async workers (default 4)\n"
        << "  --protocol <raw|frame> protocol (default raw)\n"
        << "  --frame-size <n>       fixed frame size for frame protocol\n"
        << "  --sink                 read and discard (calibration only)\n"
        << "  --stats-file <path>    write JSONL server stats\n"
        << "  --main-cpu <list>      main reactor cpus, e.g. 0\n"
        << "  --sub-cpus <list>      sub reactor cpus, e.g. 2,4,6,8\n"
        << "  --worker-cpus <list>   worker cpus, e.g. 12,13,14,15\n";
}
namespace
{
bool parse_args(int argc, char** argv, ServerOptions& options)
{
    for (int i = 1; i < argc; ++i)
    {
        std::string arg = argv[i];
        auto next = [&](const char* name) -> const char*
        {
            if (i + 1 >= argc)
            {
                std::cerr << "missing value for " << name << "\n";
                return nullptr;
            }
            return argv[++i];
        };

        if (arg == "--help" || arg == "-h")
        {
            usage(argv[0]);
            std::exit(0);
        }
        else if (arg == "--port")
        {
            const char* value = next("--port");
            if (!value) return false;
            options.port = static_cast<uint16_t>(std::atoi(value));
        }
        else if (arg == "--sub")
        {
            const char* value = next("--sub");
            if (!value) return false;
            options.sub = std::atoi(value);
        }
        else if (arg == "--model")
        {
            const char* value = next("--model");
            if (!value) return false;
            options.model = value;
        }
        else if (arg == "--workers")
        {
            const char* value = next("--workers");
            if (!value) return false;
            options.workers = std::atoi(value);
        }
        else if (arg == "--protocol")
        {
            const char* value = next("--protocol");
            if (!value) return false;
            options.protocol = value;
        }
        else if (arg == "--frame-size")
        {
            const char* value = next("--frame-size");
            if (!value) return false;
            options.frame_size = static_cast<size_t>(std::strtoull(value, nullptr, 10));
        }
        else if (arg == "--sink")
        {
            options.sink = true;
        }
        else if (arg == "--stats-file")
        {
            const char* value = next("--stats-file");
            if (!value) return false;
            options.stats_file = value;
        }
        else if (arg == "--main-cpu")
        {
            const char* value = next("--main-cpu");
            if (!value || !parse_cpu_list(value, options.main_cpus)) return false;
        }
        else if (arg == "--sub-cpus")
        {
            const char* value = next("--sub-cpus");
            if (!value || !parse_cpu_list(value, options.sub_cpus)) return false;
        }
        else if (arg == "--worker-cpus")
        {
            const char* value = next("--worker-cpus");
            if (!value || !parse_cpu_list(value, options.worker_cpus)) return false;
        }
        else
        {
            std::cerr << "unknown argument: " << arg << "\n";
            return false;
        }
    }

    if (options.sub != 4)
    {
        std::cerr << "--sub must be 4 for this benchmark\n";
        return false;
    }
    if (options.model != "sync" && options.model != "async")
    {
        std::cerr << "--model must be sync or async\n";
        return false;
    }
    if (options.protocol != "raw" && options.protocol != "frame")
    {
        std::cerr << "--protocol must be raw or frame\n";
        return false;
    }
    if (options.protocol == "frame" && options.frame_size == 0)
    {
        std::cerr << "--frame-size is required for frame protocol\n";
        return false;
    }
    if (options.sink && options.protocol != "raw")
    {
        std::cerr << "--sink only supports raw protocol\n";
        return false;
    }
    if (options.workers < 0 || options.workers > static_cast<int>(kMaxWorkers))
    {
        std::cerr << "--workers must be in [0,16]\n";
        return false;
    }
    if (options.model == "async" && options.workers == 0)
    {
        std::cerr << "--workers must be > 0 for async model\n";
        return false;
    }
    if (static_cast<int>(options.sub_cpus.size()) != options.sub)
    {
        std::cerr << "--sub-cpus must contain exactly 4 cpus\n";
        return false;
    }
    if (options.model == "async" && static_cast<int>(options.worker_cpus.size()) != options.workers)
    {
        std::cerr << "--worker-cpus must match --workers\n";
        return false;
    }
    if (options.main_cpus.empty())
    {
        std::cerr << "--main-cpu must not be empty\n";
        return false;
    }
    return true;
}
} // namespace
class BenchmarkServer
{
public:
    explicit BenchmarkServer(ServerOptions options)
        : options_(std::move(options)),
          worker_frames_(static_cast<size_t>(std::max(1, options_.workers)))
    {
        for (auto& value : queue_depth_)
            value.store(0, std::memory_order_relaxed);
        for (auto& value : queue_max_)
            value.store(0, std::memory_order_relaxed);
        if (options_.model == "async")
        {
            queues_.reserve(static_cast<size_t>(options_.workers));
            for (int i = 0; i < options_.workers; ++i)
                queues_.push_back(std::make_unique<WorkQueue>());
        }
    }

    void run()
    {
        dispatcher_.init_mode(options_.model == "async" ? mode::async : mode::sync);
        dispatcher_.set_business_callback([this](ByteStream stream) {
            on_data(std::move(stream));
        });
        dispatcher_.set_close_callback([this](ConnectionToken token) {
            on_close(token);
        });

        start_workers();
        start_stats();

        AffinityConfig affinity;
        affinity.main_cpus = options_.main_cpus;
        affinity.sub_cpus = options_.sub_cpus;

        reactor_ = std::make_unique<MainReactor>(
            options_.port, options_.sub, dispatcher_, affinity);
        reactor_->run();

        stop_stats();
        stop_workers();
    }

private:
    void start_workers()
    {
        if (options_.model != "async")
            return;

        worker_threads_.reserve(static_cast<size_t>(options_.workers));
        for (int i = 0; i < options_.workers; ++i)
            worker_threads_.emplace_back([this, i] { worker_loop(i); });
    }

    void stop_workers()
    {
        for (auto& queue : queues_)
        {
            {
                std::lock_guard<std::mutex> lock(queue->mutex);
                queue->stopping = true;
            }
            queue->cv.notify_one();
        }
        for (auto& thread : worker_threads_)
        {
            if (thread.joinable())
                thread.join();
        }
    }

    void worker_loop(int index)
    {
        if (!pin_current_thread(options_.worker_cpus[static_cast<size_t>(index)]))
        {
            std::cerr << "[server] failed to pin worker " << index
                      << " to cpu " << options_.worker_cpus[static_cast<size_t>(index)]
                      << ": " << std::strerror(errno) << "\n";
            std::exit(1);
        }

        auto& queue = *queues_[static_cast<size_t>(index)];
        while (true)
        {
            std::function<void()> task;
            {
                std::unique_lock<std::mutex> lock(queue.mutex);
                queue.cv.wait(lock, [&queue] {
                    return queue.stopping || !queue.tasks.empty();
                });
                if (queue.stopping && queue.tasks.empty())
                    return;
                task = std::move(queue.tasks.front());
                queue.tasks.pop();
            }
            queue_depth_[static_cast<size_t>(index)].fetch_sub(1, std::memory_order_relaxed);
            task();
        }
    }

    void enqueue(size_t index, std::function<void()> task)
    {
        if (options_.model != "async" || queues_.empty())
            return;

        auto& queue = *queues_[index];
        {
            std::lock_guard<std::mutex> lock(queue.mutex);
            queue.tasks.emplace(std::move(task));
        }
        const size_t depth = queue_depth_[index].fetch_add(1, std::memory_order_relaxed) + 1;
        size_t old = queue_max_[index].load(std::memory_order_relaxed);
        while (depth > old &&
               !queue_max_[index].compare_exchange_weak(old, depth, std::memory_order_relaxed))
        {
        }
        queue.cv.notify_one();
    }

    void on_data(ByteStream stream);
    void on_close(ConnectionToken token);
    void handle_stream(ByteStream stream, std::unordered_map<ConnectionToken, std::string, TokenHash>* frames);
    void send_data(ConnectionToken token, std::string data);

    void start_stats();
    void stop_stats();
    void stats_loop();
    uint64_t read_rss_mb();
    uint64_t count_fds();

private:
    ServerOptions options_;
    Dispatcher dispatcher_;
    std::unique_ptr<MainReactor> reactor_;

    std::vector<std::unique_ptr<WorkQueue>> queues_;
    std::vector<std::thread> worker_threads_;
    std::vector<std::unordered_map<ConnectionToken, std::string, TokenHash>> worker_frames_;

    std::array<std::atomic<size_t>, kMaxWorkers> queue_depth_{};
    std::array<std::atomic<size_t>, kMaxWorkers> queue_max_{};

    std::atomic<uint64_t> bytes_in_{0};
    std::atomic<uint64_t> bytes_out_{0};
    std::atomic<uint64_t> frames_in_{0};
    std::atomic<uint64_t> tasks_{0};

    std::atomic<bool> stats_stop_{false};
    std::thread stats_thread_;
};
void BenchmarkServer::on_data(ByteStream stream)
{
    bytes_in_.fetch_add(stream.data.size(), std::memory_order_relaxed);
    tasks_.fetch_add(1, std::memory_order_relaxed);

    if (options_.sink)
        return;

    if (options_.model == "sync")
    {
        handle_stream(std::move(stream), &tls_frame_buffers);
        return;
    }

    const size_t index = TokenHash{}(stream.token) % static_cast<size_t>(options_.workers);
    enqueue(index, [this, index, stream = std::move(stream)]() mutable {
        handle_stream(std::move(stream), &worker_frames_[index]);
    });
}

void BenchmarkServer::on_close(ConnectionToken token)
{
    if (options_.model == "sync")
    {
        tls_frame_buffers.erase(token);
        return;
    }

    if (queues_.empty())
        return;

    const size_t index = TokenHash{}(token) % static_cast<size_t>(options_.workers);
    enqueue(index, [this, index, token] {
        worker_frames_[index].erase(token);
    });
}

void BenchmarkServer::handle_stream(
    ByteStream stream,
    std::unordered_map<ConnectionToken, std::string, TokenHash>* frames)
{
    if (options_.protocol == "raw")
    {
        send_data(stream.token, std::move(stream.data));
        return;
    }

    auto& buffer = (*frames)[stream.token];
    buffer.append(stream.data);

    const size_t max_buffer = std::max<size_t>(options_.frame_size * 4, 1024 * 1024);
    if (buffer.size() > max_buffer)
    {
        frames->erase(stream.token);
        dispatcher_.submit_operation(Operation{Close_Operation{stream.token}});
        return;
    }

    size_t offset = 0;
    while (buffer.size() - offset >= options_.frame_size)
    {
        std::string frame = buffer.substr(offset, options_.frame_size);
        frames_in_.fetch_add(1, std::memory_order_relaxed);
        send_data(stream.token, std::move(frame));
        offset += options_.frame_size;
    }

    if (offset != 0)
        buffer.erase(0, offset);
}

void BenchmarkServer::send_data(ConnectionToken token, std::string data)
{
    bytes_out_.fetch_add(data.size(), std::memory_order_relaxed);
    dispatcher_.submit_operation(Operation{Send_Operation{token, std::move(data)}});
}
void BenchmarkServer::start_stats()
{
    if (options_.stats_file.empty())
        return;

    stats_stop_.store(false, std::memory_order_relaxed);
    stats_thread_ = std::thread([this] { stats_loop(); });
}

void BenchmarkServer::stop_stats()
{
    if (!stats_thread_.joinable())
        return;

    stats_stop_.store(true, std::memory_order_relaxed);
    stats_thread_.join();
}

void BenchmarkServer::stats_loop()
{
    std::ofstream out(options_.stats_file, std::ios::app);
    if (!out)
    {
        std::cerr << "[server] cannot open stats file: " << options_.stats_file << "\n";
        return;
    }

    uint64_t prev_cpu = process_cpu_ns();
    uint64_t prev_wall = now_ns();

    while (!stats_stop_.load(std::memory_order_relaxed))
    {
        std::this_thread::sleep_for(std::chrono::seconds(1));
        const uint64_t wall = now_ns();
        const uint64_t cpu = process_cpu_ns();

        const double wall_delta = static_cast<double>(wall - prev_wall);
        const double cpu_pct = wall_delta > 0.0
            ? 100.0 * static_cast<double>(cpu - prev_cpu) / wall_delta
            : 0.0;
        prev_cpu = cpu;
        prev_wall = wall;

        out << "{"
            << "\"ts_ns\":" << wall
            << ",\"bytes_in\":" << bytes_in_.load(std::memory_order_relaxed)
            << ",\"bytes_out\":" << bytes_out_.load(std::memory_order_relaxed)
            << ",\"frames_in\":" << frames_in_.load(std::memory_order_relaxed)
            << ",\"tasks\":" << tasks_.load(std::memory_order_relaxed)
            << ",\"worker_queue_now\":[";

        const int workers = options_.model == "async" ? options_.workers : 0;
        for (int i = 0; i < workers; ++i)
        {
            if (i) out << ',';
            out << queue_depth_[static_cast<size_t>(i)].load(std::memory_order_relaxed);
        }
        out << "],\"worker_queue_max\":[";
        for (int i = 0; i < workers; ++i)
        {
            if (i) out << ',';
            out << queue_max_[static_cast<size_t>(i)].load(std::memory_order_relaxed);
        }
        const TcpSnapshot tcp = read_tcp_snapshot(options_.port);
        out << "]"
            << ",\"server_conns_established\":" << tcp.established
            << ",\"server_tcp_tx_queue_kb\":"
            << (tcp.tx_queue_bytes / 1024)
            << ",\"server_tcp_rx_queue_kb\":"
            << (tcp.rx_queue_bytes / 1024)
            << ",\"rss_mb\":" << read_rss_mb()
            << ",\"fds\":" << count_fds()
            << ",\"process_cpu_pct\":" << cpu_pct
            << "}\n";
        out.flush();
    }
}

uint64_t BenchmarkServer::read_rss_mb()
{
    std::ifstream in("/proc/self/status");
    std::string line;
    while (std::getline(in, line))
    {
        if (line.rfind("VmRSS:", 0) == 0)
        {
            std::stringstream ss(line.substr(6));
            uint64_t kb = 0;
            ss >> kb;
            return kb / 1024;
        }
    }
    return 0;
}

uint64_t BenchmarkServer::count_fds()
{
    uint64_t count = 0;
    try
    {
        for (const auto& entry : std::filesystem::directory_iterator("/proc/self/fd"))
        {
            (void)entry;
            ++count;
        }
    }
    catch (...)
    {
        return 0;
    }
    return count;
}

} // namespace

int main(int argc, char** argv)
{
    raise_nofile();

    ServerOptions options;
    if (!parse_args(argc, argv, options))
    {
        usage(argv[0]);
        return 1;
    }

    std::cout << "[server] port=" << options.port
              << " sub=" << options.sub
              << " model=" << options.model
              << " workers=" << options.workers
              << " protocol=" << options.protocol
              << " frame_size=" << options.frame_size
              << " sink=" << (options.sink ? 1 : 0)
              << " main_cpus=" << cpu_list_to_string(options.main_cpus)
              << " sub_cpus=" << cpu_list_to_string(options.sub_cpus)
              << " worker_cpus=" << cpu_list_to_string(options.worker_cpus)
              << std::endl;

    BenchmarkServer server(std::move(options));
    server.run();
    return 0;
}