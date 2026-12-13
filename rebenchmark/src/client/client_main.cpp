// rebenchmark 纯 TCP Benchmark 客户端
// 支持 pingpong / raw-open / frame-single / frame-pipeline。
#include "utils/CpuAffinity.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/epoll.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

namespace
{
constexpr size_t kMaxEvents = 256;
constexpr size_t kRecvBufSize = 256 * 1024;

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

uint64_t thread_cpu_ns()
{
    timespec ts;
    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL + ts.tv_nsec;
}

void raise_nofile()
{
    rlimit limit{};
    if (getrlimit(RLIMIT_NOFILE, &limit) == 0)
        setrlimit(RLIMIT_NOFILE, &limit);
}

bool parse_weight_list(const std::string& text, std::vector<double>& weights)
{
    weights.clear();
    std::stringstream ss(text);
    std::string item;
    while (std::getline(ss, item, ','))
    {
        if (item.empty())
            return false;
        char* end = nullptr;
        const double value = std::strtod(item.c_str(), &end);
        if (end == item.c_str() || *end != '\0' || !(value > 0.0))
            return false;
        weights.push_back(value);
    }
    return !weights.empty();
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

struct ClientOptions
{
    std::string host = "127.0.0.1";
    uint16_t port = 17000;
    std::string mode = "pingpong";
    int conns = 100;
    int workers = 5;
    size_t payload = 11;
    double rate = 0.0;
    int depth = 1;
    int warmup_sec = 10;
    int duration_sec = 30;
    int timeout_sec = 5;
    bool sink = false;
    std::string outdir;

    std::vector<int> client_cpus{10, 16, 17, 18, 19};
    // 可选：主线程单独绑核，避免它和 Worker 抢同一个核。
    int main_cpu = -1;
    // Optional per-worker share. The default is equal sharding, but the
    // client CPU set contains one P-core and four E-cores; equal sharding
    // leaves the P-core worker underloaded while every E-core worker is
    // saturated. Use e.g. 3,1,1,1,1 for this machine after calibration.
    std::vector<double> worker_weights;
    std::vector<int> worker_conns;
};

class LatencyHistogram
{
public:
    static constexpr int kBuckets = 2048;

    void record(double us)
    {
        if (us < 0)
            us = 0;
        if (us > 60'000'000.0)
            us = 60'000'000.0;
        const int bucket = bucket_of(us);
        ++bins_[static_cast<size_t>(bucket)];
        ++count_;
        if (us < min_ || count_ == 1) min_ = us;
        if (us > max_) max_ = us;
        sum_ += us;
    }

    void merge(const LatencyHistogram& other)
    {
        for (size_t i = 0; i < bins_.size(); ++i)
            bins_[i] += other.bins_[i];
        count_ += other.count_;
        sum_ += other.sum_;
        min_ = std::min(min_, other.min_);
        max_ = std::max(max_, other.max_);
    }

    uint64_t count() const { return count_; }
    double min() const { return min_; }
    double max() const { return max_; }
    double mean() const { return count_ ? sum_ / static_cast<double>(count_) : 0.0; }

    double percentile(double p) const
    {
        if (count_ == 0)
            return 0.0;
        uint64_t target = static_cast<uint64_t>(std::ceil(p * static_cast<double>(count_)));
        if (target == 0)
            target = 1;
        uint64_t cumulative = 0;
        for (size_t i = 0; i < bins_.size(); ++i)
        {
            cumulative += bins_[i];
            if (cumulative >= target)
                return value_of_bucket(static_cast<int>(i));
        }
        return max_;
    }

private:
    static int bucket_of(double us)
    {
        if (us <= 1.0)
            return 0;
        int exponent = static_cast<int>(std::floor(std::log2(us)));
        if (exponent < 0)
            exponent = 0;
        const double base = std::ldexp(1.0, exponent);
        int fraction = static_cast<int>((us / base - 1.0) * 64.0);
        if (fraction < 0) fraction = 0;
        if (fraction > 63) fraction = 63;
        int bucket = exponent * 64 + fraction;
        if (bucket < 0) bucket = 0;
        if (bucket >= kBuckets) bucket = kBuckets - 1;
        return bucket;
    }

    static double value_of_bucket(int bucket)
    {
        if (bucket <= 0)
            return 1.0;
        const int exponent = bucket / 64;
        const int fraction = bucket % 64;
        const double base = std::ldexp(1.0, exponent);
        return base * (1.0 + static_cast<double>(fraction) / 64.0);
    }

    std::array<uint64_t, kBuckets> bins_{};
    uint64_t count_ = 0;
    double min_ = 0.0;
    double max_ = 0.0;
    double sum_ = 0.0;
};

struct Block
{
    uint64_t end_offset = 0;
    uint64_t planned_ns = 0;
    uint64_t actual_send_ns = 0;
};

struct Connection
{
    int fd = -1;
    bool connected = false;
    bool closed = false;
    bool want_write = false;

    std::string send_buf;
    size_t send_off = 0;
    uint64_t sent_total = 0;
    uint64_t recv_total = 0;

    std::deque<Block> outstanding;
    size_t max_outstanding = 0;
};

struct WorkerResult
{
    LatencyHistogram planned;
    LatencyHistogram actual;
    uint64_t sent = 0;
    uint64_t completed = 0;
    uint64_t errors = 0;
    uint64_t timeouts = 0;
    uint64_t backpressure = 0;
    uint64_t max_outstanding = 0;
    uint64_t max_lag_us = 0;
    uint64_t incomplete = 0;
    uint64_t cpu_start_ns = 0;
    uint64_t cpu_end_ns = 0;
};

struct SharedState
{
    std::atomic<bool> stop{false};
    std::atomic<uint64_t> measure_start_ns{UINT64_MAX};
};
namespace
{
void usage(const char* argv0)
{
    std::cout
        << "Usage: " << argv0 << " [options]\n"
        << "  --host <ip>            server address (default 127.0.0.1)\n"
        << "  --port <n>             server port (default 17000)\n"
        << "  --mode <mode>          pingpong|raw-open|frame-single|frame-pipeline\n"
        << "  --conns <n>            connections (default 100)\n"
        << "  --workers <n>          client workers (default 5)\n"
        << "  --payload <bytes>      payload/frame size (default 11)\n"
        << "  --rate <qps>           total offered rate for open-loop modes\n"
        << "  --depth <n>            max in-flight per connection\n"
        << "  --warmup <sec>         warmup seconds (default 10, min 10)\n"
        << "  --duration <sec>       measurement seconds (default 30, min 30)\n"
        << "  --timeout <sec>        request timeout (default 5)\n"
        << "  --sink                 send-only calibration against a sink server\n"
        << "  --out <dir>            output directory\n"
        << "  --client-cpus <list>   worker cpus, e.g. 10,16,17,18,19\n"
        << "  --main-cpu <n>         pin main thread separately (optional)\n"
        << "  --worker-weights <l>   per-worker share, e.g. 3,1,1,1,1\n";
}

bool parse_args(int argc, char** argv, ClientOptions& options)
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
        else if (arg == "--host")
        {
            const char* value = next("--host");
            if (!value) return false;
            options.host = value;
        }
        else if (arg == "--port")
        {
            const char* value = next("--port");
            if (!value) return false;
            options.port = static_cast<uint16_t>(std::atoi(value));
        }
        else if (arg == "--mode")
        {
            const char* value = next("--mode");
            if (!value) return false;
            options.mode = value;
        }
        else if (arg == "--conns")
        {
            const char* value = next("--conns");
            if (!value) return false;
            options.conns = std::atoi(value);
        }
        else if (arg == "--workers")
        {
            const char* value = next("--workers");
            if (!value) return false;
            options.workers = std::atoi(value);
        }
        else if (arg == "--payload")
        {
            const char* value = next("--payload");
            if (!value) return false;
            options.payload = static_cast<size_t>(std::strtoull(value, nullptr, 10));
        }
        else if (arg == "--rate")
        {
            const char* value = next("--rate");
            if (!value) return false;
            options.rate = std::strtod(value, nullptr);
        }
        else if (arg == "--depth")
        {
            const char* value = next("--depth");
            if (!value) return false;
            options.depth = std::atoi(value);
        }
        else if (arg == "--warmup")
        {
            const char* value = next("--warmup");
            if (!value) return false;
            options.warmup_sec = std::atoi(value);
        }
        else if (arg == "--duration")
        {
            const char* value = next("--duration");
            if (!value) return false;
            options.duration_sec = std::atoi(value);
        }
        else if (arg == "--timeout")
        {
            const char* value = next("--timeout");
            if (!value) return false;
            options.timeout_sec = std::atoi(value);
        }
        else if (arg == "--sink")
        {
            options.sink = true;
        }
        else if (arg == "--out")
        {
            const char* value = next("--out");
            if (!value) return false;
            options.outdir = value;
        }
        else if (arg == "--client-cpus")
        {
            const char* value = next("--client-cpus");
            if (!value || !parse_cpu_list(value, options.client_cpus)) return false;
        }
        else if (arg == "--main-cpu")
        {
            const char* value = next("--main-cpu");
            if (!value) return false;
            options.main_cpu = std::atoi(value);
            if (options.main_cpu < 0) return false;
        }
        else if (arg == "--worker-weights")
        {
            const char* value = next("--worker-weights");
            if (!value || !parse_weight_list(value, options.worker_weights))
                return false;
        }
        else
        {
            std::cerr << "unknown argument: " << arg << "\n";
            return false;
        }
    }

    const bool pingpong = options.mode == "pingpong";
    const bool frame_single = options.mode == "frame-single";
    const bool raw_open = options.mode == "raw-open";
    const bool frame_pipeline = options.mode == "frame-pipeline";

    if (!pingpong && !frame_single && !raw_open && !frame_pipeline)
    {
        std::cerr << "--mode must be pingpong, raw-open, frame-single or frame-pipeline\n";
        return false;
    }
    if (options.conns <= 0)
    {
        std::cerr << "--conns must be > 0\n";
        return false;
    }
    if (options.workers <= 0)
    {
        std::cerr << "--workers must be > 0\n";
        return false;
    }
    if (options.workers > options.conns)
        options.workers = options.conns;
    if (options.payload == 0)
    {
        std::cerr << "--payload must be > 0\n";
        return false;
    }
    if ((raw_open || frame_pipeline) && options.rate <= 0.0)
    {
        std::cerr << "--rate is required for open-loop modes\n";
        return false;
    }
    if (options.sink && !raw_open)
    {
        std::cerr << "--sink only supports raw-open mode\n";
        return false;
    }
    if ((pingpong || frame_single) && options.depth != 1)
    {
        std::cerr << "--depth is forced to 1 for closed-loop modes\n";
        options.depth = 1;
    }
    if (options.depth <= 0)
    {
        std::cerr << "--depth must be > 0\n";
        return false;
    }
    if (options.duration_sec < 30)
    {
        std::cerr << "--duration must be >= 30 for formal tests (30 or 60)\n";
        return false;
    }
    if (options.warmup_sec < 10)
    {
        std::cerr << "--warmup must be >= 10 for formal tests\n";
        return false;
    }
    if (options.client_cpus.empty())
    {
        std::cerr << "--client-cpus must not be empty\n";
        return false;
    }

    if (options.worker_weights.empty())
        options.worker_weights.assign(static_cast<size_t>(options.workers), 1.0);
    if (options.worker_weights.size() != static_cast<size_t>(options.workers))
    {
        std::cerr << "--worker-weights must have --workers entries\n";
        return false;
    }

    double total_weight = 0.0;
    for (double weight : options.worker_weights)
        total_weight += weight;

    options.worker_conns.assign(static_cast<size_t>(options.workers), 0);
    std::vector<double> remainders(static_cast<size_t>(options.workers), 0.0);
    int assigned = 0;
    for (int i = 0; i < options.workers; ++i)
    {
        const double exact = static_cast<double>(options.conns) *
            options.worker_weights[static_cast<size_t>(i)] / total_weight;
        const int count = static_cast<int>(std::floor(exact));
        options.worker_conns[static_cast<size_t>(i)] = count;
        remainders[static_cast<size_t>(i)] = exact - static_cast<double>(count);
        assigned += count;
    }
    while (assigned < options.conns)
    {
        size_t best = 0;
        for (size_t i = 1; i < remainders.size(); ++i)
        {
            if (remainders[i] > remainders[best])
                best = i;
        }
        ++options.worker_conns[best];
        remainders[best] = 0.0;
        ++assigned;
    }
    return true;
}
} // namespace
namespace
{
void set_nonblocking(int fd)
{
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags >= 0)
        fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

void update_events(int epfd, Connection& conn)
{
    if (conn.fd < 0 || conn.closed)
        return;

    uint32_t events = 0;
    if (!conn.connected)
        events = EPOLLOUT;
    else
    {
        events = EPOLLIN | EPOLLRDHUP;
        if (conn.send_off < conn.send_buf.size())
            events |= EPOLLOUT;
    }

    epoll_event ev{};
    ev.events = events;
    ev.data.ptr = &conn;
    epoll_ctl(epfd, EPOLL_CTL_MOD, conn.fd, &ev);
}

void close_conn(int epfd, Connection& conn, WorkerResult& result)
{
    if (conn.closed)
        return;
    conn.closed = true;
    ++result.errors;
    if (conn.fd >= 0)
    {
        epoll_ctl(epfd, EPOLL_CTL_DEL, conn.fd, nullptr);
        close(conn.fd);
        conn.fd = -1;
    }
}

void flush_conn(int epfd, Connection& conn, WorkerResult& result)
{
    if (!conn.connected || conn.closed)
        return;

    while (conn.send_off < conn.send_buf.size())
    {
        ssize_t n = send(conn.fd,
                         conn.send_buf.data() + conn.send_off,
                         conn.send_buf.size() - conn.send_off,
                         MSG_NOSIGNAL);
        if (n > 0)
        {
            conn.send_off += static_cast<size_t>(n);
        }
        else if (n == 0)
        {
            close_conn(epfd, conn, result);
            return;
        }
        else
        {
            if (errno == EINTR)
                continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK)
                break;
            close_conn(epfd, conn, result);
            return;
        }
    }

    if (conn.send_off == conn.send_buf.size())
    {
        conn.send_buf.clear();
        conn.send_off = 0;
    }
    update_events(epfd, conn);
}

bool send_block(Connection& conn, size_t payload_size,
                uint64_t planned_ns, uint64_t actual_ns,
                uint64_t measure_start, bool sink, WorkerResult& result)
{
    if (!conn.connected || conn.closed)
        return false;

    if (sink)
    {
        constexpr size_t kMaxSinkBuffer = 8 * 1024 * 1024;
        if (conn.send_buf.size() - conn.send_off > kMaxSinkBuffer)
            return false;

        conn.send_buf.append(payload_size, 'x');
        conn.sent_total += payload_size;
        if (planned_ns >= measure_start)
            ++result.sent;
        return true;
    }

    conn.send_buf.append(payload_size, 'x');
    conn.sent_total += payload_size;

    Block block;
    block.end_offset = conn.sent_total;
    block.planned_ns = planned_ns;
    block.actual_send_ns = actual_ns;
    conn.outstanding.push_back(block);
    conn.max_outstanding = std::max(conn.max_outstanding, conn.outstanding.size());
    result.max_outstanding = std::max<uint64_t>(result.max_outstanding, conn.outstanding.size());

    if (planned_ns >= measure_start)
    {
        ++result.sent;
        if (actual_ns > planned_ns)
        {
            const uint64_t lag_us = (actual_ns - planned_ns) / 1000;
            result.max_lag_us = std::max(result.max_lag_us, lag_us);
        }
    }

    return true;
}

void process_recv(int epfd, Connection& conn, size_t payload_size,
                  bool closed_loop, const std::atomic<bool>& stop,
                  uint64_t measure_start, WorkerResult& result,
                  char* buffer, size_t buffer_size)
{
    // The buffer belongs to the worker and is reused across epoll events.
    // Never put a zero-initialized 64 KiB std::array on this hot path:
    // it costs a 64 KiB memset plus stack probing for every EPOLLIN event.
    while (true)
    {
        ssize_t n = recv(conn.fd, buffer, buffer_size, 0);
        if (n > 0)
        {
            conn.recv_total += static_cast<uint64_t>(n);
        }
        else if (n == 0)
        {
            close_conn(epfd, conn, result);
            return;
        }
        else
        {
            if (errno == EINTR)
                continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK)
                break;
            close_conn(epfd, conn, result);
            return;
        }
    }

    const uint64_t now = now_ns();
    while (!conn.outstanding.empty() &&
           conn.recv_total >= conn.outstanding.front().end_offset)
    {
        const Block block = conn.outstanding.front();
        conn.outstanding.pop_front();

        if (block.planned_ns >= measure_start)
        {
            result.planned.record(static_cast<double>(now - block.planned_ns) / 1000.0);
            result.actual.record(static_cast<double>(now - block.actual_send_ns) / 1000.0);
            ++result.completed;
        }
    }

    if (closed_loop && !stop.load(std::memory_order_relaxed) &&
        conn.connected && !conn.closed && conn.outstanding.empty())
    {
        const uint64_t start = now_ns();
        send_block(conn, payload_size, start, start, measure_start, false, result);
        flush_conn(epfd, conn, result);
    }
}

void complete_connect(int epfd, Connection& conn, WorkerResult& result)
{
    int so_error = 0;
    socklen_t len = sizeof(so_error);
    if (getsockopt(conn.fd, SOL_SOCKET, SO_ERROR, &so_error, &len) != 0 || so_error != 0)
    {
        close_conn(epfd, conn, result);
        return;
    }

    conn.connected = true;
    update_events(epfd, conn);
}
} // namespace
namespace
{
void run_worker(int worker_id, const ClientOptions& options,
                SharedState& shared, WorkerResult& result,
                std::barrier<>& ready)
{
    if (!pin_current_thread(options.client_cpus[static_cast<size_t>(worker_id) % options.client_cpus.size()]))
    {
        std::cerr << "[client] failed to pin worker " << worker_id
                  << ": " << std::strerror(errno) << "\n";
        ready.arrive_and_wait();
        return;
    }

    const int epfd = epoll_create1(0);
    if (epfd < 0)
    {
        std::cerr << "[client] epoll_create1 failed: " << std::strerror(errno) << "\n";
        ready.arrive_and_wait();
        return;
    }

    const int count = options.worker_conns[static_cast<size_t>(worker_id)];

    std::vector<Connection> conns;
    conns.reserve(static_cast<size_t>(count));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(options.port);
    if (inet_pton(AF_INET, options.host.c_str(), &addr.sin_addr) != 1)
    {
        std::cerr << "[client] invalid host: " << options.host << "\n";
        ready.arrive_and_wait();
        close(epfd);
        return;
    }

    for (int i = 0; i < count; ++i)
    {
        Connection conn;
        conn.fd = socket(AF_INET, SOCK_STREAM, 0);
        if (conn.fd < 0)
        {
            ++result.errors;
            conn.closed = true;
            conns.push_back(std::move(conn));
            continue;
        }

        set_nonblocking(conn.fd);
        int one = 1;
        setsockopt(conn.fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

        int ret = connect(conn.fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
        if (ret == 0)
        {
            conn.connected = true;
        }
        else if (errno != EINPROGRESS)
        {
            close(conn.fd);
            conn.fd = -1;
            conn.closed = true;
            ++result.errors;
            conns.push_back(std::move(conn));
            continue;
        }

        epoll_event ev{};
        ev.events = conn.connected ? (EPOLLIN | EPOLLRDHUP) : EPOLLOUT;
        conns.push_back(std::move(conn));
        ev.data.ptr = &conns.back();
        if (epoll_ctl(epfd, EPOLL_CTL_ADD, conns.back().fd, &ev) != 0)
        {
            close_conn(epfd, conns.back(), result);
        }
    }

    const uint64_t connect_deadline = now_ns() + 5ULL * 1000000000ULL;
    std::array<epoll_event, kMaxEvents> events{};
    std::array<char, kRecvBufSize> recv_buffer{};
    while (now_ns() < connect_deadline)
    {
        bool pending = false;
        for (const auto& conn : conns)
        {
            if (!conn.closed && !conn.connected)
            {
                pending = true;
                break;
            }
        }
        if (!pending)
            break;

        int n = epoll_wait(epfd, events.data(), static_cast<int>(events.size()), 100);
        for (int i = 0; i < n; ++i)
        {
            auto* conn = static_cast<Connection*>(events[i].data.ptr);
            if (!conn || conn->closed)
                continue;
            if (events[i].events & (EPOLLERR | EPOLLHUP))
            {
                close_conn(epfd, *conn, result);
                continue;
            }
            if (!conn->connected && (events[i].events & EPOLLOUT))
                complete_connect(epfd, *conn, result);
        }
    }

    for (auto& conn : conns)
    {
        if (!conn.closed && !conn.connected)
            close_conn(epfd, conn, result);
    }

    ready.arrive_and_wait();

    const bool open_loop = options.mode == "raw-open" || options.mode == "frame-pipeline";
    const bool closed_loop = !open_loop;
    const uint64_t measure_start = shared.measure_start_ns.load(std::memory_order_acquire);

    if (closed_loop)
    {
        for (auto& conn : conns)
        {
            if (conn.connected && !conn.closed)
            {
                const uint64_t now = now_ns();
                send_block(conn, options.payload, now, now, measure_start, false, result);
                flush_conn(epfd, conn, result);
            }
        }
    }

    double total_weight = 0.0;
    for (double weight : options.worker_weights)
        total_weight += weight;
    const double worker_weight = options.worker_weights[static_cast<size_t>(worker_id)];
    const double rate_per_worker = options.rate * worker_weight / total_weight;
    const double interval_ns = rate_per_worker > 0.0 ? 1e9 / rate_per_worker : 1e9;
    double next_ns = static_cast<double>(now_ns());
    size_t round_robin = 0;
    std::vector<Connection*> touched;
    touched.reserve(1024);
    uint64_t last_timeout_check = now_ns();
    const uint64_t timeout_ns = static_cast<uint64_t>(std::max(0, options.timeout_sec)) * 1000000000ULL;

    auto pick_connection = [&]() -> Connection*
    {
        if (conns.empty())
            return nullptr;
        for (size_t i = 0; i < conns.size(); ++i)
        {
            const size_t index = (round_robin + i) % conns.size();
            Connection& conn = conns[index];
            if (conn.connected && !conn.closed &&
                (options.sink || conn.outstanding.size() < static_cast<size_t>(options.depth)))
            {
                round_robin = (index + 1) % conns.size();
                return &conn;
            }
        }
        return nullptr;
    };

    while (!shared.stop.load(std::memory_order_relaxed))
    {
        const uint64_t loop_now = now_ns();
        const uint64_t current_measure_start =
            shared.measure_start_ns.load(std::memory_order_acquire);

        if (result.cpu_start_ns == 0 && current_measure_start != UINT64_MAX)
            result.cpu_start_ns = thread_cpu_ns();

        if (open_loop)
        {
            const double now_d = static_cast<double>(loop_now);
            if (next_ns < now_d - 1e9)
                next_ns = now_d;

            touched.clear();
            int batch = 0;
            while (next_ns <= now_d && batch < 1024)
            {
                Connection* conn = pick_connection();
                if (!conn)
                {
                    ++result.backpressure;
                    break;
                }

                const uint64_t actual_ns = now_ns();
                if (!send_block(*conn, options.payload, static_cast<uint64_t>(next_ns),
                                actual_ns, current_measure_start, options.sink, result))
                {
                    ++result.backpressure;
                    break;
                }
                touched.push_back(conn);
                next_ns += interval_ns;
                ++batch;
            }

            for (Connection* conn : touched)
                flush_conn(epfd, *conn, result);
        }

        if (timeout_ns > 0 && loop_now - last_timeout_check >= 1000000000ULL)
        {
            for (auto& conn : conns)
            {
                if (conn.closed || conn.outstanding.empty())
                    continue;
                if (loop_now - conn.outstanding.front().planned_ns > timeout_ns)
                {
                    ++result.timeouts;
                    close_conn(epfd, conn, result);
                }
            }
            last_timeout_check = loop_now;
        }

        int timeout_ms = 10;
        if (open_loop)
        {
            const double delta = next_ns - static_cast<double>(now_ns());
            timeout_ms = delta <= 0.0 ? 0 : std::min(10, static_cast<int>(delta / 1e6) + 1);
        }

        int n = epoll_wait(epfd, events.data(), static_cast<int>(events.size()), timeout_ms);
        for (int i = 0; i < n; ++i)
        {
            auto* conn = static_cast<Connection*>(events[i].data.ptr);
            if (!conn || conn->closed)
                continue;

            const uint32_t ev = events[i].events;
            if (ev & (EPOLLERR | EPOLLHUP))
            {
                close_conn(epfd, *conn, result);
                continue;
            }

            if (ev & EPOLLOUT)
            {
                if (!conn->connected)
                    complete_connect(epfd, *conn, result);
                else
                    flush_conn(epfd, *conn, result);
            }

            if (ev & EPOLLIN)
            {
                const uint64_t current_start =
                    shared.measure_start_ns.load(std::memory_order_acquire);
                process_recv(epfd, *conn, options.payload, closed_loop,
                             shared.stop, current_start, result,
                             recv_buffer.data(), recv_buffer.size());
            }
            else if (ev & EPOLLRDHUP)
            {
                close_conn(epfd, *conn, result);
            }
        }
    }

    result.cpu_end_ns = thread_cpu_ns();

    for (auto& conn : conns)
    {
        result.incomplete += conn.outstanding.size();
        if (conn.fd >= 0)
        {
            epoll_ctl(epfd, EPOLL_CTL_DEL, conn.fd, nullptr);
            close(conn.fd);
            conn.fd = -1;
        }
    }

    close(epfd);
}
} // namespace
} // namespace

int main(int argc, char** argv)
{
    raise_nofile();

    ClientOptions options;
    if (!parse_args(argc, argv, options))
    {
        usage(argv[0]);
        return 1;
    }

    if (options.main_cpu >= 0 && !pin_current_thread(options.main_cpu))
    {
        std::cerr << "[client] failed to pin main thread to cpu "
                  << options.main_cpu << ": " << std::strerror(errno) << "\n";
        return 1;
    }

    if (!options.outdir.empty())
    {
        std::error_code ec;
        std::filesystem::create_directories(options.outdir, ec);
        if (ec)
        {
            std::cerr << "[client] cannot create output directory: "
                      << options.outdir << ": " << ec.message() << "\n";
            return 1;
        }
    }

    SharedState shared;
    std::barrier ready(options.workers + 1);
    std::vector<WorkerResult> worker_results(static_cast<size_t>(options.workers));
    std::vector<std::thread> threads;
    threads.reserve(static_cast<size_t>(options.workers));

    for (int i = 0; i < options.workers; ++i)
    {
        threads.emplace_back([&, i] {
            run_worker(i, options, shared, worker_results[static_cast<size_t>(i)], ready);
        });
    }

    ready.arrive_and_wait();

    if (options.warmup_sec > 0)
        std::this_thread::sleep_for(std::chrono::seconds(options.warmup_sec));

    const uint64_t measure_start = now_ns();
    const uint64_t cpu_start = process_cpu_ns();
    shared.measure_start_ns.store(measure_start, std::memory_order_release);

    std::this_thread::sleep_for(std::chrono::seconds(options.duration_sec));
    shared.stop.store(true, std::memory_order_relaxed);

    for (auto& thread : threads)
    {
        if (thread.joinable())
            thread.join();
    }

    const uint64_t measure_end = now_ns();
    const uint64_t cpu_end = process_cpu_ns();
    const double elapsed = std::max(0.001, static_cast<double>(measure_end - measure_start) / 1e9);

    WorkerResult total;
    for (const auto& result : worker_results)
    {
        total.planned.merge(result.planned);
        total.actual.merge(result.actual);
        total.sent += result.sent;
        total.completed += result.completed;
        total.errors += result.errors;
        total.timeouts += result.timeouts;
        total.backpressure += result.backpressure;
        total.incomplete += result.incomplete;
        total.max_outstanding = std::max(total.max_outstanding, result.max_outstanding);
        total.max_lag_us = std::max(total.max_lag_us, result.max_lag_us);
    }

    const double actual_send_rate = static_cast<double>(total.sent) / elapsed;
    const double goodput = static_cast<double>(total.completed) / elapsed;
    const double qps_ratio = options.rate > 0.0 ? goodput / options.rate : 0.0;
    const double cpu_cores = static_cast<double>(cpu_end - cpu_start) / 1e9 / elapsed;
    const double cpu_util = cpu_cores / static_cast<double>(options.workers);
    std::vector<double> worker_cpu_cores;
    worker_cpu_cores.reserve(worker_results.size());
    double max_worker_cpu = 0.0;
    for (const auto& result : worker_results)
    {
        const double cores = result.cpu_end_ns > result.cpu_start_ns
            ? static_cast<double>(result.cpu_end_ns - result.cpu_start_ns) / 1e9 / elapsed
            : 0.0;
        worker_cpu_cores.push_back(cores);
        max_worker_cpu = std::max(max_worker_cpu, cores);
    }
    const double backpressure_ratio = total.sent
        ? static_cast<double>(total.backpressure) / static_cast<double>(total.sent)
        : 0.0;
    // frame-pipeline 的 depth 就是有界在途窗口；窗口满导致的
    // backpressure 是协议模式本身，不是客户端容量上限。
    const bool pipeline_mode = options.mode == "frame-pipeline";
    const bool open_loop_mode = options.mode == "raw-open" || pipeline_mode;
    // open-loop 客户端会忙轮询发送，CPU 接近 100% 不等于“达不到目标速率”。
    // 只有实际发送不足、或非 pipeline 出现背压时，才标记客户端受限。
    const bool cpu_saturated = max_worker_cpu >= 0.90;
    const bool client_limited =
        (options.rate > 0.0 && actual_send_rate / options.rate < 0.98) ||
        (!pipeline_mode && backpressure_ratio > 0.01) ||
        (!open_loop_mode && cpu_saturated);

    const double p50 = total.planned.percentile(0.50);
    const double p95 = total.planned.percentile(0.95);
    const double p99 = total.planned.percentile(0.99);
    const double p999 = total.planned.percentile(0.999);
    const double actual_p99 = total.actual.percentile(0.99);

    std::ostringstream worker_cpu_text;
    worker_cpu_text << std::fixed << std::setprecision(3);
    for (size_t i = 0; i < worker_cpu_cores.size(); ++i)
    {
        if (i) worker_cpu_text << ',';
        worker_cpu_text << worker_cpu_cores[i];
    }
    const std::string worker_cpu_json = "[" + worker_cpu_text.str() + "]";

    std::ostringstream summary;
    summary << "========== rebenchmark client ==========\n"
            << "host=" << options.host << ":" << options.port << "\n"
            << "mode=" << options.mode << " conns=" << options.conns
            << " workers=" << options.workers << " payload=" << options.payload
            << " rate=" << options.rate << " depth=" << options.depth << "\n"
            << "warmup=" << options.warmup_sec << "s duration=" << options.duration_sec << "s\n"
            << "offered_rate=" << options.rate << "\n"
            << "actual_send_rate=" << actual_send_rate << "\n"
            << "goodput_qps=" << goodput << "\n"
            << "qps_ratio=" << qps_ratio << "\n"
            << "completed=" << total.completed << " sent=" << total.sent
            << " errors=" << total.errors << " timeouts=" << total.timeouts
            << " incomplete=" << total.incomplete << "\n"
            << "planned_rtt_us: p50=" << p50 << " p95=" << p95
            << " p99=" << p99 << " p99.9=" << p999 << "\n"
            << "actual_rtt_us: p99=" << actual_p99 << "\n"
            << "client_cpu_cores=" << cpu_cores
            << " client_cpu_util=" << cpu_util << "\n"
            << "worker_cpu_cores=" << worker_cpu_text.str()
            << " max_worker_cpu=" << max_worker_cpu << "\n"
            << "send_queue_max=" << total.max_outstanding
            << " client_lag_max_us=" << total.max_lag_us
            << " backpressure=" << total.backpressure
            << " backpressure_ratio=" << backpressure_ratio << "\n"
            << "client_limited=" << (client_limited ? 1 : 0)
            << " cpu_saturated=" << (cpu_saturated ? 1 : 0) << "\n";

    std::cout << summary.str();

    // OUTPUT
if (!options.outdir.empty())
    {
        const std::filesystem::path dir(options.outdir);
        std::ofstream report(dir / "client_report.log");
        report << summary.str();
        report.close();

        std::ofstream json(dir / "client_result.json");
        json << std::fixed << std::setprecision(3);
        json << "{"
             << "\"mode\":\"" << options.mode << "\","
             << "\"host\":\"" << options.host << "\","
             << "\"port\":" << options.port << ","
             << "\"conns\":" << options.conns << ","
             << "\"workers\":" << options.workers << ","
             << "\"payload_bytes\":" << options.payload << ","
             << "\"offered_rate\":" << options.rate << ","
             << "\"actual_send_rate\":" << actual_send_rate << ","
             << "\"goodput_qps\":" << goodput << ","
             << "\"qps_ratio\":" << qps_ratio << ","
             << "\"completed\":" << total.completed << ","
             << "\"sent\":" << total.sent << ","
             << "\"errors\":" << total.errors << ","
             << "\"timeouts\":" << total.timeouts << ","
             << "\"incomplete\":" << total.incomplete << ","
             << "\"lat_planned_p50_us\":" << p50 << ","
             << "\"lat_planned_p95_us\":" << p95 << ","
             << "\"lat_planned_p99_us\":" << p99 << ","
             << "\"lat_planned_p999_us\":" << p999 << ","
             << "\"lat_actual_p99_us\":" << actual_p99 << ","
             << "\"client_lag_max_us\":" << total.max_lag_us << ","
             << "\"send_queue_max\":" << total.max_outstanding << ","
             << "\"backpressure\":" << total.backpressure << ","
             << "\"backpressure_ratio\":" << backpressure_ratio << ","
             << "\"client_cpu_cores\":" << cpu_cores << ","
             << "\"client_cpu_util\":" << cpu_util << ","
             << "\"worker_cpu_cores\":" << worker_cpu_json << ","
             << "\"max_worker_cpu\":" << max_worker_cpu << ","
             << "\"client_limited\":" << (client_limited ? "true" : "false") << ","
             << "\"cpu_saturated\":" << (cpu_saturated ? "true" : "false") << ","
             << "\"measure_start_ns\":" << measure_start << ","
             << "\"measure_end_ns\":" << measure_end << ","
             << "\"warmup_sec\":" << options.warmup_sec << ","
             << "\"duration_sec\":" << options.duration_sec
             << "}\n";
        json.close();

        std::ofstream cmd(dir / "cmd.txt");
        for (int i = 0; i < argc; ++i)
            cmd << argv[i] << (i + 1 == argc ? '\n' : ' ');
        cmd.close();
    }

    return (total.errors == 0 && total.timeouts == 0) ? 0 : 1;
}