# 服务端业务层设计与实现方案

> 状态：设计定稿，待实现
>
> 更新：服务端 main/sub 仍为 P0/P2/P4/P6/P8；Async Worker 最终绑核
> 取决于客户端方案：
> - 5E 单进程：`11,13,14,15`
> - 4E 多进程：`12,13,14,15`
>
> 详见 `docs/09_5e_ht_final_plan.md`。
>
> 范围：`rebenchmark` 纯 TCP Benchmark 的服务端业务层
>
> 环境：单机 loopback

## 1. 边界

服务端业务层只负责：

- Raw TCP Echo
- Protocol-aware 固定长度帧 Echo
- Sync / Async 两种执行模型
- 服务端统计与标定辅助模式

不负责：

- HTTP / llhttp
- compute / delay / 混合业务
- 框架 I/O、epoll、连接管理

协议解析属于 benchmark 业务层，不塞进 ReactorX 框架。

## 2. 固定拓扑

```text
1 MainReactor + 4 SubReactor
```

Async 追加：

```text
4 Worker
```

服务端 CPU 分配：

```text
main   = 0
sub    = 2,4,6,8
worker = 12,13,14,15
```

服务端进程允许的核集合：

```text
0,2,4,6,8,12,13,14,15
```

外部启动：

```bash
taskset -c 0,2,4,6,8,12,13,14,15 ./rx_bench_server ...
```

框架内部通过 `AffinityConfig` 把 main/sub 收窄到 P 核：

```cpp
AffinityConfig affinity;
affinity.main_cpus = {0};
affinity.sub_cpus = {2, 4, 6, 8};
```

Worker 属于 rebenchmark 业务层，由 worker pool 在 E 核上绑定：

```text
12,13,14,15
```

Sync 模式下 Worker 不启动，4 个 E 核保留但空闲。

## 3. 服务端模式

二进制：

```text
rx_bench_server
```

参数：

```bash
rx_bench_server \
  --port 17000 \
  --sub 4 \
  --model sync|async \
  --workers 4 \
  --protocol raw|frame \
  --frame-size 16384 \
  --sink \
  --stats-file server_stats.jsonl
```

约束：

- `--sub` 固定为 4，脚本层检查
- `--protocol frame` 必须提供 `--frame-size`
- `--model async` 时 `--workers` 默认 4
- `--sink` 仅用于客户端发送能力标定，不进入正式性能结果

## 4. Raw TCP Echo

语义：

```text
收到一段 ByteStream
  -> 原样回显整个 ByteStream
```

实现：

```cpp
dispatcher.set_business_callback([&dispatcher](ByteStream stream) {
    dispatcher.submit_operation(
        Operation{Send_Operation{stream.token, std::move(stream.data)}});
});
```

要求：

- 不按固定长度切分
- 不解析协议头
- 不假设一次 read 对应一个业务消息
- 一个 ByteStream 对应一次 Send_Operation

## 5. Protocol-aware Echo

### 5.1 固定帧

第一阶段只做固定长度帧：

```text
11 B
16 KiB
64 KiB
```

不额外增加协议头，保证线上 payload 字节数与 Raw TCP 测试一致。

### 5.2 每连接解析缓冲

每条连接维护独立：

```text
input_buffer
frame_size
max_buffer_size
```

流程：

```text
on_data(ByteStream stream)
  -> input_buffer.append(stream.data)
  -> while input_buffer.size() >= frame_size:
        frame = extract(frame_size)
        submit_operation(Send_Operation{token, frame})
  -> 剩余半包保留
```

### 5.3 多帧 ByteStream

一个 ByteStream 可以包含多帧：

- 逐帧提取
- 逐帧提交 `Send_Operation`
- 不拼接 response
- 不引入 `final`
- 不依赖计数器做协议解析

正常 keepalive 下，计数器归 0 不会主动关闭连接。客户端正常读取回显，不依赖服务端主动关闭。

### 5.4 半包

只有半包、没有完整帧时：

- 数据留在连接缓冲
- 不产生 Send_Operation
- 等下一次 ByteStream 补齐
- 不主动关闭连接

### 5.5 缓冲上限

必须设置：

```text
max_buffer_size
```

超过上限：

- 记录错误
- 关闭连接
- 不允许无限增长

建议默认：

```text
max_buffer_size = max(4 * frame_size, 1 MiB)
```

### 5.6 关闭与残缺帧

客户端半关闭时，如果缓冲中仍有不完整帧：

- 视为不完整请求
- 不执行 Echo
- 允许连接关闭
- 记录 `incomplete_frames`

该行为不进入正常性能统计。

## 6. Sync 模式

```text
SubReactor
  -> on_read
  -> Raw Echo 或 Frame Parser
  -> Send_Operation
  -> 同线程 to_send
```

业务直接在 SubReactor 线程执行。

## 7. Async 模式

```text
SubReactor
  -> on_read
  -> 投递 ByteStream 到 Worker 队列
  -> 继续处理其他连接

Worker
  -> Raw Echo 或 Frame Parser
  -> Send_Operation
  -> Dispatcher 回投目标 SubReactor
  -> SubReactor to_send
```

要求：

- 每个 Worker 独立 FIFO 队列
- 同一连接固定哈希到一个 Worker
- 同一连接的 ByteStream 按接收顺序处理
- 同一连接的响应顺序与请求顺序一致
- Worker 不直接操作 TCPConnection
- Worker 通过 `Dispatcher::submit_operation` 回投

## 8. Worker Pool

实现要点：

- 4 个 Worker 线程
- 每 Worker 一个 `std::queue<std::function<void()>>`
- mutex + condition_variable
- 队列深度原子计数
- Worker 启动时绑定 E 核
- 停止时排空任务再退出

Worker 绑核使用框架的 `utils/CpuAffinity.hpp`。

## 9. 连接状态与解析状态

### Sync

使用 `thread_local` 的 per-connection 表：

```text
unordered_map<ConnectionToken, ParserState>
```

连接关闭时清理。

### Async

解析状态由固定 Worker 持有：

```text
unordered_map<ConnectionToken, ParserState>
```

连接关闭时：

- 向对应 Worker 投递清理任务
- 保证清理发生在已排队数据处理之后
- 使用 ConnectionToken 的 generation 防止槽位复用误删

## 10. 服务端统计

每秒写一行 JSONL：

```json
{
  "ts_ns": 0,
  "bytes_in": 0,
  "bytes_out": 0,
  "frames_in": 0,
  "tasks": 0,
  "worker_queue_now": [0,0,0,0],
  "worker_queue_max": [0,0,0,0],
  "worker_wait_p50_us": 0,
  "worker_wait_p99_us": 0,
  "business_p99_us": 0,
  "rss_mb": 0,
  "fds": 0,
  "process_cpu_pct": 0
}
```

说明：

- 进程 CPU 通过 `/proc/self/stat` 或外部 `perf stat -p`
- Worker CPU 通过线程名或 `/proc/self/task`
- SubReactor 事件循环延迟不直接测，使用客户端 RTT 和 `perf sched latency` 近似
- 外部 `taskset` 只能控制进程核集合，per-role CPU 归因不精确

## 11. Sink 标定模式

仅用于客户端容量标定：

```text
服务端只读并丢弃，不回显
```

要求：

- 仍然走框架 I/O 路径
- 不产生 Send_Operation
- 统计接收字节和连接数
- 不进入正式性能结果

用途：

- 测客户端最大发送能力
- 区分客户端发送瓶颈和服务端回显瓶颈

## 12. 代码模块规划

```text
rebenchmark/src/server/
├── server_main.cpp
├── bench_server.hpp/.cpp
├── echo_handler.hpp/.cpp
├── frame_parser.hpp/.cpp
├── worker_pool.hpp/.cpp
└── server_stats.hpp/.cpp
```

职责：

- `server_main`：参数、Dispatcher、MainReactor、启动
- `bench_server`：模式、协议、连接回调
- `echo_handler`：Raw Echo
- `frame_parser`：固定帧解析、半包/粘包
- `worker_pool`：Async Worker、队列、E 核绑定
- `server_stats`：JSONL 统计

## 13. 正确性验证

### Raw

- 任意字节原样回显
- 分多次发送
- 一次发送多段
- 11 B / 16 KiB / 64 KiB

### Frame

- 一次一帧
- 半包
- 粘包
- 任意分段
- 多帧 ByteStream
- 响应顺序
- 缓冲上限

### Sync / Async

- 两种模式结果字节一致
- Async 同连接无乱序
- 连接关闭后无解析状态泄漏
- Worker 队列可排空

## 14. 验收标准

- 服务端固定 1 main + 4 sub
- main/sub 在 P 核，worker 在 E 核
- Raw / Frame 两种协议可运行
- Sync / Async 两种模型可运行
- 多帧 ByteStream 不丢帧、不乱序
- 半包正确保留
- Sink 模式可用于客户端标定
- 统计文件完整
- 无持续 RSS/FD 增长
- 不改框架计数器逻辑

## 15. 当前实现状态

当前实现先采用单文件落点：

```text
rebenchmark/src/server/server_main.cpp
```

包含：

- raw / frame
- sync / async
- worker pool
- sink 标定模式
- JSONL 统计
- 固定 CPU 亲和性配置

后续如果继续拆分，可按第 12 节模块规划拆成多个文件；当前单文件版本优先保证可读和可验证。

配套脚本：

```text
rebenchmark/scripts/preflight.py
rebenchmark/scripts/verify.py
rebenchmark/scripts/run_smoke.py
```

另外，实现过程中发现并修复了框架 `TCPConnection::on_read()` 的读缓冲 bug：

- 原来按 `recv_buf.capacity()` 作为单次 `read` 长度
- 写入超过 `string::size()` 的部分在后续 `resize()` 时可能丢失
- 表现为大于 3 KiB 的 payload 后段变 0
- 已改为单次最多读 `MAX_BUF_SIZE`
- 该修复不影响计数器逻辑