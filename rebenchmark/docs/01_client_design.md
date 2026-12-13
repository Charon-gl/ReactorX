# 客户端设计与实现方案

> 状态：已实现；2026-12-12 完成客户端瓶颈修正（见第 17 节）
>
> 更新：第 2.2 节的旧 1P+4E 绑核已被 `docs/09_5e_ht_final_plan.md`
> 取代。当前候选是 5E 单进程（main=E12）和 4E 多进程（E16-19）。
> 本文保留旧设计作为实现历史。
>
> 范围：`rebenchmark` 纯 TCP 压测客户端
>
> 环境：单机 loopback

## 1. 目标

客户端负责：

- 建立并维护 TCP 长连接
- 按指定模式发压
- 记录计划发送、实际发送、完整回显时间
- 统计吞吐、延迟、错误、客户端资源使用
- 判断客户端自身是否先到瓶颈

客户端不是“尽量快就行”的工具。它必须能证明：

> 当前结果不是客户端先饱和造成的。

## 2. 固定约束

### 2.1 单机环境

- 客户端和服务端在同一台机器
- 只使用 loopback
- 不考虑多机、跨 NUMA、独立客户端机器
- 结果只代表“服务端 + 客户端 + 内核”的单机组合容量

### 2.2 公平对照

服务端固定：

```text
main  = 0
sub   = 2,4,6,8
worker= 12,13,14,15
```

客户端固定：

```text
10,16,17,18,19
```

Sync 和 Async 使用相同的客户端核集合。

- Sync：服务端 4 个 E 核空着
- Async：服务端 Worker 使用 4 个 E 核
- 不允许只给某一方增加客户端核

如果客户端 5 个物理核确实先饱和，唯一允许的公平调整是把 P10 的 HT 兄弟 11 同时加入 sync/async 两侧客户端集合：

```text
10,11,16,17,18,19
```

默认不使用 11。

## 3. 客户端模式

### 3.1 pingpong

对应 A1 Raw TCP Ping-Pong。

- 每条连接同时只有一组数据在途
- 发送 payload 字节
- 收到相同数量字节后完成
- 立即发下一组
- 闭环，不设 Offered Rate

### 3.2 raw-open

对应 A2 Raw Stream。

- 固定 Offered Rate
- 不等上一组回显
- 服务端不识别消息边界
- 客户端用累计字节偏移匹配回显
- 客户端测量块只用于统计，不携带边界标记

### 3.3 frame-single

对应 B1 Protocol-aware Single-flight。

- 每连接同时只有一帧在途
- 发送完整固定帧
- 收到完整帧后完成
- 闭环

### 3.4 frame-pipeline

对应 B2 Protocol-aware Pipeline。

- 每连接最多 `depth` 帧在途
- 固定 Offered Rate
- 按 TCP 顺序和帧顺序匹配响应
- Depth 与 Rate 是两个独立变量

## 4. 客户端架构

### 4.1 进程与线程

默认单进程、多 Worker：

```text
main thread
  -> 解析参数、建立输出、启动 worker
  -> 等待 barrier
  -> 统一开始、统一停止
  -> 汇总结果

worker[0..N-1]
  -> 独立 epoll
  -> 独立连接集合
  -> 独立发送队列
  -> 独立延迟直方图
```

约束：

- 连接不跨 Worker
- 请求路径没有全局锁
- 全局原子变量只用于启动/停止和少量汇总
- Worker 数默认等于客户端物理核数，可通过参数调整

如果单进程出现明显的分配器/锁竞争，可以在同一台机器上启动多个客户端进程，每个进程负责一部分连接和 rate，但这只是单机内的排障手段，不是多机测试。

### 4.2 连接与缓冲

每连接维护：

```text
fd
send buffer
recv buffer
send offset
recv offset
outstanding ring
planned/actual timestamps
error state
```

要求：

- 非阻塞 socket
- `TCP_NODELAY`
- `epoll` 边沿触发
- 一次事件循环内 `send` / `recv` 到 `EAGAIN`
- 发送缓冲和接收缓冲预分配
- 在途请求使用固定大小 ring / slab，不在请求路径上频繁分配

### 4.3 在途上限

每连接限制：

```text
max_outstanding_requests
max_outstanding_bytes
```

队列满时：

- 不再为该连接安排新请求
- 记录 `client_backpressure`
- 记录 `client_lag`
- 不允许无限积压

不同 payload 默认值：

| Payload | raw-open depth | frame-pipeline depth |
|---|---:|---:|
| 11 B | 64 | 1/4/16/64 |
| 16 KiB | 32 | 1/4/16/64 |
| 64 KiB | 8 | 1/4/16 |

Depth 最终以内存上限和标定结果为准。

## 5. 发送路径

### 5.1 限速

每个 Worker 维护独立调度器：

- 全局 `--rate` 平均分到 Worker
- 使用 token bucket 或 next-deadline
- 一次事件循环发送一批到期请求
- 单次批量设上限，避免饿死收包
- 不每请求 `sleep_for`
- `epoll_wait` 超时按最近 deadline 计算

### 5.2 批量发送

Raw Stream：

- 把多个测量块拼接到连接发送缓冲
- 一次 `send` 发出
- 记录每个块的字节区间和计划时间

Frame Pipeline：

- 连续帧可以拼接到发送缓冲
- 一次 `send` 发出
- 客户端仍按固定帧长解析响应

目的：

- 减少 syscall
- 减少每请求事件循环开销
- 避免客户端在服务端之前被 syscall 拖死

## 6. 接收路径

### 6.1 Raw Stream

客户端维护：

```text
send_total_bytes
recv_total_bytes
outstanding_blocks: [start_offset, end_offset, planned_ns]
```

收到字节后：

- 增加 `recv_total_bytes`
- 按顺序检查 outstanding block 是否被完整覆盖
- 完整覆盖则记录完成时间
- 不把一次 `recv` 当作一个测量块

### 6.2 Frame

客户端维护：

```text
recv_buffer
expected_frame_size
outstanding_frames: FIFO
```

收到字节后：

- 追加到 `recv_buffer`
- 循环提取完整帧
- 按 FIFO 匹配响应
- 不假设一次 `recv` 对应一帧

## 7. 延迟口径

必须记录三种时间：

| 名称 | 定义 | 用途 |
|---|---|---|
| `planned_rtt` | 计划发送时间 → 完整回显 | 开环 SLO 主指标，含协调遗漏修正 |
| `actual_rtt` | 实际开始发送 → 完整回显 | 实际 RTT |
| `send_done_rtt` | 实际发送完成 → 完整回显 | 观察服务端 + 回程 |

同时记录：

```text
client_lag = actual_send_start - planned_send_time
late_requests
send_queue_max
```

Open-loop 必须使用 `planned_rtt` 做主 SLO 判断，避免 Coordinated Omission。

## 8. 延迟直方图

不在内存中保存全部样本。

使用固定桶直方图：

- 1 µs 分辨率
- 覆盖 1 µs–60 s
- 记录 P50/P95/P99/P99.9/P99.99
- 记录 min/max/mean
- 每 Worker 本地统计
- 结束后合并

禁止：

- 每请求 `vector<double>::push_back`
- 每请求打印日志
- 每请求更新全局共享直方图锁

## 9. 客户端指标

每次运行至少记录：

```text
offered_rate
actual_send_rate
goodput_qps
bytes_per_sec
qps_ratio
planned_rtt_p50/p95/p99/p99.9
actual_rtt_p50/p95/p99/p99.9
send_done_rtt_p99
client_lag_p99
send_queue_max
late_requests
errors
timeouts
client_cpu_cores
client_cpu_util
conns
workers
payload_bytes
depth
```

输出：

```text
client_report.log
client_result.json
client_latency_hist.csv
cmd.txt
env.json
```

## 10. 客户端自检

以下任一成立，标记：

```text
client_limited = true
valid_for_server_capacity = false
```

判定条件：

- 客户端 CPU ≥ 90% × 客户端可用物理核数
- `actual_send_rate / offered_rate` 持续 < 0.98
- 发送队列持续增长，或非 pipeline 模式下 `backpressure / sent > 1%`
- `frame-pipeline` 的 depth 窗口满导致的 backpressure 是模式本身，不计入客户端容量上限
- `client_lag` 持续增长
- 增加 Worker 后 Goodput 明显上升
- 连接建立失败或出现非零错误

客户端受限的数据可以保留，但报告中只能写成“客户端上限”，不能写成“服务端容量”。

## 11. 客户端容量标定

正式测试前必须做。

### 11.1 发送能力标定

服务端使用 sink 模式，只读丢弃：

```text
rx_bench_server --sink ...
```

客户端用 `raw-open` 打高 rate，得到：

```text
client_max_send_rate[payload]
```

这个结果只用于确定正式 rate 上限，不进入正式性能表。

### 11.2 Worker 扩展性标定

同一 payload、同一服务端配置下：

```text
workers = 1,2,4,5
```

观察 Goodput 和 CPU：

- 增加 Worker 后 Goodput 明显上升：客户端曾受限
- 增加 Worker 后平台：客户端资源已基本用满
- 服务端先饱和：客户端有富余

### 11.3 回显接收能力标定

用实际 echo 服务端，在服务端低负载下测：

- 客户端发送 CPU
- 客户端接收 CPU
- 客户端总 CPU
- Goodput

Echo 是双向流量，不能只测发送。

## 12. 客户端瓶颈处理顺序

单机环境下按以下顺序处理：

1. 增加 Worker
2. 批量 send / recv
3. 减少内存分配和拷贝
4. 降低日志和统计开销
5. 同一台机器内拆分多个客户端进程
6. 公平加入 HT 11
7. 降低 Offered Rate，重新做 SLO 边界
8. 仍然受限则报告 `client_limited`

不允许：

- 只给 sync 或 async 增加客户端核
- 把客户端上限当成服务端上限
- 在客户端发送队列持续增长时报告服务端饱和

## 13. 代码模块规划

```text
rebenchmark/src/client/
├── client_main.cpp
├── bench_client.hpp/.cpp
├── client_connection.hpp/.cpp
├── load_generator.hpp/.cpp
└── client_result.hpp/.cpp

rebenchmark/src/common/
├── bench_options.hpp/.cpp
├── latency_histogram.hpp/.cpp
├── cpu_affinity.hpp/.cpp
├── stats.hpp/.cpp
└── time_utils.hpp
```

职责：

- `client_main`：参数、启动、汇总
- `bench_client`：Worker 生命周期、barrier、停止
- `client_connection`：连接状态、缓冲、收发
- `load_generator`：限速、模式、在途控制
- `client_result`：JSON/CSV/日志
- `latency_histogram`：固定桶统计
- `stats`：客户端 CPU、队列、错误

客户端 Worker 绑核在 rebenchmark 内完成，使用框架新增的 `utils/CpuAffinity.hpp`。

## 14. 正确性验证

正式压测前必须通过：

- pingpong 回显字节完全一致
- raw-open 累计字节偏移匹配正确
- frame-single 单帧正确
- frame-pipeline 多帧顺序正确
- 半包、粘包、任意分段正确
- 连接关闭后无 FD 泄漏
- 客户端退出后服务端无异常
- 客户端统计的完成数等于实际回显数

## 15. 验收标准

客户端实现完成的最低标准：

- 四种模式可独立运行
- 固定 rate 下 `actual_send_rate` 可观测
- `planned_rtt` 和 `actual_rtt` 都可输出
- 客户端 CPU 可观测
- 能判断 `client_limited`
- 多 Worker 下结果可合并
- 结果文件完整
- 不依赖第三方压测工具
- 单机 loopback 下可稳定重复

## 16. 实现状态

客户端、服务端 sink、`run_phase1.py`、`verify.py`、`analyze.py` 均已实现；当前客户端实现集中在：

```text
rebenchmark/src/client/client_main.cpp
```

已实现：

- pingpong / raw-open / frame-single / frame-pipeline
- 多 Worker、独立 epoll、连接分片
- 固定 rate、有界在途、批量发送
- planned_rtt / actual_rtt / client_lag
- 固定桶延迟直方图
- 客户端 CPU、队列、backpressure、client_limited
- warmup
- `--sink` 发送能力标定模式
- `--worker-weights` 按 P/E 核能力分配连接数和 rate
- 预热强制：`--warmup >= 10`；正式采样至少 30 s
- JSON / report / cmd 输出

当前为单进程多 Worker；多进程可作为同一台机器上的后续排障手段，不涉及多机。

## 17. 2026-12-12 客户端瓶颈修正

正式矩阵后发现 11B 的客户端上限约 650K。进一步诊断定位到两个客户端问题：

1. `process_recv` 每次调用创建并清零 `std::array<char, 65536> buffer{}`，高 QPS 下产生大量 64 KiB memset 和栈探测；
2. 客户端 5 个 Worker 平均分片，但 CPU 集合是 `10,16,17,18,19`，即 1 个 P-core + 4 个 E-core。等分后 E-core Worker 先饱和，P-core Worker 只有约 30% CPU。

修正：

- 接收缓冲改为每 Worker 复用一块 `kRecvBufSize`，`process_recv` 接收外部 buffer；
- 新增 `--worker-weights`，连接数和 offered rate 都按权重分配；
- 默认仍为等权，保持旧结果可复现。

诊断数据（未锁频，不可直接作为正式结论）：

```text
11B raw-open echo, 200 conns, workers=5
weights=3,1,1,1,1

600K -> client CPU 2.855, client_limited=false
700K -> client CPU 4.310, client_limited=false
800K -> client CPU 4.979, client_limited=true
1.0M -> client CPU 4.999, client_limited=true
1.2M -> client CPU 5.000, client_limited=true, P99 1.36 ms
```

因此“650K 客户端上限”是旧客户端的容量，不是服务端容量。正式重跑前必须锁频，并用 `--worker-weights 3,1,1,1,1` 重新标定 11B。

补充：客户端全部改用 4 个 E 核（16–19）时，600K 已经打满 4.0/4 核，虽然统计同构、简单，但容量明显低于 1P+4E；它适合做同构标定，不适合追服务端容量。若采用 4E 客户端，应同时固定服务端 Async Worker 到另外 4 个 E 核，并明确 11B 上限约 600K。