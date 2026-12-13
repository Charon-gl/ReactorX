# ReactorX 纯 TCP Benchmark 详细测试方案

> 状态：设计定稿，待实现
>
> 范围：单机 loopback
>
> 服务端拓扑：1 MainReactor + 4 SubReactor
>
> 对照原则：Sync / Async 使用相同的服务端和客户端 CPU 资源

## 1. 测试目标

本轮回答四个问题：

1. 框架 Raw TCP 数据路径的闭环 RTT、吞吐和连接扩展性如何？
2. Raw TCP 开环下，最大稳定 Goodput 和 SLO 约束下的有效吞吐是多少？
3. 增加固定帧解析、粘包半包处理后，端到端增加多少成本？
4. 业务从 SubReactor 卸载到 Worker 后，成本与收益如何？

测试分层：

| 层次 | 场景 |
|---|---|
| 框架核心 | Raw TCP Echo |
| 协议增量 | Protocol-aware fixed-frame Echo |
| 执行模型 | Sync / Async |

本轮不做：

- HTTP / llhttp
- compute / delay / mixed
- 多机、跨 NUMA、独立客户端机器

## 2. 环境与资源

### 2.1 固定 CPU 分配

本机 `i7-13650HX`：

```text
P 核：0-11，6 个物理核，SMT 对
      0/1, 2/3, 4/5, 6/7, 8/9, 10/11
E 核：12-19，8 个物理核，无 SMT
```

当前候选 A（5E 单进程，容量最高）：

```text
client workers = 12,16,17,18,19
client main    = 12
server sync    = P0,2,4,6,8
server async   = P0,2,4,6,8 + P11 + E13,E14,E15
                 worker = 11,13,14,15
```

候选 B（4E 多进程，HT-free 替代）：

```text
client p0..p3 = E16,E17,E18,E19（每进程 1 worker）
server sync   = P0,2,4,6,8
server async  = P0,2,4,6,8 + E12,E13,E14,E15
```

两种候选的客户端配置都必须同时用于 Sync 和 Async，不能只给某一种模型加核。
详细取舍见 `docs/09_5e_ht_final_plan.md`。

服务端 Sync：

```bash
taskset -c 0,2,4,6,8 \
  ./rx_bench_server --port 17000 --sub 4 --model sync ...
```

服务端 Async（候选 A）：

```bash
taskset -c 0,2,4,6,8,11,13,14,15 \
  ./rx_bench_server --port 17000 --sub 4 --model async \
  --main-cpu 0 --sub-cpus 2,4,6,8 \
  --worker-cpus 11,13,14,15 ...
```

客户端（候选 A）：

```bash
taskset -c 12,16,17,18,19 \
  ./rx_bench_client ... \
  --client-cpus 12,16,17,18,19 --main-cpu 12
```

### 2.2 公平调整

本机 E 核只有 8 个：

```text
5E 客户端 + 4E Async Worker = 9E
```

因此候选 A 必须从 P 核借一个 Worker，并让 Client main 使用非 SMT 的 E12，
从而避免客户端/服务端跨进程超线程。

候选 B 使用 4E 客户端 + 4E Async Worker，完全避开 HT，但客户端少一个 E 核，
绝对容量需要实测；多进程客户端只作为候选实验，不默认进入正式 runner。

不允许通过占用服务端 P 核 sibling 来给客户端“加核”；这会引入 HT 竞争。

### 2.3 环境记录

每轮记录：

- 日期、主机名
- CPU 型号、核拓扑
- 内核版本
- governor
- g++ / cmake
- ReactorX commit
- 构建类型
- 服务端/客户端 taskset
- 服务端参数、客户端参数
- 预热、时长、重复次数

## 3. 指标定义

### 3.1 吞吐

```text
offered_rate     客户端计划每秒发起的请求数
actual_send_rate 客户端实际发出的请求数 / 时间
goodput          完整回显完成的请求数 / 时间
bytes_per_sec    完整回显字节数 / 时间
qps_ratio        goodput / offered_rate
```

### 3.2 延迟

| 名称 | 定义 |
|---|---|
| `planned_rtt` | 计划发送时间 → 完整回显 |
| `actual_rtt` | 实际开始发送 → 完整回显 |
| `send_done_rtt` | 实际发送完成 → 完整回显 |
| `client_lag` | 实际发送开始 - 计划发送时间 |

Open-loop SLO 以 `planned_rtt` 为主，避免 Coordinated Omission。

### 3.3 SLO

候选：

```text
P99 ≤ 5 ms
P99 ≤ 10 ms
P99 ≤ 20 ms
```

SLO 通过条件：

- 所有正式重复均满足 P99 上限
- 零错误、零超时
- `qps_ratio ≥ 0.98`
- `client_limited = false`
- 非 pipeline 模式下 `backpressure / sent ≤ 1%`
- `frame-pipeline` 的 depth 窗口满导致的 backpressure 是模式本身，不计入客户端上限
- 服务端队列/RSS 无持续增长

### 3.4 饱和

Saturation 不设 P99 上限，但要求：

- 提高 Offered Rate 后 Goodput 进入平台
- 客户端未饱和
- 服务端无持续队列/内存增长
- 错误为零

## 4. 测试阶段总览

| 阶段 | 内容 | 目的 |
|---|---|---|
| Phase 0 | 构建、正确性、绑核检查 | 流程可用 |
| Phase S | Sync 冒烟 | 先跑通 |
| Phase C | 客户端标定 | 找客户端上限 |
| Phase A1 | Raw Ping-Pong | 闭环基线 |
| Phase A2 | Raw Saturation | 最大稳定 Goodput |
| Phase A3 | Raw SLO | 延迟约束吞吐 |
| Phase B1 | Frame Single-flight | 协议增量 |
| Phase B2 | Frame Pipeline | 在途深度影响 |
| Phase P | perf / 火焰图 | 瓶颈定位 |

执行顺序：

```text
Phase 0 -> Phase S -> Phase C
-> A1 -> A2 -> A3
-> B1 -> B2
-> Phase P
```

Sync 没跑通之前，不做 async，不做完整矩阵。

## 5. Phase 0：构建与正确性

### 5.1 构建

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
```

### 5.2 绑核检查

服务端启动后：

```bash
for t in /proc/<pid>/task/*; do
  echo "$(basename "$t") $(grep '^Cpus_allowed_list' "$t/status")"
done
```

期望：

- main：0
- sub：2,4,6,8
- worker（按候选）：
  - 5E 单进程：`11,13,14,15`
  - 4E 多进程：`12,13,14,15`
- 不允许 main/sub 落到 E 核
- 不允许客户端和服务端共享同一个物理核的 SMT sibling

### 5.3 正确性

Raw：

- 任意字节原样回显
- 分多次发送
- 一次多段
- 11 B / 16 KiB / 64 KiB

Frame：

- 一次一帧
- 半包
- 粘包
- 任意分段
- 多帧 ByteStream
- 响应顺序
- 缓冲上限

客户端：

- pingpong
- raw-open 字节偏移
- frame-single
- frame-pipeline
- 连接关闭/重连
- 无 FD 泄漏

## 6. Phase S：Sync 冒烟

### S1：Sync Raw Ping-Pong

```text
model=sync
protocol=raw
payload=11 B
conns=1,10,100,500
warmup=10 s
duration=30 s
reps=1
```

检查：

- 回显字节正确
- 零错误
- 客户端 CPU 有余量
- 服务端 RSS/FD 稳定
- 连接不提前关闭
- 结果文件完整

### S2：Sync Raw Open-loop

```text
model=sync
protocol=raw
payload=11 B
rate=100k,500k,1M
warmup=10 s
duration=30 s
reps=1
```

检查：

- offered / actual / goodput / qps_ratio
- client_lag
- send_queue
- planned_rtt / actual_rtt
- 客户端是否先饱和

通过 S1/S2 后才进入完整矩阵。

## 7. Phase C：客户端标定

### C1：最大发送能力

服务端：

```text
protocol=raw
model=sync
sink=on
```

客户端：

```text
mode=raw-open
sink=on
payload=11 B / 16 KiB / 64 KiB
conns=200（11 B 可 500）
warmup=10 s
duration=30 s
```

服务端和客户端都要启用 sink：服务端只读丢弃，客户端只统计发送，不等待回显完成。

输出：

```text
client_max_send_rate[payload]
client_cpu
send_queue
client_lag
```

### C2：Worker 扩展性

同一 payload、同一服务端配置：

```text
workers=1,2,4,5
```

观察 Goodput：

- 随 Worker 增加明显上升：客户端曾受限
- 平台：客户端资源基本用满
- 服务端先饱和：客户端有富余

### C3：回显接收能力

实际 echo 服务端，低服务端负载：

- 客户端发送 CPU
- 客户端接收 CPU
- 客户端总 CPU
- Goodput

执行命令：

```bash
sudo python3 rebenchmark/scripts/run_calibration.py \
  --mode echo --workers 5 --conns 200 \
  --warmup 10 --duration 30
```

默认回显 rate 网格：

| Payload | Echo Offered Rate |
|---|---|
| 11 B | 200k, 300k, 400k, 500k |
| 16 KiB | 100k, 150k, 200k, 250k |
| 64 KiB | 20k, 30k, 40k, 50k |

### C4：正式 rate 上限

```text
正式最高 rate ≤ 0.7 ~ 0.8 × client_max_send_rate
```

如果服务端在客户端上限之前饱和，是有效结果。  
## 8. Phase A1：Raw TCP Ping-Pong

| 参数 | 值 |
|---|---|
| 模型 | sync / async |
| 协议 | raw |
| Payload | 11 B / 16 KiB / 64 KiB |
| 连接数 | 1, 100, 500, 800 |
| 64 KiB 连接数 | 1, 100, 500 |
| 负载 | Closed-loop |
| 预热 | 10 s |
| 正式 | 30 s |
| 重复 | 2 次 |

指标：

- RTT P50/P95/P99/P99.9
- 完成 QPS
- MB/s
- 客户端 CPU
- 服务端 CPU
- 错误/超时

用途：

- 建立闭环基线
- 观察连接数增加时的平台
- 验证客户端在低连接数下不是瓶颈

## 9. Phase A2：Raw Stream Saturation

| 参数 | 值 |
|---|---|
| 模型 | sync / async |
| 协议 | raw |
| Payload | 11 B / 16 KiB / 64 KiB |
| 连接数 | 200（11 B 可用 500） |
| 在途上限 | 11 B: 64；16 KiB: 32；64 KiB: 8 |
| 负载 | Open-loop 固定 Offered Rate |
| 预热 | 10 s |
| 正式 | 30 s |
| 重复 | 扫描 1 次，平台点 2 次 |

初始 rate 网格：

| Payload | 候选 Offered Rate |
|---|---|
| 11 B | 100k, 200k, 300k, 400k（500k 仅作补充） |
| 16 KiB | 50k, 100k, 150k, 200k（250k 仅作补充） |
| 64 KiB | 10k, 20k, 30k, 40k, 50k（60k+ 仅作补充） |

正式 rate 受 Phase C 的 `client_max_send_rate` 约束，而且必须使用 C3 echo 上限，不能直接用 C1 sink 发送上限。C3（`data/20261212_012207/calibration_echo`）已确认 11B 500k、16K 250k、64K 50k 都不受限；按 0.7~0.8 余量，正式主网格取上表，500k/250k/60k+ 只作为补充饱和点。原网格中的 11B 1.5M/2M、16K 500k+、64K 100k+ 不能用于正式 echo。

流程：

1. 从低 rate 开始。
2. 每档记录 Goodput、P99、实际发送速率、客户端 CPU、队列。
3. 找到 Goodput 平台。
4. 平台附近增加 3 个点。
5. 如果客户端先饱和，标记 `client_limited`，不写服务端上限。

稳定饱和判定：

- Offered Rate 增加，Goodput 不再明显增加
- `qps_ratio` 可接受
- 客户端未饱和
- 服务端无持续队列/内存增长
- 零错误

## 10. Phase A3：Raw Stream SLO

复用 A2 曲线，对边界做正式确认。

| 参数 | 值 |
|---|---|
| SLO | P99 ≤ 5 ms / 10 ms / 20 ms |
| 模型 | sync / async |
| Payload | 3 种 |
| 候选点 | 每个 SLO 边界附近 1–2 个 rate |
| 预热 | 10 s |
| 正式时长 | 30 s；最终关键点可 60 s |
| 重复 | 3 次 |
| 延迟口径 | `planned_rtt` 为主，`actual_rtt` 辅助 |

SLO 吞吐定义：

> 在零错误、客户端未饱和、服务端无持续积压的前提下，所有重复实验都满足 P99 上限的最高 Offered Rate 对应的 Goodput。

输出表：

| Payload | Saturation Goodput | 5 ms SLO | 10 ms SLO | 20 ms SLO |
|---|---|---|---|---|
| 11 B | 实测 | 实测 | 实测 | 实测 |
| 16 KiB | 实测 | 实测 | 实测 | 实测 |
| 64 KiB | 实测 | 实测 | 实测 | 实测 |

如果客户端上限低于 SLO 边界，标记：

```text
client_bound = true
slo_measurable = false
```

## 11. Phase B1：Protocol-aware Single-flight

| 参数 | 值 |
|---|---|
| 模型 | sync / async |
| 协议 | frame |
| Payload | 11 B / 16 KiB / 64 KiB |
| 连接数 | 10, 100, 500 |
| 负载 | 单连接闭环 |
| 预热 | 10 s |
| 正式 | 30 s |
| 重复 | 2 次 |

服务端：

- 逐帧解析
- 逐帧 `Send_Operation`
- 不做 response 拼接

对照：

- 与 A1 同 payload、同 conns、同 model
- 差值 = 固定帧解析、缓冲管理、发送粒度的端到端增量

## 12. Phase B2：Protocol-aware Pipeline

| 参数 | 值 |
|---|---|
| 模型 | sync / async |
| 协议 | frame |
| Payload | 11 B / 16 KiB / 64 KiB |
| Pipeline Depth | 1, 4, 16；11 B 可加 64 |
| 64 KiB Depth | 1, 4, 16 |
| 连接数 | 11 B/16 KiB: 100；64 KiB: 50 |
| 负载 | 有界在途 + Open-loop |
| 预热 | 10 s |
| 正式 | 30 s |
| 重复 | 2 次 |

每个 Depth 选 2 个 rate：

- 低负载
- 接近饱和
- 过载

检查：

- 同一连接响应顺序
- 响应帧数正确
- 多帧 ByteStream 不丢帧
- 客户端 outstanding 不失控
- 服务端 Worker 队列不持续增长

输出：

- 不同 Depth 的 Goodput
- P99
- 客户端 outstanding
- 服务端队列
- 与 Depth=1 的对比
## 13. Phase P：perf 与火焰图

> 新采集脚本：`rebenchmark/scripts/collect_flamegraph.py`；完整方案见
> `docs/10_flamegraph_collection.md`。旧命令只作为原理示例。
> 正式矩阵通过后再执行，且必须用 root/sudo 和锁频环境。

代表性场景：

- raw 11 B，sync/async
- raw 64 KiB，sync/async
- frame 64 KiB，sync/async
- pipeline 11 B，depth 16

服务端：

```bash
perf stat -p <server_pid> \
  -e instructions,cycles,cache-misses,cache-references,branch-misses,branch-instructions

perf record -g -p <server_pid>
perf sched latency
```

客户端：

```bash
perf stat -p <client_pid>
```

观察：

- IPC
- cache miss
- branch miss
- 用户态 / 内核态占比
- 客户端是否卡在 syscall / memcpy / 分配器
- 服务端是否卡在内存拷贝 / TCP 栈

## 14. 测试矩阵汇总

| 阶段 | 场景 | Payload | 负载 | 主要目标 | 模型 |
|---|---|---|---|---|---|
| S | Raw Ping-Pong | 11 B | Closed-loop | 冒烟 | sync |
| S | Raw Open-loop | 11 B | 固定 rate | 冒烟 | sync |
| C | 客户端标定 | 3 种 | sink / echo | 客户端上限 | sync |
| A1 | Raw Ping-Pong | 3 种 | Closed-loop | RTT/吞吐 | sync/async |
| A2 | Raw Stream | 3 种 | Open-loop | Saturation | sync/async |
| A3 | Raw Stream | 3 种 | Open-loop | SLO | sync/async |
| B1 | Frame Single-flight | 3 种 | 单连接闭环 | 协议增量 | sync/async |
| B2 | Frame Pipeline | 3 种 | 有界在途 + Open-loop | Depth 影响 | sync/async |
| P | perf | 代表性 | 峰值 | 瓶颈定位 | sync/async |

## 15. 输出数据

### 15.1 目录

```text
rebenchmark/data/YYYYMMDD_HHMMSS/
├── env.json
├── build.txt
├── results.csv
├── summary.md
└── <phase>_<scenario>_<rep>/
    ├── client_report.log
    ├── client_result.json
    ├── client_latency_hist.csv
    ├── server_stats.jsonl
    ├── server.log
    ├── cmd.txt
    └── env.json
```

### 15.2 汇总 CSV 字段

```text
timestamp, phase, group, scenario, model, protocol,
payload_bytes, conns, workers, depth,
offered_rate, actual_send_rate, goodput_qps, qps_ratio,
lat_planned_p50_us, lat_planned_p95_us, lat_planned_p99_us,
lat_planned_p999_us, lat_actual_p99_us,
client_lag_p99_us, send_queue_max, backpressure, backpressure_ratio,
errors, timeouts, client_cpu_cores, client_cpu_util,
client_limited, server_cpu_pct, server_rss_mb, server_fd,
worker_queue_max, valid, notes
```

### 15.3 原始数据

- 保留每轮 `client_result.json`
- 保留 `server_stats.jsonl`
- 保留命令和参数
- 不只保留最终汇总
- 不只保留最好一轮

## 16. 结果有效性

正式结果必须满足：

- 服务端零错误
- 客户端零错误/零超时
- `client_limited = false`
- `actual_send_rate / offered_rate ≥ 0.98`
- 客户端 CPU 未持续 ≥ 90%
- 客户端发送队列不持续增长
- 服务端 Worker 队列不持续增长
- 服务端 RSS/FD 稳定
- 重复测试保留原始值和 median

以下任一成立：

```text
valid = false
reason = client_limited | server_overload | connection_error | config_error
```

报告中必须明确：

- 单机 loopback
- 服务端 9 核 + 客户端 5 核
- sync/async 客户端资源相同
- 哪些点是客户端上限
- 哪些点不能归因于框架
- 协议增量包含哪些成本

## 17. 执行流程

### 17.1 构建

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
```

### 17.2 预检

- 检查端口空闲
- 提高 FD 上限
- 检查 governor
- 检查服务端/客户端核集合
- 检查服务端二进制
- 检查 `perf` 权限
- 检查 `psutil`
- 检查磁盘空间
- 启动服务端并确认 main/sub 绑核

### 17.3 冒烟

```bash
taskset -c 0,2,4,6,8,12,13,14,15 \
  ./rx_bench_server --port 17000 --sub 4 --model sync --protocol raw

taskset -c 10,16,17,18,19 \
  ./rx_bench_client --host 127.0.0.1 --port 17000 \
    --mode pingpong --conns 100 --payload 11 \
    --warmup 10 --duration 30
```

### 17.4 正式测试

- 服务端按场景启动
- 每轮预热后重置统计
- 每轮结束等待队列排空
- 服务端异常退出则该轮无效
- 每轮保存原始日志和结果

### 17.5 收尾

- 停止服务端
- 检查 RSS/FD 是否回收
- 检查端口是否释放
- 生成 `results.csv`
- 生成 `summary.md`

## 18. 分析要求

分析脚本至少输出：

- A1：不同 conns 的 RTT 和 Goodput
- A2：Offered Rate → Goodput / P99 曲线
- A3：三种 SLO 下的最大 Goodput
- B1：与 A1 的协议增量
- B2：不同 Depth 的 Goodput / P99
- Sync vs Async：同 payload、同 conns、同 rate 的对比
- 客户端 CPU / 队列 / lag
- 服务端 CPU / 队列 / RSS
- `client_limited` 点列表

报告必须区分：

- 框架 Raw TCP 路径
- 协议解析增量
- 执行模型成本
- 客户端上限
- 单机 loopback 限制

## 19. 已知限制与风险

### 19.1 单机 loopback

- 客户端和服务端共享内存带宽、内核协议栈、CPU
- 结果不是真实物理网卡吞吐
- 客户端可能先于服务端饱和
- 不能把单机结果直接外推到生产网络

### 19.2 客户端瓶颈

- 5 个客户端核可能不足以打满服务端
- 高 QPS / 64 KiB 场景更容易客户端受限
- 必须通过 Phase C 标定
- 必须标记 `client_limited`

### 19.3 绑核

- 外部 `taskset` 控制进程核集合
- 框架内部固定 main/sub 到 P 核
- Worker 在 rebenchmark 内固定到 E 核
- per-role CPU 归因仍不精确
- 不允许只给 sync 或 async 增加客户端核

### 19.4 计数器

- 本轮不改框架计数器
- 多帧 ByteStream 逐帧 `Send_Operation`
- 正常 keepalive 下计数归 0 不主动关闭
- 半关闭/主动关闭作为 verify 边界，不进入主流程假设

### 19.5 协议层

- 只做固定长度帧
- 不覆盖 Length-Prefix、HTTP、RPC
- 协议解析成本是端到端增量，不是单个函数的 CPU 时间
- 半包/粘包依赖客户端发送模式，需要专门验证

## 20. 验收标准

方案执行完成的最低标准：

- 框架绑核生效：main/sub 在 P 核
- 客户端固定在 5 个物理核，sync/async 相同
- S1/S2 sync 冒烟通过
- 客户端 Phase C 标定完成
- A1/A2/A3/B1/B2 均有有效结果或明确 `client_limited` 标记
- 每轮原始数据完整
- `results.csv` 和 `summary.md` 可复现
- 所有结论标注测量边界
- 不把客户端上限写成服务端容量
- 不把单机 loopback 写成生产网络性能

## 21. 后续实现顺序

1. `rebenchmark` 目录、CMake、公共模块
2. 服务端 raw sync
3. 客户端 pingpong
4. `verify.py`、sync 冒烟
5. 客户端 raw-open + 客户端自检
6. 服务端 frame + Worker
7. B1/B2
8. `run_phase1.py`、`analyze.py`
9. 完整矩阵

## 22. 当前实现与启动方式

已实现：

```text
rebenchmark/build/rx_bench_server
rebenchmark/build/rx_bench_client
rebenchmark/scripts/preflight.py
rebenchmark/scripts/verify.py
rebenchmark/scripts/run_smoke.py
rebenchmark/scripts/run_correctness.py
rebenchmark/scripts/run_smoke_suite.py
rebenchmark/scripts/run_calibration.py
rebenchmark/scripts/run_phase1.py
rebenchmark/scripts/analyze.py
rebenchmark/scripts/plot_formal.py
rebenchmark/scripts/diagnose_client.py
rebenchmark/scripts/bench_common.py
```

### 22.1 构建

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j

cmake -S rebenchmark -B rebenchmark/build \
  -DREACTORX_BUILD_DIR="$PWD/build" \
  -DCMAKE_BUILD_TYPE=Release
cmake --build rebenchmark/build -j
```

### 22.2 正确性

```bash
sudo python3 rebenchmark/scripts/run_correctness.py
```

该脚本一次覆盖：

```text
sync/async × raw/frame × 11 B/16 KiB/64 KiB
```

也可以单独使用 `verify.py`：

```bash
sudo python3 rebenchmark/scripts/verify.py --model sync --payload 16384
```

`run_correctness.py` 和 `verify.py` 都会启动 preflight 锁频，因此必须用 root。

### 22.3 锁 CPU 功率

锁频是强制项，不是可选项。所有测试都必须通过 root 运行：

```bash
sudo python3 rebenchmark/scripts/preflight.py --hold
```

它会：

- 保存原 governor / no_turbo / boost / 频率
- 切换 performance
- 保持 turbo/boost 开启（锁最高频，不是锁基频）
- 强制锁定 `scaling_min_freq = scaling_max_freq`
- 收到 SIGINT/SIGTERM 后恢复原状态

如果 cpufreq sysfs 不存在或无法锁频，preflight 直接失败，测试不应继续。

历史数据说明：`20261212_003102` 和 `20261212_003426` 的 env 中 `no_turbo=1`，属于“锁基频/关闭 turbo”，不能和旧 performance governor + turbo 的数据比较，也不能作为正式结论；修复后需要重跑。

`run_smoke.py` 也会自动启动/停止锁频，因此必须用 sudo：

```bash
sudo python3 rebenchmark/scripts/run_smoke.py ...
```

### 22.4 预热

客户端内置：

```bash
--warmup 10
```

预热期间仍发压，但不计入正式统计。正式统计从 `measure_start_ns` 开始。  
正式测试必须满足 `--warmup >= 10`，采样默认 30 s，可选 60 s。

### 22.5 冒烟

一次跑完 sync/async 冒烟：

```bash
sudo python3 rebenchmark/scripts/run_smoke_suite.py
```

默认用例：

- sync raw pingpong 11 B
- sync raw open 11 B
- async raw pingpong 11 B
- async frame pipeline 11 B

只跑单次时仍可用：

```bash
sudo python3 rebenchmark/scripts/run_smoke.py \
  --model sync --protocol raw --mode pingpong \
  --conns 100 --workers 5 --payload 11 \
  --warmup 10 --duration 30
```

输出：

```text
rebenchmark/data/<timestamp>/smoke/
```

### 22.6 客户端标定

一次跑完 3 种 payload × 1/2/4/5 Worker 的 sink 标定：

```bash
sudo python3 rebenchmark/scripts/run_calibration.py
```

默认：

```text
11 B   per-worker 400k QPS, depth 64
16 KiB per-worker 100k QPS, depth 32
64 KiB per-worker 20k QPS,  depth 8
```

输出：

```text
rebenchmark/data/<timestamp>/calibration/
├── calibration.csv
├── summary.json
└── raw_sink_<payload>b_w<workers>/
```

### 22.7 正式一键运行

`run_phase1.py` 按 A1 → A2 → A3 → B1 → B2 顺序执行，默认 288 个 case，锁一次频：

```bash
sudo python3 rebenchmark/scripts/run_phase1.py
```

正式前归档旧数据（脚本会跳过已经包含 `formal/` 的目录）：

```bash
sudo bash rebenchmark/scripts/archive_preformal.sh
```

先检查矩阵、不启动服务：

```bash
python3 rebenchmark/scripts/run_phase1.py --dry-run
```

中断后继续同一个输出目录：

```bash
sudo python3 rebenchmark/scripts/run_phase1.py \
  --resume --out rebenchmark/data/<timestamp>/formal
```

跑完自动生成：

```text
results.csv
summary.json
summary.md
summary_median.json
plan.json
env.json
```

也可以单独重跑分析和图表：

```bash
python3 rebenchmark/scripts/analyze.py \
  --run-dir rebenchmark/data/<timestamp>/formal

python3 rebenchmark/scripts/plot_formal.py \
  --run-dir rebenchmark/data/<timestamp>/formal \
  --out rebenchmark/analysis/<timestamp>/charts
```

### 22.8 当前限制

- 客户端当前单进程多 Worker
- 多进程尚未封装进脚本
- Phase P（perf）需要额外 perf 权限，默认不进入一键正式流程

### 22.9 数据目录与 FD

每次测试必须：

- 将 nofile 提升到 hard limit
- 按时间戳创建输出目录
- 保存服务端统计、客户端结果、命令、日志

`run_smoke.py` 固定输出：

```text
rebenchmark/data/<YYYYMMDD_HHMMSS>/smoke/
```

即使传入 `--out`，也只作为 base 目录，最终仍会追加时间戳。

## 23. 测试时长估算

以下按当前矩阵、预热 10 s、正式采样 30 s（A3 关键点可 60 s）和重复次数估算。实际时长会受客户端上限、SLO 边界搜索和失败重试影响。

| 阶段 | 单次构成 | 预计时长 |
|---|---|---:|
| Phase 0 构建与验证 | 构建 + raw/frame + sync/async 正确性 | 15–20 min |
| Phase S sync 冒烟 | S1 4 档 ×40 s + S2 3 档 ×40 s | 5 min |
| Phase C 客户端标定 | 3 payload × 预热 10 s + 采样 30 s + worker/echo 检查 | 10–15 min |
| A1 Raw Ping-Pong | 2 model × 3 payload × 4 conns × 2 reps × 40 s | 30 min |
| A2 Raw Saturation | 扫描 1 次 + 平台点 2 次，30 s/次 | 45–50 min |
| A3 Raw SLO | 30 s × 3 reps；关键点 60 s | 45–50 min |
| B1 Frame Single-flight | 2 model × 3 payload × 3 conns × 2 reps × 40 s | 24 min |
| B2 Frame Pipeline | 2 model × 3 payload × 3 depth × 2 rate × 2 reps × 40 s | 48 min |
| Phase P perf/火焰图 | 代表性场景 4–6 个 ×30 s + 转换 | 5–10 min |
| **合计** | 不含分析、排障和重跑 | **约 4–5 h** |

单次 sync 冒烟：

```text
预热 10 s + 正式 30 s = 40 s
另加服务端启动、客户端连接、输出保存，约 50–60 s
```

正式执行时：

- 每轮必须预热 10 s
- 正式采样 30 s；最终关键 SLO 点可用 60 s
- 每轮结束等待队列排空
- 失败或 `client_limited` 的轮次保留原始数据，但标记无效
- 不把重跑最好结果当作唯一结果

## 24. 强制规则汇总

- 测试必须锁最高频（turbo/boost 开启），不能跳过
- 测试必须提高 nofile
- 测试必须预热 10 s
- 正式采样 30 s，关键 SLO 点可 60 s
- 结果必须按时间戳保存
- 每次测试必须记录时长
- 客户端受限必须标记，不能当服务端容量
- 框架层改动必须先提案并获批准