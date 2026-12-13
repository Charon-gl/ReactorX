# 连接数与服务端处理能力实验

> 状态：脚本已实现；5000 连接在 200K 下客户端先受限，矩阵最高连接数调整为 2000；2000@200K 冒烟已通过，正式 60 点待执行  
> 范围：sync + raw + 16 KiB，纯 TCP echo  
> 与吞吐/延迟实验分离：本实验单独一套矩阵、单独目录  
> 本轮不测服务端事件循环延迟；不修改 ReactorX 框架

## 1. 目标

吞吐/延迟实验回答“服务端能跑多快、P99 边界在哪里”。  
本实验回答一个不同的问题：

> 在总 offered rate 相同的情况下，连接数增加是否带来明显的服务端开销？

固定总速率，只改变连接数，观察：

- Goodput 是否保持；
- P99 是否上升；
- 服务端 CPU 是否上升；
- RSS / fd 是否按连接数增长；
- TCP 队列是否积压；
- 客户端是否先受限。

## 2. 两个实验的目录

正式执行使用统一 campaign 目录，但两个实验的数据不混在一起：

```text
rebenchmark/data/<timestamp>/
├── campaign.json
├── throughput_latency/
│   ├── plan.json
│   ├── env.json
│   ├── results.csv
│   ├── summary.json
│   └── ...
└── connscale/
    ├── plan.json
    ├── env.json
    ├── results.csv
    ├── summary.json
    └── ...
```

`throughput_latency` 就是原来的 158 点 A1/A2/A3/B1/B2 正式矩阵。  
`connscale` 是本实验的 60 点连接数矩阵。  
两个实验仍然各自启动/停止 CPU 锁，不嵌套。

## 3. 固定参数

```text
model    = sync
protocol = raw
mode     = raw-open
payload  = 16384 B
workers  = 5
depth    = 32
warmup   = 10 s
duration = 30 s
```

服务端：

```text
main = P0
sub  = P2,P4,P6,P8
```

客户端：

```text
E12,E16,E17,E18,E19
```

## 4. 矩阵

Offered rate：

```text
50K, 100K, 150K, 200K chunks/s
```

连接数：

```text
50, 100, 500, 1000, 2000
```

重复：

```text
3 次
```

合计：

```text
4 rates × 5 conns × 3 reps = 60 cases
```

### 为什么最低是 50 连接

`depth=32` 时总在途窗口：

```text
50 × 32 = 1600 in-flight
```

已有 16 KiB @200–250K 的 P99 约 2.4–2.8 ms，需要约 500–700 个在途请求。  
如果从 10 连接开始，`10 × 32 = 320` 会先触发客户端窗口限制，测到的是客户端瓶颈，不是服务端连接开销。
50 连接在 250K 下的锁频冒烟仍然出现客户端窗口受限，因此最终矩阵最高取 200K。

### 为什么最高是 2000 连接

2000 足以覆盖 fd、RSS、channel/connection 对象、epoll 集合和连接管理开销，同时避免
5000 连接下 5E 客户端先饱和：

```text
5000 @200K: qps_ratio=0.9748, client_limited=true
```

百万连接是后续独立实验，不在本轮矩阵中。

### 为什么最高取 200K

已有 16 KiB @250K 的冒烟结果：

```text
50 conns   @250K: qps_ratio=0.911, client_limited=true
5000 conns @250K: qps_ratio=0.779, client_limited=true
```

50 连接是客户端在途窗口先受限，5000 连接是 5E 客户端 CPU 先饱和；两者都不能归因于服务端。
5000 连接因此从矩阵移除，最高连接数改为 2000。300K 又已经进入服务端过载区，
因此最高 rate 仍取 200K。

## 5. 指标

| 指标 | 字段 | 说明 |
|---|---|---|
| Goodput | `goodput_qps` | 完整回显 chunks/s |
| 目标达成率 | `qps_ratio` | Goodput / offered rate |
| P99 | `lat_planned_p99_us` | 计划发送到完整回显 |
| 服务端 CPU | `server_cpu_pct`、`server_cpu_pct_max` | 进程总 CPU |
| 客户端 CPU | `client_cpu_cores`、`max_worker_cpu` | 排除客户端瓶颈 |
| RSS | `server_rss_mb`、`server_rss_mb_delta` | 最大值和测量窗口首尾差 |
| 服务端 TCP 队列 | `server_tcp_tx_queue_max_kb`、`server_tcp_rx_queue_max_kb` | 内核 socket 队列；默认异常上限 64 MiB，仅用于防止失控积压 |
| 客户端发送队列 | `send_queue_max`、`backpressure_ratio` | 客户端在途窗口 |
| 实际连接数 | `server_conns_established` | 服务端 ESTABLISHED 数量 |
| fd | `server_fds` | 服务端 fd 峰值 |

### 队列口径

Sync 没有 Async Worker 队列，因此：

```text
worker_queue_max = 0
```

服务端队列使用 `/proc/net/tcp` 中服务端端口的 ESTABLISHED socket：

```text
tx_queue:rx_queue
```

统计每秒写入 `server_stats.jsonl`，runner 取测量窗口内的最大值。

## 6. 服务端统计改动

`server_stats.jsonl` 新增：

```text
server_conns_established
server_tcp_tx_queue_kb
server_tcp_rx_queue_kb
```

客户端 `client_result.json` 新增：

```text
measure_start_ns
measure_end_ns
```

runner 用这两个时间戳筛选服务端统计窗口，避免把 warmup 的 CPU/RSS/队列算入正式结果。

没有修改：

```text
include/core/EventLoop.hpp
src/core/EventLoop.cpp
```

## 7. 脚本

### 7.1 连接数实验

```bash
python3 rebenchmark/scripts/run_connscale.py --help
```

默认：

```text
rates = 50000,100000,150000,200000
conns = 50,100,500,1000,2000
depth = 32
reps  = 3
```

dry-run：

```bash
python3 rebenchmark/scripts/run_connscale.py --dry-run \
  --out rebenchmark/data/<timestamp>/connscale
```

正式：

```bash
sudo python3 rebenchmark/scripts/run_connscale.py \
  --out rebenchmark/data/<timestamp>/connscale \
  --rates 50000,100000,150000,200000 \
  --conns 50,100,500,1000,2000 \
  --depth 32 \
  --reps 3 \
  --warmup 10 --duration 30
```

### 7.2 两个实验一起驱动

`run_experiments.py` 只负责顺序启动两个子 runner，不启动服务、不自己锁频：

```bash
# 只检查两个 plan，不启动服务
python3 rebenchmark/scripts/run_experiments.py --dry-run

# 正式：先 158 点，后 60 点
sudo python3 rebenchmark/scripts/run_experiments.py \
  --reps 1 --a2-reps 1 --a3-reps 1 \
  --conn-reps 3
```

默认输出：

```text
rebenchmark/data/<timestamp>/
├── campaign.json
├── throughput_latency/
└── connscale/
```

### 7.3 分析

```bash
python3 rebenchmark/scripts/analyze_connscale.py \
  --run-dir rebenchmark/data/<timestamp>/connscale

python3 rebenchmark/scripts/plot_connscale.py \
  --run-dir rebenchmark/data/<timestamp>/connscale
```

`summary.md` 按 rate 分组，列出连接数、Goodput、P99、CPU、RSS、TCP 队列、实际连接数和相对最低连接数的差值。

## 8. 冒烟

### 8.1 50 连接 + 200K

```bash
sudo python3 rebenchmark/scripts/run_smoke.py \
  --model sync --protocol raw --mode raw-open \
  --payload 16384 --conns 50 --workers 5 --depth 32 \
  --rate 200000 --warmup 10 --duration 30 \
  --out rebenchmark/data/connscale_smoke
```

检查：

```text
client_limited = false
qps_ratio >= 0.98
backpressure_ratio <= 0.01
errors = 0
timeouts = 0
```

### 8.2 2000 连接 + 50K

```bash
sudo python3 rebenchmark/scripts/run_smoke.py \
  --model sync --protocol raw --mode raw-open \
  --payload 16384 --conns 2000 --workers 5 --depth 32 \
  --rate 50000 --warmup 10 --duration 30 \
  --out rebenchmark/data/connscale_smoke
```

检查：

```text
server_conns_established 接近 2000
server_fds 正常
```

### 8.3 2000 连接 + 200K

```bash
sudo python3 rebenchmark/scripts/run_smoke.py \
  --model sync --protocol raw --mode raw-open \
  --payload 16384 --conns 2000 --workers 5 --depth 32 \
  --rate 200000 --warmup 10 --duration 30 \
  --out rebenchmark/data/connscale_smoke
```

这是当前矩阵的最高连接数 + 最高 rate 组合。  
5000@200K 曾失败（`qps_ratio=0.9748`、`client_limited=true`），因此 5000 已从矩阵移除。

2000@200K 的锁频冒烟结果：

```text
qps_ratio       = 1.000
client_limited  = false
P99             = 11.14 ms
client CPU      = 4.095 / 5
server CPU      = 283%
server tx queue = 39.6 MB
```

该点通过；正式矩阵可以执行。

如果 2000 连接建连失败或 `server_conns_established` 明显不足，先修：

- 客户端建连超时/节奏；
- accept backlog；
- fd 上限；
- 服务端 slot 扩容。

冒烟不通过，不跑 60 点正式矩阵。

## 9. 有效性

每个 `(rate, conns, rep)`：

```text
returncode = 0
errors = 0
timeouts = 0
qps_ratio >= 0.98
client_limited = false
server_conns_established 接近目标连接数
```

比较时：

- 同一 rate 下，以 `conns=50` 为基线；
- 看 500/1000/2000 的 P99、CPU、RSS、TCP 队列变化；
- 如果 P99/CPU 随连接数上升，而 Goodput 保持，才是连接管理开销；
- 如果 RSS 线性增长但 P99/CPU 平坦，说明主要是内存/fd 成本；
- 如果所有指标平坦，说明当前 2000 连接范围内连接管理开销不显著。

## 10. 当前限制

- 本轮不测事件循环延迟；
- 不做 async；
- 不做 frame；
- 不做百万连接；
- 单机 loopback，结论不能外推到多机；
- 服务端统计每秒一行，短时 TCP 队列尖峰可能被采样漏掉。