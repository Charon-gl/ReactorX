# 4E 多进程客户端 vs 5E 单进程客户端

这个目录是独立实验，不修改 `rebenchmark/scripts/run_phase1.py`。

## 目的

验证两件事：

1. **4 个 E 核、4 个客户端进程、每进程 1 个 Worker** 是否比单进程 5E
   更适合正式矩阵；
2. 4E 多进程在 Async 场景下是否完全避开超线程干扰。

## CPU 方案

### 4E 多进程

```text
client p0 : E16, worker=1, main=E16
client p1 : E17, worker=1, main=E17
client p2 : E18, worker=1, main=E18
client p3 : E19, worker=1, main=E19

server sync  : P0,P2,P4,P6,P8
server async : P0,P2,P4,P6,P8 + workers E12,E13,E14,E15

空闲：P10,P11（统计阶段用 P10）
```

- 客户端 4 个进程对应 4 个独立 E 核，无 SMT；
- Async 服务端 Worker 使用另外 4 个 E 核，无客户端/服务端重叠；
- P10/P11 不参与数据路径；每轮结束后聚合统计切到 P10；
- 这组配置没有客户端/服务端跨进程超线程对。

### 5E 单进程基线

```text
client process : E12,E16,E17,E18,E19
client workers : 5
client main    : E12

server async workers : P11,E13,E14,E15
server sync         : P0,P2,P4,P6,P8

空闲：P10（统计阶段用 P10）
```

## 运行

本脚本**不锁频**。请在你已经锁频的 sudo 环境里运行：

```bash
sudo python3 rebenchmark/experiments/client_4e_multi/run_single_round.py \
  --configs 4e_multi,5e_single \
  --models sync,async \
  --rates 600000,1000000,2000000,3000000
```

只测 4E 多进程：

```bash
sudo python3 rebenchmark/experiments/client_4e_multi/run_single_round.py \
  --configs 4e_multi --models sync,async \
  --rates 600000,1000000,2000000,3000000
```

每个 case 只跑一次，固定：

```text
warmup = 10 s
duration = 30 s
payload = 11 B
conns = 200（4E 时每个进程 50）
depth = 64
```

输出默认在：

```text
rebenchmark/experiments/client_4e_multi/data/<timestamp>/
```

也可以显式 `--out`。

## 输出

每个 case：

```text
<config>/<model>/4e_multi_sync_11b_r2000k/
├── cmd.txt
├── server.log
├── server_stats.jsonl
├── p0/ p1/ p2/ p3/       # 4E 时有四个子进程目录
│   ├── client_result.json
│   ├── client_report.log
│   └── cmd.txt
└── aggregate.json
```

根目录：

```text
env.json
results.csv
summary.json
```

`env.json` 记录运行开始/结束时的 governor、`no_turbo`、boost 和每个 CPU
的 `scaling_cur_freq` / `scaling_min_freq` / `scaling_max_freq` /
`thread_siblings`，用于事后判断这轮是否锁频、是否发生频率漂移。
`results.csv` 另外包含 `backpressure_ratio`、`send_queue_max` 和
`client_lag_max_us`。

`aggregate.json` 保留每个子进程的原始结果。因为客户端 JSON 只有
分位数、没有直方图，聚合后的 P99 是**按 completed 加权**的近似值，
同时记录 `planned_p99_max_us`；不要把聚合 P99 当成精确直方图合并结果。

## 预期对比

关注：

- `goodput_qps` / `qps_ratio`：4E 四进程是否比 5E 单进程更早掉速；
- `client_cpu_cores`：4E 是否稳定在 4.0 附近；
- `max_worker_cpu`：每个进程的单 Worker 是否先到 1.0；
- `client_limited`：发送不足或非 pipeline 背压才置位；
- `server_cpu_pct` / `server_rss_mb`；
- Sync 与 Async 的差异是否来自客户端资源变化。

## 未锁频冒烟结果

11B raw-open，200 conns，单次：

| Model | Offered | Goodput | Ratio | 客户端 CPU | P99 |
|---|---:|---:|---:|---:|---:|
| sync | 600K | 600K | 1.000 | 4.000 | 1.11 ms |
| sync | 1M | 1M | 1.000 | 4.000 | 1.15 ms |
| sync | 2M | 2M | 1.000 | 4.000 | 1.50 ms |
| sync | 3M | 3M | 1.000 | 4.000 | 1.63 ms |
| async | 1M | 1M | 1.000 | 4.000 | 1.50 ms |
| async | 2M | 2M | 1.000 | 4.000 | 1.64 ms |
| async | 3M | 3M | 1.000 | 4.000 | 1.96 ms |

全部 `max_worker_cpu=1.000`、`client_limited=false`、错误/超时为 0。
说明 4E 多进程并不是“600K 上限”；未锁频下可以到 3M。
锁频后需要复核 P99 和客户端受限点。

同一脚本对比 5E 单进程：

| Config | Model | Offered | Client CPU | P99 |
|---|---|---:|---:|---:|
| 4e_multi | sync | 2M | 4.0 | 1.50 ms |
| 5e_single | sync | 2M | 5.0 | 1.09 ms |
| 4e_multi | sync | 3M | 4.0 | 1.63 ms |
| 5e_single | sync | 3M | 5.0 | 1.33 ms |
| 4e_multi | async | 2M | 4.0 | 1.64 ms |
| 5e_single | async | 2M | 5.0 | 1.26 ms |
| 4e_multi | async | 3M | 4.0 | 1.96 ms |
| 5e_single | async | 3M | 5.0 | 1.57 ms |

- 4E 多进程更省客户端核、Async 服务端保留完整 4E；
- 5E 单进程 P99 更低、直方图精确；
- 4E 多进程 3M 时 4 个 Worker 全部到 1.0，锁频后可能先受限。

## 锁频复测（20261212_123409，用户确认）

用户确认这轮在锁频环境运行；16 个 case 全部完成，`failed=0`，
11B raw-open，200 conns，单次：

| Config | Model | 3M P99 | 3M 客户端 CPU | 3M 背压 |
|---|---|---:|---:|---:|
| 4e_multi | sync | 1.204 ms | 4.0 | 16,284 |
| 5e_single | sync | 0.968 ms | 5.0 | 0 |
| 4e_multi | async | 1.476 ms | 4.0 | 100,100 |
| 5e_single | async | 1.152 ms | 5.0 | 0 |

- 16/16 成功，`qps_ratio` 在 `0.99994–0.99998`，错误/超时为 0；
- 5E P99 全面更低，3M 背压为 0；
- 4E 只用 4.0 核，但 3M 发送队列已打满，接近客户端容量边缘；
- **正式矩阵推荐 5E 单进程**，4E 作为少占一个 E 核的备选。

> 这轮目录没有保存当轮 `env.json`；当前 `governor=powersave`、
> `no_turbo=0` 是测试后的恢复状态，不能作为测量时快照。锁频状态以
> 用户确认为准。下一轮脚本会生成 `env.json`，记录 start/end 的
> governor、no_turbo 和每个 CPU 的频率/拓扑。

## 注意

- 4E 多进程需要 4 个客户端进程；这是与 5E 单进程的主要差异；
- 本脚本只测 `raw-open`，没有覆盖 A1 `conns=1`；
- 如果 4E 多进程进入正式 A1，`conns<4` 时只能启动 `min(4, conns)` 个进程，
  `conns=1` 时只有 1 个进程，正式 runner 必须显式记录这个差异；
- 多进程不会增加物理核；它只是把 4 个 E 核拆成 4 个进程；
- 客户端 JSON 没有直方图，聚合 P99 是 completed 加权近似值；
- 统计阶段在 P10 执行，且在服务端停止后执行，不参与测量窗口；
- 这个脚本不进入正式矩阵；正式方案确认后再更新 `run_phase1.py`。