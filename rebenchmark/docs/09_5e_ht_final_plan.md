# 5E / 4E 多进程客户端方案与 HT 约束

> 状态：第二轮 16 点锁频复测完成（用户确认已锁频）；正式矩阵推荐 5E 单进程，
> 4E 多进程保留为备选；目录缺少当轮 `env.json` 快照，正式矩阵未开始。
>
> 适用：`rebenchmark/` 裸 TCP 矩阵
>
> 本文替代此前“1P+4E + `--worker-weights 3,1,1,1,1`”的临时方案。

## 0. 当前两个候选

```text
候选 A：5E 单进程
  client workers = E12,E16,E17,E18,E19
  client main    = E12
  server async   = P11 + E13,E14,E15

候选 B：4E 多进程
  client p0..p3  = E16,E17,E18,E19
  server async   = E12,E13,E14,E15
  每轮结束后聚合统计放 P10
```

两者都避开跨进程 HT。第一轮未锁频诊断和第二轮锁频复测（用户确认）
都能跑到 3M；第二轮锁频下 5E 的 P99 更低、3M 无背压，正式推荐见 5.6。
最终仍以正式矩阵和 P99/SLO 为准。

## 1. 机器拓扑

本机为 `i7-13650HX`：

```text
P 核：0-11，共 6 个物理核，SMT 对为
      0/1, 2/3, 4/5, 6/7, 8/9, 10/11
E 核：12-19，共 8 个物理核，无 SMT
```

验证命令：

```bash
lscpu -e=CPU,CORE,ONLINE,MAXMHZ,MINMHZ,MHZ
for c in 0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19; do
  printf 'cpu%-2s ' "$c"
  cat /sys/devices/system/cpu/cpu$c/topology/thread_siblings_list
done
```

关键事实：

- P 核有超线程，E 核没有；
- 不能把客户端和服务端分别放到同一个 P 核的两个 sibling 上；
- `10/11` 是同一个 P 核的 sibling；
- E12 和 E16-19 是 5 个独立 E 核。

## 2. 为什么 5E 会遇到 HT 问题

如果直接采用“客户端 5E + 主线程 P10”：

```text
client workers = 12,16,17,18,19
client main    = 10
server async   = 11,13,14,15
```

则：

- 客户端主线程在 P10；
- Async 服务端 Worker 0 在 P11；
- P10/P11 是同一个 P 核的两个 sibling；
- 客户端主线程虽然大部分时间在 sleep，但启动、退出和统计时会和
  Async Worker 0 争同一个物理核；
- 这是跨进程 HT 干扰，正式对比不应接受。

而且机器只有 8 个 E 核：

```text
客户端 5E + Async Worker 4E = 9E > 8E
```

所以 5E 客户端和 4 个 E 核 Async Worker 不可能同时成立，必须从 P 核借一个，
并解决 HT 问题。

## 3. 最终 CPU 方案（HT-free）

### 3.1 客户端

```text
client process : 12,16,17,18,19
client workers : 12,16,17,18,19
client main    : 12
```

含义：

- 数据面全部在 5 个 E 核，没有 P/E 混用；
- Client main 只负责 barrier、sleep、统计和退出，测量期间不跑数据路径；
- main 和 worker 0 共用 E12 这一个**非 SMT** 逻辑核；
- 不会出现两个 sibling 线程互相抢执行单元的情况；
- 不需要 `--worker-weights`，默认等权即可。

如果坚持把 main 放在 P10，就必须把 Async Worker 放到别的 P 核；但 P10/P11
仍会形成 HT 对，或者要改动服务端 main/sub 的资源，最终更复杂。因此选择
main 放 E12。

### 3.2 服务端 Sync

```text
main   = 0
sub    = 2,4,6,8
worker = 不启动
```

使用 P 核的偶数 sibling，避开 1/3/5/7/9；E 核不参与 Sync 服务端。

### 3.3 服务端 Async

```text
main    = 0
sub     = 2,4,6,8
worker  = 11,13,14,15
```

即：

- main + 4 sub 仍在 P0/P2/P4/P6/P8；
- 4 个 Worker 使用 P11 + E13/E14/E15；
- P11 的 sibling 是 P10，而 P10 在最终方案中**空闲**；
- P11 上没有客户端线程，因此没有跨进程 HT 竞争；
- E13-15 是 3 个独立 E 核，无 SMT。

### 3.4 完整 CPU 占用

```text
客户端：E12, E16, E17, E18, E19
        （main 与 worker0 共用 E12，非 SMT）

Sync 服务端：P0, P2, P4, P6, P8

Async 服务端：P0, P2, P4, P6, P8, P11, E13, E14, E15

空闲：P1, P3, P5, P7, P9, P10
```

检查：

- P 核：服务端只使用偶数 sibling，P11 使用后 P10 仍空闲；
- E 核：8 个 E 核全部分配，没有两个进程抢同一个 E 核（E12 是客户端
  main/worker 同进程共用，main 测量期间 sleep）；
- 不存在客户端和服务端跨进程 SMT 对。

### 3.5 启动命令

服务端 Sync：

```bash
taskset -c 0,2,4,6,8 \
  ./rx_bench_server --port 17000 --sub 4 --model sync ...
```

服务端 Async：

```bash
taskset -c 0,2,4,6,8,11,13,14,15 \
  ./rx_bench_server --port 17000 --sub 4 --model async \
  --main-cpu 0 --sub-cpus 2,4,6,8 \
  --worker-cpus 11,13,14,15 ...
```

客户端：

```bash
taskset -c 12,16,17,18,19 \
  ./rx_bench_client ... \
  --client-cpus 12,16,17,18,19 \
  --main-cpu 12
## 4. 诊断数据（未锁频，仅定向）

以下数据用于确定方向，不是正式结果。每次一个点，预热 10 s，
采样 30 s，错误/超时均为 0。

### 4.1 5E + Sync 服务端

```text
client workers = 12,16,17,18,19
main           = 10（早期版本，仅用于容量判断）
```

| Offered | Goodput | Ratio | 客户端 CPU | P99 |
|---:|---:|---:|---:|---:|
| 600K | 600K | 1.000 | 5.0 | 0.96 ms |
| 800K | 800K | 1.000 | 5.0 | 0.97 ms |
| 1M | 1M | 1.000 | 5.0 | 0.96 ms |
| 1.2M | 1.2M | 1.000 | 5.0 | 1.00 ms |
| 1.5M | 1.5M | 1.000 | 5.0 | 1.01 ms |
| 2M | 2M | 1.000 | 5.0 | 1.04 ms |
| 3M | 3M | 1.000 | 5.0 | 1.22 ms |

每个 Worker 的 CPU 都是约 `1.000`，没有 P/E 不均衡。

### 4.2 1P+4E + 加权（对照，未采用）

```text
client = P10 + E16-19
weights = 3,1,1,1,1
```

| Offered | Goodput | Ratio | 客户端 CPU | P99 |
|---:|---:|---:|---:|---:|
| 600K | 600K | 1.000 | 2.905 | 1.54 ms |
| 1.2M | 1.2M | 1.000 | 5.0 | 1.23 ms |
| 1.5M | 1.5M | 1.000 | 5.0 | 1.46 ms |
| 2M | 2M | 1.000 | 5.0 | 1.63 ms |

1P+4E 没有表现出更高的上限，且在 2M 的 P99 更高；3M 点没有完成。
因此不再把加权分片作为正式方案。

### 4.3 5E + Async 服务端

早期（存在 HT 风险）配置：

```text
client main = P10
server worker = 11,13,14,15
```

| Offered | Goodput | Ratio | P99 |
|---:|---:|---:|---:|
| 600K | 600K | 1.000 | 1.17 ms |
| 2M | 2M | 1.000 | 1.28 ms |

最终 HT-free 配置：

```text
client main = E12
server worker = 11,13,14,15
```

| Offered | Goodput | Ratio | 客户端 CPU | P99 |
|---:|---:|---:|---:|---:|
| 2M | 2M | 1.000 | 5.0 | 1.60 ms |

最终配置在 2M 仍然 `qps_ratio=1`、`client_limited=0`、错误/超时为 0。
单次未锁频的 P99 受系统噪声影响，不能据此判断 1.28 和 1.60 的优劣；
正式重跑需要锁频。

## 5. 4E 多进程候选方案

用户提出另一个方向：**客户端使用 4 个 E 核，每个 E 核启动一个客户端进程**。
这是本机唯一能同时满足“Async 服务端 4E + 客户端纯 E”的方案。

### 5.1 CPU 分配

```text
client p0 : E16, worker=1, main=E16
client p1 : E17, worker=1, main=E17
client p2 : E18, worker=1, main=E18
client p3 : E19, worker=1, main=E19

server sync  : P0,P2,P4,P6,P8
server async : P0,P2,P4,P6,P8 + workers E12,E13,E14,E15

空闲：P10,P11（聚合统计阶段使用 P10）
```

- 客户端 4 个进程对应 4 个独立 E 核，无 SMT；
- Async 服务端 Worker 使用另外 4 个 E 核，无客户端/服务端重叠；
- P10/P11 不参与数据路径；
- 每轮结束后服务端先停止，再把 Python 聚合进程绑到 P10；
- 没有跨进程超线程对。

### 5.2 与 5E 单进程的取舍

| 维度 | 4E 多进程 | 5E 单进程 |
|---|---|---|
| 客户端 E 核 | 4 | 5 |
| 客户端进程 | 4 | 1 |
| Async 服务端 Worker | E12-15 | P11 + E13-15 |
| 跨进程 HT | 无 | 无（main 在 E12） |
| 客户端绝对容量 | 第一轮/第二轮都到 3M | 第一轮/第二轮都到 3M |
| 3M 背压 | 有（队列打满） | 0 |
| 统计/聚合 | 4 进程，P99 近似合并 | 单进程直方图精确 |
| 运维复杂度 | 较高 | 较低 |

4E 多进程优先解决“Async 不需要 HT”，并且给 Async 服务端保留完整 4E。
它并不比 5E 容量低：两轮测试中 4E 在 3M 仍然是 `qps_ratio=1`。
但 3M 时 4E 的队列已经打满，P99 和背压都不如 5E。

> 第二轮 16 点锁频复测后，5E 的 P99 更低且 3M 背压为 0，正式推荐已改为
> 5E 单进程；详见 5.6。4E 仍可作为少占一个 E 核的备选。

### 5.3 实验脚本

独立目录，不修改 `run_phase1.py`：

```text
rebenchmark/experiments/client_4e_multi/
├── run_single_round.py
└── README.md
```

脚本支持：

```text
4e_multi : 4 进程 × 1 worker（E16-19）
5e_single: 1 进程 × 5 worker（E12,16-19）
```

每个 case 只跑一次，预热 10 s、采样 30 s；不锁频，必须在外部锁频环境运行。
脚本现在会在输出根目录写 `env.json`，记录 start/end 的 governor、
`no_turbo`、boost 和每个 CPU 的频率/拓扑；后续结果必须同时保留它。

### 5.4 未锁频冒烟结果

4E 多进程，单次，11B raw-open，200 conns：

| Model | Offered | Goodput | Ratio | 客户端 CPU | P99 | Server CPU |
|---|---:|---:|---:|---:|---:|---:|
| sync | 600K | 600K | 1.000 | 4.000 | 1.11 ms | 238% |
| sync | 1M | 1M | 1.000 | 4.000 | 1.15 ms | 274% |
| sync | 2M | 2M | 1.000 | 4.000 | 1.50 ms | 224% |
| sync | 3M | 3M | 1.000 | 4.000 | 1.63 ms | 197% |
| async | 1M | 1M | 1.000 | 4.000 | 1.50 ms | 369% |
| async | 2M | 2M | 1.000 | 4.000 | 1.64 ms | 321% |
| async | 3M | 3M | 1.000 | 4.000 | 1.96 ms | 269% |

全部：

```text
max_worker_cpu = 1.000
client_limited = false
errors = 0
timeouts = 0
```

每个客户端进程的 CPU 都是 1.000，4 个进程合计 4.0 核。
这说明 4E 多进程并不是“600K 上限”；它在本轮未锁频测试中能到 3M。
Async 的 3M P99 已经接近 2 ms，但仍低于 5 ms SLO，锁频后需要复核。

> 这是未锁频、单次、系统还有 VS Code/Chrome 负载的数据，只用于方案对比；
> 不能直接写进正式报告。

### 5.5 与 5E 单进程的同轮对比

同一脚本、同一时间、未锁频，11B raw-open，单次：

| Config | Model | Offered | Goodput | Ratio | Client CPU | P99 |
|---|---|---:|---:|---:|---:|---:|
| 4e_multi | sync | 2M | 2M | 1.000 | 4.0 | 1.50 ms |
| 5e_single | sync | 2M | 2M | 1.000 | 5.0 | 1.09 ms |
| 4e_multi | sync | 3M | 3M | 1.000 | 4.0 | 1.63 ms |
| 5e_single | sync | 3M | 3M | 1.000 | 5.0 | 1.33 ms |
| 4e_multi | async | 2M | 2M | 1.000 | 4.0 | 1.64 ms |
| 5e_single | async | 2M | 2M | 1.000 | 5.0 | 1.26 ms |
| 4e_multi | async | 3M | 3M | 1.000 | 4.0 | 1.96 ms |
| 5e_single | async | 3M | 3M | 1.000 | 5.0 | 1.57 ms |

观察：

- 两者都能到 3M，`qps_ratio=1`，错误/超时为 0；
- 4E 多进程只用 4.0 核，节省一个 E 核给 Async 服务端；
- 5E 单进程 P99 更低，且单进程直方图可以直接合并；
- 4E 多进程的 P99 是 4 个进程 completed 加权近似值，精确性低于 5E；
- 4E 多进程在 3M 时客户端 4 个 Worker 全部到 1.0，余量很小。

尚未覆盖的正式矩阵问题：

- 本实验脚本只测 `raw-open`；
- A1 有 `conns=1`，不能平均分给 4 个进程；如果 4E 多进程进入正式 A1，
  必须按 `min(4, conns)` 启动进程，`conns=1` 时只有一个进程；
- 因此 4E 多进程进入 `run_phase1.py` 前，需要先扩展正式 runner 或明确
  A1 c1 的单进程例外。

### 5.6 锁频复测（20261212_123409，用户确认）

数据目录：
`rebenchmark/experiments/client_4e_multi/data/20261212_123409/`。
用户确认这轮在锁频环境运行；16 个 case 全部完成，`failed=0`，11B raw-open，
200 conns，单次：

| Config | Model | 600K P99 | 1M P99 | 2M P99 | 3M P99 | 3M 客户端 CPU | 3M max worker | 3M 背压计数 |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 4e_multi | sync | 1.018 ms | 1.044 ms | 1.084 ms | 1.204 ms | 4.0 | 1.000 | 16,284 |
| 5e_single | sync | 0.356 ms | 0.848 ms | 0.952 ms | 0.968 ms | 5.0 | 1.000 | 0 |
| 4e_multi | async | 1.104 ms | 1.168 ms | 1.224 ms | 1.476 ms | 4.0 | 1.000 | 100,100 |
| 5e_single | async | 0.360 ms | 0.992 ms | 1.088 ms | 1.152 ms | 5.0 | 1.000 | 0 |

16 个点的 `qps_ratio` 都在 `0.99994–0.99998`，错误/超时全部为 0。
4E 的 3M 背压比例约为 Sync `0.018%`、Async `0.111%`，没有触发
`client_limited` 的 1% 阈值，但发送队列已经打满（`send_queue_max=64`）；
5E 在 3M 的背压为 0，Async 的 `send_queue_max=30`。

这轮的比较结论：

- **5E 单进程在 P99 上全面更低**，600K 时还没有用满 5 个 Worker；
- **4E 多进程只使用 4.0 核**，Server CPU 也更低，但 3M 时 4 个 Worker
  全部到 1.0，已经接近客户端容量边缘；
- 4E 多进程的 P99 仍是 4 个进程加权近似值，5E 是单进程直方图；
- **正式矩阵优先选 5E 单进程**；4E 多进程保留为“少占一个 E 核”的
  备选，只有在明确需要该资源划分、并接受 A1 c1 适配后才能升级为主方案。

> 这轮目录生成于脚本升级前，没有保存当轮 `env.json`，也没有聚合
> `backpressure_ratio`；锁频状态以用户确认为准。当前机器
> `scaling_governor=powersave`、`no_turbo=0` 是测试结束后的恢复状态，
> 不能当成本轮测量时的快照。实验脚本已补 `env.json`，正式矩阵和
> 下一轮复测必须记录 start/end 的 governor、no_turbo 和每个 CPU 的
> `scaling_cur_freq`。

## 6. 正式重跑范围

第一次正式矩阵的 288 个点不能直接复用：

1. 旧客户端存在 64 KiB 清零和 P/E 等分片问题；
2. 11B 约 650K 是旧客户端上限，不是服务端上限；
3. 5E 方案修改了客户端绑核；
4. Async 服务端 Worker 从 `12,13,14,15` 改为 `11,13,14,15`；
5. 旧的 11B 速率范围最高只有 600K，已经低于新客户端能力。

因此正式矩阵必须重跑。旧数据只保留为历史对照。

如果最终选择 4E 多进程，Async Worker 回到 `12,13,14,15`，正式矩阵同样要全量重跑。

## 7. 正式矩阵轮数

按用户最新决定：**不再单独跑单轮筛查，直接运行完整正式矩阵**。

正式矩阵仍然每个 case 只测一次：

```text
--reps     1
--a2-reps  1
--a3-reps  1
```

这不是“单轮筛选替代正式矩阵”，而是完整 158 点的**单次正式矩阵**：

- 不做多次中位数；
- 保留原始 `results.csv` 和单次结果；
- 关键点如果需要统计显著性，再显式传 `--reps 3 --a3-reps 3` 补跑；
- 报告必须标注“单次”，不能把单次结果包装成统计结论。

当前 5E 矩阵点数：

```text
A1  20
A2  42
A3  18
B1  18
B2  60
合计 158
```

预计时间约 2–3 小时（每点预热 10 s + 采样 30 s，加启动/排空）。

## 8. 速率范围

5E 客户端已经高于旧 11B 范围，因此 A2/A3/B2 的 11B 速率扩展到：

```text
A2 11B: 300K, 600K, 1M, 1.5M, 2M, 3M
A3 11B: 1M, 2M, 3M
B2 11B: 300K, 1M, 2M
```

16K/64K 也补了少量上限点：

```text
A2 16K: 50K ... 400K
A2 64K: 10K ... 100K
A3 64K: 30K, 50K, 70K
B2 64K: 40K, 60K, 100K
```

如果锁频校准发现 3M 仍不是平台，再决定是否继续加 4M/5M；
不要在没有锁频数据前无限扩速率。

第二轮 4E 多进程已经能跑到 3M，但 3M 时发送队列打满并出现约
`0.018%`（Sync）/`0.111%`（Async）背压。不要把 4E 的 3M 结果直接
解释成服务端容量，必须同时检查 `send_queue_max` 和 `backpressure_ratio`。

## 9. Runner 变更

已修改：

```text
rebenchmark/scripts/bench_common.py
rebenchmark/scripts/run_phase1.py
rebenchmark/scripts/diagnose_client.py
rebenchmark/scripts/run_smoke.py
rebenchmark/scripts/run_smoke_suite.py
rebenchmark/scripts/verify.py
rebenchmark/scripts/run_correctness.py
rebenchmark/scripts/run_calibration.py
```

关键常量：

```python
SERVER_MAIN_CPU = "0"
SERVER_SUB_CPUS = "2,4,6,8"
SERVER_WORKER_CPUS = "11,13,14,15"
SERVER_CPUS = "0,2,4,6,8,11,13,14,15"
CLIENT_CPUS = "12,16,17,18,19"
CLIENT_MAIN_CPU = 12
```

`run_phase1.py` 还修正了一个正式判定 bug：

- 旧版用 `client_cpu_util >= 0.90` 判定 `client_limited`；
- open-loop 客户端忙轮询，5E 在 600K/2M/3M 都会显示 CPU 100%；
- 现在优先使用客户端输出的 `client_limited`；
- 只有旧 `client_result.json` 没有该字段时才回退旧逻辑；
- 新增 `max_worker_cpu`、`cpu_saturated` 两列。

4E 多进程实验不使用 `run_phase1.py`，使用独立脚本：

```bash
sudo python3 rebenchmark/experiments/client_4e_multi/run_single_round.py \
  --configs 4e_multi,5e_single --models sync,async \
  --rates 600000,1000000,2000000,3000000
```

## 10. 锁频后的快速校准

每个点只跑一次，不重复：

```text
11B Sync  : 600K, 1M, 2M, 3M
11B Async : 600K, 1M, 2M, 3M
16K Sync  : 250K, 300K, 400K
64K Sync  : 70K, 100K
```

预计 5–10 分钟，不含 sudo 锁频准备。

检查：

- `qps_ratio`；
- `client_limited`；
- `cpu_saturated`；
- `max_worker_cpu`；
- `worker_cpu_cores`；
- P99；
- 服务端 CPU/RSS；
- Async Worker 是否在 P11/E13-15；
- 是否出现 HT 竞争（用 `thread_siblings_list` 和每线程 CPU 检查）。

4E 多进程额外检查：

- 每个进程是否在固定的 E16/E17/E18/E19；
- 每个进程是否只有一个 Worker；
- 进程总 CPU 是否约 4.0；
- 聚合进程是否在服务端停止后才切到 P10；
- 4E 在哪个速率先出现 `client_limited`。

## 11. 当前结论

1. **5E 单进程** 和 **4E 多进程** 都是 HT-free 候选；
2. 5E 的 HT 问题通过“client main 放 E12、Async Worker 放 P11”解决；
3. 4E 多进程通过“4 client 进程 × 1 worker + Async 4E”解决，给服务端保留完整 4E；
4. 第一轮未锁频诊断中两者都能到 3M；第二轮 16 个锁频点全部成功
   （锁频状态由用户确认）；
5. 第二轮锁频 3M 的 P99：4E 多进程 1.20 ms（Sync）/1.48 ms（Async），
   5E 单进程 0.97 ms/1.15 ms；
6. 4E 在 3M 已有 `0.018%`（Sync）/`0.111%`（Async）背压，发送队列打满；
   5E 在 3M 背压为 0，且 600K 时未用满 5 个 Worker；
7. 1P+4E 加权没有更高上限，P99 更差，不再采用；
8. 旧 11B 650K 是旧客户端上限，不是服务端容量；
9. 正式矩阵必须全量重跑，旧 247/288 只能作历史对照；
10. 正式矩阵每个 case 只测一次；关键点如需统计显著性再补重复；
11. 多进程客户端仅用于 4E 候选实验，不直接进入 `run_phase1.py`；
12. **正式矩阵推荐 5E 单进程**：P99 更低、无背压、单进程直方图精确，
    且 A1 `conns=1` 不需要额外适配；4E 多进程保留为资源更省但更接近
    客户端上限的备选方案。

## 12. 下一阶段执行

正式方案确定为 5E 单进程，不再跑单轮筛查。完整正式矩阵由用户手动执行：

```bash
sudo python3 rebenchmark/scripts/run_phase1.py \
  --reps 1 --a2-reps 1 --a3-reps 1
```

正式矩阵通过后，再执行火焰图采集：

```bash
sudo python3 rebenchmark/scripts/collect_flamegraph.py --list-cases
sudo python3 rebenchmark/scripts/collect_flamegraph.py --dry-run
```

火焰图方案见 `docs/10_flamegraph_collection.md`。

## 13. 文件索引

```text
rebenchmark/docs/09_5e_ht_final_plan.md
rebenchmark/docs/10_flamegraph_collection.md
rebenchmark/scripts/collect_flamegraph.py
rebenchmark/experiments/client_4e_multi/run_single_round.py
rebenchmark/experiments/client_4e_multi/README.md
rebenchmark/experiments/client_4e_multi/data/20261212_123409/
rebenchmark/experiments/client_4e_multi/data/
```