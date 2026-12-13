# 2026-12-13 完整矩阵分析：吞吐/延迟与连接数

> 数据源：`rebenchmark/data/20261213_000750/`
> 范围：158 个吞吐/延迟 case + 60 个连接数 case
> 定性：这是当前 `1 main + 4 sub`、5E 单进程客户端配置下的结果，不是 ReactorX 框架的绝对上限。

## 0. 结论摘要

- 吞吐/延迟：158 个 case，**124 valid / 34 invalid**。
- 连接数：60 个 case，**60/60 valid**。
- 所有 case：`returncode=0`、`errors=0`、`timeouts=0`。
- 34 个无效点**全部**是 `client_limited`，不是服务端报错或崩溃；其中 30/34 的客户端 CPU ≥ 0.99。
- 11 B raw-open 可到 **3M qps**，P99 约 **0.94–1.14 ms**；此时服务端 CPU 约 223–369%，客户端 5/5。
- 16 KiB raw-open 的有效上沿约 **250K qps**；300K 开始出现 qps_ratio < 0.7。
- 64 KiB raw-open 的有效上沿约 **60–70K qps**；100K 失效。
- 16 KiB / 64 KiB 高负载点服务端 CPU 稳定在约 **400%**，与 4 个 SubReactor 的容量边界一致。
- 补充实验 `20261213_120656` 已证明：18 个 proof case 全部满足 4/4 SubReactor ≥ 90% 且 main = 0%；strict proof pass（client < 0.85）为 15/18。
- 64 KiB 下，连接数从 100 增加到 500 时，吞吐下降约 30%，P99 从约 1 ms 升到 7–10 ms，而客户端 CPU 仍有明显余量；补充实验确认该退化发生在 4-sub 饱和之后。

> **汇总口径提醒**  
> `summary.json` / `summary.md` 当前仍显示 `97 valid / 61 invalid`。这是 `analyze.py` 旧的 `client_cpu_util >= 0.90` 判定覆盖后的结果。  
> 本轮正式判定以 `results.csv` 的 `valid` / `notes` 为准：**124 / 34**。两者相差的 27 个点，是“CPU 100% 但已经完成目标”的 case。

## 1. 执行完整性

`campaign.json` 记录的 campaign：

```text
started_at  = 2026-12-13T00:07:50
finished_at = 2026-12-13T02:38:57
returncode  = 0
```

| 阶段 | 时间 | case 数 | 结果 |
|---|---|---:|---|
| throughput_latency | 00:07:50–01:57:18 | 158 | 124 valid / 34 invalid |
| connscale | 01:57:18–02:38:57 | 60 | 60 valid |

`env.json` 中 `governor=performance`、`no_turbo=0`、`scaling_max_freq=4700000`。  
`scaling_cur_freq=800278` 是环境快照时刻的值，不是测量期间的平均频率；本轮不做频率结论。

## 2. 有效性口径

### 2.1 按 phase

| Phase | 总数 | valid | invalid | 说明 |
|---|---:|---:|---:|---|
| A1 | 20 | 13 | 7 | 11 B 闭环客户端上限 |
| A2 | 42 | 35 | 7 | 16K/64K 高 rate 边界 |
| A3 | 18 | 16 | 2 | 16K/64K async 边界 |
| B1 | 18 | 12 | 6 | 11 B / 16K 闭环客户端上限 |
| B2 | 60 | 48 | 12 | 高 rate 与 64K pipeline |
| **合计** | **158** | **124** | **34** | |

### 2.2 无效点特征

```text
invalid total          = 34
notes contains limited = 34
client_cpu_util >= .99 = 30 / 34
errors                 = 0
timeouts               = 0
```

4 个 CPU 未到 0.99 的无效点：

| case | client_cpu_util | 原因 |
|---|---:|---|
| A1 sync raw 16K c100 | 0.979 | 客户端接近上限 |
| B1 sync frame 11B c10 | 0.989 | 客户端接近上限 |
| B1 sync frame 16K c100 | 0.933 | 客户端接近上限 |
| A3 async raw 64K 70K | 0.617 | 客户端窗口/背压受限，qps_ratio 0.958 |

结论：**无效点不能直接当作服务端失败点**。它们表示“当前 5E 客户端无法继续提供该负载”，只能作为边界标记。

## 3. 吞吐与延迟

### 3.1 A1：Raw Ping-Pong

| payload | conns | sync qps | sync P99 | async qps | async P99 | 判定 |
|---|---:|---:|---:|---:|---:|---|
| 11 B | 100 | 758,761 | 250 µs | 758,088 | 234 µs | 均 client-limited |
| 11 B | 500 | 773,674 | 672 µs | 771,653 | 1,264 µs | 均 client-limited |
| 11 B | 800 | 770,871 | 1,056 µs | 772,537 | 2,032 µs | 均 client-limited |
| 16 KiB | 100 | 373,149 | 304 µs | 317,876 | 392 µs | sync client-limited |
| 16 KiB | 500 | 273,617 | 1,904 µs | 243,182 | 2,240 µs | 均 valid |
| 64 KiB | 100 | 101,314 | 1,072 µs | 87,568 | 1,472 µs | 均 valid |
| 64 KiB | 500 | 69,278 | 7,360 µs | 57,455 | 9,600 µs | 均 valid |

11 B 闭环在 100 连接即达到约 758K，500/800 没有明显提升，客户端 5 个 E 核已经 100%。  
64 KiB 从 100 到 500 连接：

```text
sync:  101.3K -> 69.3K qps, P99 1.072 -> 7.360 ms
async:  87.6K -> 57.5K qps, P99 1.472 -> 9.600 ms
```

这是本轮最明确的“连接数增加导致吞吐下降、P99 上升”的有效结果之一。

### 3.2 A2：Raw Open-Loop Saturation

| payload | offered | sync qps / P99 | async qps / P99 | 判定 |
|---|---:|---|---|---|
| 11 B | 3M | 2,999,883 / 1.024 ms | 2,999,845 / 1.136 ms | 均 valid |
| 16 KiB | 250K | 249,994 / 1.328 ms | 249,976 / 2.496 ms | 均 valid |
| 16 KiB | 300K | 211,502 / 1.016 s (planned) | 205,673 / 1.016 s (planned) | 均 invalid |
| 64 KiB | 60K | 59,998 / 0.640 ms | 59,998 / 0.640 ms | 均 valid |
| 64 KiB | 70K | 69,997 / 0.624 ms | 50,117 / 1.016 s (planned) | sync valid, async invalid |
| 64 KiB | 100K | 55,308 / 1.016 s (planned) | 50,972 / 1.016 s (planned) | 均 invalid |

16 KiB @300K 的细节：

```text
sync:  qps_ratio 0.705, client_cpu_util 0.999, server_cpu 400%
async: qps_ratio 0.686, client_cpu_util 1.000, server_cpu 508%
planned P99 ≈ 1.015 s, actual P99 ≈ 39–57 ms
client_lag_max_us ≈ 1 s
```

这里的 `planned P99 ≈ 1 s` 主要是客户端调度落后，不是服务端响应时间；不能把它写成服务端 P99。  
`actual P99` 仍然偏高（39–57 ms），说明过载时已经不适合作为延迟结论。

### 3.3 A3：SLO 点

| payload | rate | sync | async |
|---|---:|---|---|
| 11 B | 1M / 2M / 3M | 3/3 valid | 3/3 valid |
| 16 KiB | 150K / 200K / 250K | 3/3 valid | 150K/200K valid，250K invalid |
| 64 KiB | 30K / 50K / 70K | 3/3 valid | 30K/50K valid，70K invalid |

A3 的 3M 11 B 仍然有效，P99 944–1,120 µs。  
A3 16 KiB 250K async 失效（qps_ratio 0.799，server CPU 513%）；A3 64 KiB 70K async 失效（qps_ratio 0.958，server CPU 508%）。这说明 async 在接近边界时更容易受 Worker/SubReactor 组合影响，但本轮不做 async 扩展性实验。

### 3.4 B1 / B2：Frame 路径

B1 Frame single-flight 与 A1 的结构相同，64 KiB 500 连接：

```text
sync:  59,387 qps, P99 8.448 ms, server 400.576%, client 0.549
async: 52,713 qps, P99 10.752 ms, server 561.580%, client 0.566
```

B2 Frame Pipeline 的有效高值：

```text
11 B 300K 有效
16 KiB 250K 有效
64 KiB 40K 全部有效
64 KiB 60K 仅 depth 1/4 或 async depth 16 有效；sync depth 16 60K 失效
11 B 1M/2M 失效
64 KiB 100K 失效
```
Frame 路径的结论与 Raw 一致：11 B 主要受客户端 CPU/帧处理限制；16 KiB/64 KiB 在高连接数和高 rate 下进入服务端 4-sub 边界。

## 4. 连接数实验

60 个 case 全部 valid，20 个 `(rate, conns)` 组全部 valid。

2000 连接 @200K 的中位数：

```text
goodput_qps       ≈ 199,964
qps_ratio         = 1.000
lat_planned_p99   ≈ 140 µs
server_cpu_pct    ≈ 293%
server_fds        = 2016
server_conns_established = 2000
server_tcp_tx_queue_max_kb ≈ 31,952
client_cpu_util   ≈ 0.779
```

固定总 rate 时，2000 连接仍能保持 200K，说明“连接数本身”不是吞吐下降的主要原因。  
但 3 次重复的 P99 有明显离散：

```text
200K, c500:  rep1 136 µs, rep2 4,032 µs, rep3 2,528 µs
200K, c1000: rep1 128 µs, rep2 6,592 µs, rep3 154 µs
200K, c2000: rep1 138 µs, rep2 140 µs, rep3 148 µs
```

因此连接数结论应写成“固定 rate 下吞吐稳定”，不能只引用中位数 P99 说“连接数完全不影响延迟”。

## 5. 服务端 4-sub 饱和现象

### 5.1 架构与稳态职责

当前服务端是：

```text
1 MainReactor + 4 SubReactor
main  = P0
sub   = P2, P4, P6, P8
```

`MainReactor` 只在 accept 时调用：

```text
accept -> round_dispatch(fd) -> SubReactor
```

长连接建立后，main 不再参与该连接的数据路径。  
因此稳态下的数据面 CPU 基本由 4 个 SubReactor 构成。

### 5.2 400% 现象

| 场景 | 服务端 CPU | 客户端 CPU | 结果 |
|---|---:|---:|---|
| A1 sync raw 64K c100 | 400.0% | 0.783 | valid，101.3K qps，P99 1.072 ms |
| A1 sync raw 64K c500 | 400.2% | 0.631 | valid，69.3K qps，P99 7.360 ms |
| A1 sync raw 16K c500 | 400.3% | 0.853 | valid，273.6K qps，P99 1.904 ms |
| B1 sync frame 64K c100 | 400.4% | 0.634 | valid，85.3K qps，P99 1.264 ms |
| B1 sync frame 64K c500 | 400.6% | 0.549 | valid，59.4K qps，P99 8.448 ms |
| B1 sync frame 16K c500 | 400.5% | 0.751 | valid，231.1K qps，P99 2.272 ms |

这些点同时满足：

- 服务端进程 CPU 约 400%；
- 客户端 CPU < 0.86，`client_limited=false`；
- 没有 errors/timeouts；
- 64 KiB 下 c100 → c500 吞吐下降、P99 上升。

这与“4 个 SubReactor 已经饱和”一致。158 点本身只有进程级 CPU；补充实验 `20261213_120656` 已补上 4 个 sub 各自约 100%、main 为 0% 的直接证据。

### 5.3 不是所有高 QPS 都是 4-sub 上限

11 B raw-open 3M：

```text
sync:  server 223.4%, client 1.000
async: server 368.6%, client 1.000
```

11 B × 3M 的单向数据量只有约 33 MB/s，远低于 16 KiB/64 KiB 的字节吞吐；服务端没有到 400%。  
因此 3M 这个数字主要是客户端小包处理能力的结果，不能写成“服务端最大能力”。

### 5.4 按字节归一

| 场景 | qps | payload | 单向数据量 |
|---|---:|---:|---:|
| raw-open 11 B 3M | 3,000,000 | 11 B | ≈ 33 MB/s |
| raw-open 16 KiB 250K | 250,000 | 16 KiB | ≈ 4.1 GB/s |
| raw-open 64 KiB 70K | 70,000 | 64 KiB | ≈ 4.6 GB/s |
| raw-open 16 KiB 300K | 211,502 | 16 KiB | ≈ 3.5 GB/s（失效） |
| raw-open 64 KiB 100K | 55,308 | 64 KiB | ≈ 3.6 GB/s（失效） |

Echo 还会产生方向相反的回写，因此实际内存/网络搬运量约为表中的两倍。  
这也解释了为什么 QPS 随 payload 增大而快速下降：不能拿 11 B 的 3M 和 64 KiB 的数十 K 直接比较。

## 6. 不能从本轮数据下的结论

- 不能把 34 个 `client_limited` 点写成“服务端错误”或“服务端只支持这个 qps”。
- 不能把 `lat_planned_p99≈1 s` 写成服务端 P99；无效点主要是客户端调度落后。
- 158 点本身只有进程总 CPU；补充实验 `20261213_120656` 已证明证明点的 4 个 SubReactor 均约 100%，但这不是对全部 158 点的逐点证明。
- 不能声称 400% 是 ReactorX 框架绝对上限；它只是当前 `1 main + 4 sub` 配置的上限。
- 不能和历史上 16-sub + 上层业务的百万吞吐直接比较；机器、业务和配置都不同。
- 不能把单次 formal 的 P99 当作统计结论；本轮 formal 是单次，连接数实验的 3 reps 也显示了尾部离散。

## 7. 补充实验与结果

不做 5-sub 扩展，不做新的扩展性实验。  
只执行了服务端瓶颈补充实验：

```text
rebenchmark/data/20261213_120656/server_boundary/
9 个点 × 3 reps = 27 cases
```

结果：

```text
27 cases, 25 valid, 2 invalid
18 proof cases, 18 valid
strict proof pass (client < 0.85) = 15/18
all 18 proof cases: 4/4 SubReactors >= 90%, main = 0%
client CPU range: 0.548–0.864
```

证明点稳定出现：

```text
raw pingpong 64 KiB
  c100: 100.7–102.6K qps, P99 1.056–1.088 ms, client 0.778–0.781
  c500:  69.3–69.5K qps, P99 7.360–7.424 ms, client 0.630–0.636

frame single 64 KiB
  c100:  85.4–85.8K qps, P99 1.248 ms, client 0.642–0.649
  c500:  59.2–59.6K qps, P99 8.448–8.576 ms, client 0.548–0.553
```

这支持前面的推断：

> 当前 `1 main + 4 sub` 配置在 16 KiB/64 KiB 高负载下，瓶颈是 4 个
> SubReactor；64 KiB c100 → c500 的退化发生在服务端饱和之后，而不是
> 客户端 CPU 先饱和。

注意：3 个 raw 16 KiB c500 的客户端 CPU 为 0.858–0.864，略高于预设的
0.85，因此 strict proof pass 为 15/18；但这 3 个点的 4 个 sub 仍然全部
100%、main 为 0，物理结论不受影响。报告应同时给出 `15/18 strict` 和
`18/18 4-sub saturated`。

详细实验方案和逐项结果见：

```text
rebenchmark/docs/14_server_bottleneck_proof.md
```