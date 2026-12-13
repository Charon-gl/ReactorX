# 2026-12-13 性能测试结论与瓶颈

> 数据源：`rebenchmark/data/20261213_000750/`（158 + 60 case）、
> `rebenchmark/data/20261213_120656/server_boundary/`（27 case）、
> `rebenchmark/analysis/flamegraph/20261213_perf_fp/`（8/8 火焰图）。
>
> 范围：本机单机 loopback、当前 `1 main + 4 sub`、5E 单进程客户端、
> sync/async、raw/frame 的已测点。所有结论不外推到其他机器或拓扑。
>
> 本文只回答测试问题和热点，不提出具体改造方案。

## 0. 先看结论：Q1–Q6

| # | 测试问题 | 直接答案 |
|---|---|---|
| Q1 | Raw TCP 最大稳定能力 | 11 B 到 3M 完成但客户端 5/5；16 KiB 最高 valid 250K；64 KiB sync 70K、async 60K |
| Q2 | SLO 内有效吞吐 | 所有 valid A3 点实际 P99 < 5 ms；已测档位内没有找到 5 ms 边界 |
| Q3 | 固定帧增加多少成本 | 16/64 KiB 同步对照点 qps 低 6%–16%，P99 更高 |
| Q4 | Sync vs Async 成本/收益 | 相同 offered 下 goodput 相同；async 服务端 CPU 高 83–145 个百分点，纯 Echo 无吞吐收益 |
| Q5 | payload 影响 | qps 随 payload 下降，单向带宽约 33 MB/s、4.1 GB/s、4.6 GB/s |
| Q6 | pipeline depth 影响 | depth 不是免费放大器；高 payload/rate/depth 组合会失效 |

## 1. 数据有效性

![Case validity](figures/20261213_summary/01_validity.png)

| 实验 | 总数 | valid | invalid | 说明 |
|---|---:|---:|---:|---|
| 吞吐/延迟 | 158 | **124** | **34** | 34 个全部 `client_limited` |
| 连接数 | 60 | **60** | 0 | 50–2000 连接全部有效 |

- 所有 case：`returncode=0`、`errors=0`、`timeouts=0`。
- 34 个无效点中，30/34 的客户端 CPU ≥0.99；其余 4 个是接近客户端上限或窗口/背压边界。
- 因此无效点表示“5E 客户端不能再提供该负载”，不是服务端报错。
- 过载点的 `planned P99 ≈ 1 s` 主要是客户端调度落后，不能当作服务端 P99。

> `summary.json` 里的 97/61 是旧 `analyze.py` 规则的结果；本文统一使用
> `results.csv` 的 runner `valid` 列：**124/34**。

## 2. Q1：Raw TCP 的最大稳定处理能力

**答案：**

- 11 B raw-open：**3M qps 完成，但客户端 5/5 核，服务端 223%–369%**；
  3M 是“客户端满核时仍完成”，不是服务端容量。
- 16 KiB raw-open：**最高 valid 250K qps**；300K 失效。
- 64 KiB raw-open：**sync 最高 valid 70K；async 最高 valid 60K**；
  64 KiB 70K async 和 100K 两者都失效。

![Raw open-loop throughput](figures/20261213_summary/02_raw_goodput_vs_offered.png)

**最高 valid 点数据：**

| Payload | Model | Offered | Goodput | Actual P99 | Server CPU | Client CPU |
|---|---|---:|---:|---:|---:|---:|
| 11 B | sync | 3M | 2,999,883 | 736 µs | 223.4% | 1.000 |
| 11 B | async | 3M | 2,999,845 | 784 µs | 368.6% | 1.000 |
| 16 KiB | sync | 250K | 249,994 | 816 µs | 294.5% | 0.677 |
| 16 KiB | async | 250K | 249,976 | 2.400 ms | 419.9% | 0.792 |
| 64 KiB | sync | 70K | 69,997.8 | 484 µs | 298.8% | 0.531 |
| 64 KiB | async | 60K | 59,998 | 492 µs | 345.2% | 0.455 |

**失效边界：**

| Payload | Offered | Sync qps / ratio / server / client | Async qps / ratio / server / client |
|---:|---|---|---|
| 16 KiB | 300K | 211,502 / 0.705 / 400.1% / 0.999 | 205,673 / 0.686 / 507.5% / 1.000 |
| 64 KiB | 70K | 69,998 / 1.000 / 298.8% / 0.531（valid） | 50,117 / 0.716 / 507.3% / 0.999 |
| 64 KiB | 100K | 55,308 / 0.553 / 400.3% / 1.000 | 50,972 / 0.510 / 505.3% / 1.000 |

![Server and client CPU](figures/20261213_summary/03_raw_cpu_vs_offered.png)

## 3. Q2：延迟约束下的有效吞吐

**答案：在 A3 所有 valid 点中，三种 payload 的实际 P99 都低于 5 ms；
已测档位内没有找到 5 ms SLO 边界。** 不能把无效的 async 点写成 SLO 结论。

| Payload | Sync 最高 valid A3 点 | Async 最高 valid A3 点 | 5 ms |
|---|---|---|---|
| 11 B | 3M，actual P99 656 µs | 3M，actual P99 768 µs | 满足 |
| 16 KiB | 250K，actual P99 2.368 ms | 200K，actual P99 2.464 ms | 满足 |
| 64 KiB | 70K，actual P99 416 µs | 50K，actual P99 1.056 ms | 满足 |

例外：

- 16 KiB 250K async：`qps_ratio=0.799`，无效；
- 64 KiB 70K async：`qps_ratio=0.958`，无效；
- 这两个点不是“P99 超过 5 ms”的有效 SLO 点，不能混入 Q2 的结论。

## 4. Q3：固定帧处理增加多少成本

**答案：在 16/64 KiB 同步对照点，frame single-flight 的 qps 比 raw
低约 6%–16%，P99 更高。11 B 因为客户端先满核，不能从本轮判断协议成本。**

| Payload | conns | Raw sync qps / P99 | Frame sync qps / P99 | qps 变化 |
|---|---:|---:|---:|---:|
| 16 KiB | 100 | 373,149 / 304 µs | 350,016 / 316 µs | −6.2% |
| 16 KiB | 500 | 273,617 / 1.904 ms | 231,142 / 2.272 ms | −15.5% |
| 64 KiB | 100 | 101,314 / 1.072 ms | 85,309 / 1.264 ms | −15.8% |
| 64 KiB | 500 | 69,278 / 7.360 ms | 59,387 / 8.448 ms | −14.3% |

这个差值包含拆帧、连接级缓冲、逐帧发送和发送粒度，是端到端成本，
不是某个解析函数的纯 CPU 时间。

注意：16 KiB c100 的 raw/frame 两个点都带 `client_limited`（客户端
0.979/0.933），只能作路径对照；16 KiB c500 和两个 64 KiB 点是 valid 对照。

## 5. Q4：Sync / Async 的成本与收益

**答案：相同 offered 下，sync/async 的 goodput 相同；async 没有吞吐收益，
且服务端 CPU 高约 83–145 个百分点。这个结论只适用于纯 Echo。**

| 点 | Sync goodput / server CPU | Async goodput / server CPU |
|---|---:|---:|
| 11 B 3M | 2,999,883 / 223.4% | 2,999,845 / 368.6% |
| 16 KiB 250K | 249,994 / 294.5% | 249,976 / 419.9% |
| 64 KiB 60K | 59,998 / 262.0% | 59,998 / 345.2% |

async 的额外成本来自任务投递、Worker 调度和结果回传；慢业务/阻塞业务
不在本轮测试范围内，不能据此外推 async 的价值。

## 6. Q5：Payload 大小的影响

**答案：qps 随 payload 增大而下降；按单向字节量看，16/64 KiB 已到
约 4.1/4.6 GB/s，而 11 B 只有约 33 MB/s。不能只拿 qps 比较不同 payload。**

| 场景 | qps | payload | 单向数据量 | 限制 |
|---|---:|---:|---:|---|
| 11 B raw-open 3M | 3,000,000 | 11 B | ≈33 MB/s | 客户端 5/5 |
| 16 KiB raw-open 250K | 250,000 | 16 KiB | ≈4.1 GB/s | 服务端接近 4-sub 边界 |
| 64 KiB raw-open 70K | 70,000 | 64 KiB | ≈4.6 GB/s | sync valid，async 客户端受限 |

Echo 还有反向回写，实际内存/网络搬运量约翻倍。

## 7. Q6：Pipeline Depth 的影响

**答案：depth 不能提升最大 goodput；高 payload、高 rate、高 depth 的
组合会失效。**

| 组合 | 结果 |
|---|---|
| 11 B 300K，depth 1/4/16/64 | 全部 valid |
| 11 B 1M，depth 1 | sync/async 均 invalid |
| 11 B 1M，depth 4/16/64 | 全部 valid |
| 11 B 2M，depth 1 | sync/async 均 invalid |
| 11 B 2M，depth 4 | sync valid，async invalid |
| 16 KiB 250K，depth 1/4/16 | 全部 valid |
| 64 KiB 40K，depth 1/4/16 | 全部 valid |
| 64 KiB 60K，depth 1/4 | 全部 valid |
| 64 KiB 60K，depth 16 | sync invalid，async valid |
| 64 KiB 100K，depth 1/4/16 | 全部 invalid |

因此不能把 depth 当作吞吐的免费放大器；本轮只描述这些已测组合。

## 8. 连接数实验

![Connection scaling at 200K](figures/20261213_summary/04_connscale_200k.png)

**答案：固定 200K offered 时，连接数从 50 增到 2000，吞吐保持约 200K；
但 500/1000 连接的尾延迟在重复间有离散，不能说连接数不影响延迟。**

固定 200K、2000 连接的中位数：

```text
goodput_qps              ≈ 199,964
qps_ratio                = 1.000
actual P99               ≈ 119 µs
client_cpu_util          ≈ 0.779
server_cpu_pct           ≈ 293.4%
server_fds               = 2016
server_tcp_tx_queue_max  ≈ 31,952 KiB
```

200K 下的 actual P99 三次重复：

```text
c500:  116 µs / 3,936 µs / 2,496 µs
c1000: 107 µs / 6,464 µs / 132 µs
c2000: 119 µs / 119 µs / 126 µs
```

## 9. 瓶颈一：4 个 SubReactor 饱和

![Server boundary proof](figures/20261213_summary/05_server_boundary.png)

**答案：16/64 KiB 高负载下，当前 `1 main + 4 sub` 的数据面瓶颈是
4 个 SubReactor；400% 是当前配置的边界，不是框架绝对上限。**

补充实验 `20261213_120656/server_boundary/`：27 case，25 valid；
18 个 proof case 全部满足：

```text
4/4 SubReactors >= 90% : 18/18
main CPU = 0%          : 18/18
strict proof pass      : 15/18
client CPU range       : 0.548–0.864
server total CPU       : 约 400.3%–400.5%
```

3 个 strict 未通过点是 raw pingpong 16K c500，客户端 CPU 0.858–0.864
略高于 0.85；其 4 个 SubReactor 仍全部约 100%、main=0%。因此同时报告
`15/18 strict` 和 `18/18 4-sub saturated`。

关键退化：64 KiB raw sync c100 → c500：

```text
c100: 101,314 qps, P99 1.072 ms, client 0.783
c500:  69,278 qps, P99 7.360 ms, client 0.631
```

吞吐下降约 32%，P99 从 1.072 ms 升到 7.360 ms（约 6.9 倍），
而客户端 CPU 仍有明显余量；退化发生在服务端饱和之后。

## 10. 瓶颈二：火焰图热点

![Server hotspots](figures/20261213_summary/06_flamegraph_hotspots.png)

**答案：11 B 是 syscall/epoll 路径，不是拷贝路径；16/64 KiB 才出现
明显的用户态 `memmove`，其中 64 KiB 的 `__memmove` 为 25.53% self。**

| 符号 | 11 B sync | 16 KiB sync | 64 KiB sync |
|---|---:|---:|---:|
| `on_read` inclusive | 28.72% | 72.97% | 79.01% |
| `on_send` inclusive | 56.21% | 21.81% | 18.60% |
| `__libc_read` | 14.99% | 41.25% | 42.74% |
| `__libc_send` | 50.56% | 20.00% | 18.07% |
| `epoll_ctl` | 10.93% | 5.23% | 1.60% |
| `entry_SYSCALL_64` | 85.92% | 67.26% | 62.10% |
| `__memmove` self | 0.16% | 11.99% | 25.53% |
| `_copy_to_iter` self | 2.28% | 7.98% | 7.95% |
| `_copy_from_iter` self | 0.46% | 2.28% | 3.25% |

`on_read`/`on_send` 是 inclusive，会重叠；64 KiB sync 的 `on_read=79.01%`
包含接收、业务回调和同步发送分支，不能把子路径再加一次。

### 10.1 64 KiB sync 的 `__memmove`

![memmove attribution](figures/20261213_summary/07_memmove_attribution.png)

| 归因 | 占比（服务端 period） | 说明 |
|---|---:|---|
| `send_operation` | 8.21% | `to_send` 内联；发送分支 |
| `publish_stream` / ByteStream 生命周期附近 | 7.92% | 深层内联有噪声 |
| `on_read` | 9.40% | 其中 `resize -> append` 为 4.12% |
| 其中 `on_read -> ~ByteStream` | 5.28% | 析构不调用 memmove，视为回栈/内联噪声 |

16 KiB sync 的 `__memmove` 为 11.99% self：`publish_stream` 4.69%、
`on_read` 4.48%（其中 resize/append 2.25%）、`send_operation` 2.81%。

## 11. 对“只减少已发送拷贝”的判断

**答案：只减少 send 侧用户态拷贝，在 64 KiB/16 KiB 当前场景里不是主导项；
它不能解释 4-sub 饱和，也不能据此承诺吞吐提升。**

| 项目 | 64 KiB sync | 16 KiB sync | 11 B sync |
|---|---:|---:|---:|
| send 侧 `send_operation` | 8.21% | 2.81% | — |
| read 侧 `on_read` 相关 `__memmove` | 9.40% | 4.48% | — |
| 其中 resize/append | 4.12% | 2.25% | — |
| `__memmove` 总计 | 25.53% | 11.99% | 0.16% |

更精确地说：

- 64 KiB/16 KiB 的 read 侧 `on_read` 相关拷贝确实大于 send 侧
  `send_operation`；
- 但 `on_read=79.01%/72.97%` 是 inclusive，包含业务和同步发送，不能
  全部算成拷贝；
- 16 KiB 的 `publish_stream` 4.69% 还略高于 `on_read` 4.48%；
- 11 B 的 `__memmove` 只有 0.16%，拷贝解释完全不适用；
- 火焰图百分比是采样权重，不是“删掉这部分就能提升多少吞吐”的换算。

## 12. 结论边界

- “400% 边界”只属于当前 `1 main + 4 sub`、当前 CPU 绑定、5E 客户端
  和本机 loopback；
- 11 B 3M 是客户端满核下的完成量，不是服务端容量；
- 16 KiB 250K、64 KiB sync 70K 是当前有效点；300K/100K 已失效；
- 本文不提出具体改造方案，也不把某个场景的测量方式改造成“普遍适用”
  的方案后当作结论。

## 13. 数据与复现

```text
rebenchmark/data/20261213_000750/throughput_latency/results.csv
rebenchmark/data/20261213_000750/connscale/results.csv
rebenchmark/data/20261213_120656/server_boundary/cpu_results.csv
rebenchmark/analysis/flamegraph/20261213_perf_fp/summary.json
rebenchmark/docs/13_formal_matrix_analysis_20261213.md
rebenchmark/docs/14_server_bottleneck_proof.md
rebenchmark/docs/16_flamegraph_baseline.md
```

图表：

```bash
python3 rebenchmark/scripts/plot_summary_20261213.py
```

输出目录：`rebenchmark/docs/figures/20261213_summary/`。
火焰图两张图的数值取自 `docs/16` 的 folded/perf 统计。
