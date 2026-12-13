# ReactorX 纯 TCP 性能分析报告

> 本文保留 2026-12-12 的旧 run `20261212_014412` 作为历史基线。  
> 2026-12-13 的完整 158 + 60 campaign 及 4-sub 瓶颈分析见
> `docs/13_formal_matrix_analysis_20261213.md`；补充实验见
> `docs/14_server_bottleneck_proof.md`。

## 0. 结论摘要

本报告基于正式 run：

```text
rebenchmark/data/20261212_014412/formal/
```

- 288 个 case，全部 `returncode=0`、`errors=0`、`timeouts=0`；
- 有效 case **247/288**，无效 **41/288**；
- 无效全部是客户端/负载边界，不是错误、超时或崩溃；
- 服务端最大 RSS 约 **192 MB**，没有异常内存增长；
- CPU 锁最高频：`governor=performance`、`no_turbo=0`、`scaling_max_freq=4700000`。

核心结论：

1. **Raw 16 KiB 的饱和点最清楚**：250K QPS 有效，300K QPS 服务端过载。
2. **Raw 11 B 在本次正式 run 的旧客户端上是客户端上限**：约 650K QPS；600K open-loop 仍有效，但服务端尚未饱和。该上限已被后续客户端诊断修正，见下方更新说明。
3. **64 KiB 是带宽/拷贝瓶颈**：Raw 到 70K QPS 仍未进入平台，Frame single-flight 在约 85K QPS 时服务端 CPU 已到 640% 左右。
4. **A3 全部有效**；在已测范围内 P99 均低于 5 ms，5 ms SLO 边界尚未找到。
5. **Sync/Async 在相同有效 Goodput 下，Async 服务端 CPU 更高**；本次没有观察到 Async 带来额外吞吐收益。
6. **Frame 协议处理有可测的端到端成本**，在 16 KiB/64 KiB 和较高连接数下最明显；11 B 因为客户端先饱和，协议增量被掩盖。
7. **Pipeline Depth 对 Goodput 影响很小**，主要影响 P99 和客户端/服务端队列；64 KiB depth=16 @60K 已过载。
8. **火焰图尚未采集**，因此本报告不声称具体的函数级 CPU 归因；采集方案见第 10 节。

> **2026-12-12 后续诊断更新**
>
> 本文的 **11 B 约 650K 是旧客户端的历史上限**。后续发现旧客户端有两个问题：每次 `process_recv` 清零 64 KiB，以及 5 个 Worker 平均分片导致 4 个 E 核先饱和、1 个 P 核空转。
>
> 修复并加入 `--worker-weights 3,1,1,1,1` 后，诊断环境中 11 B echo 已达到 **1.2M QPS、客户端 5.0 核、P99 1.36 ms、服务端约 310% CPU**；后续又验证了 5E 单进程和 4E 多进程，首次诊断未锁频、两者都能到 **3M QPS**；第二轮 16 点锁频复测（用户确认）中 5E 的 P99 更低且 3M 无背压，因此正式矩阵推荐 5E 单进程，4E 作为备选。这些都不是正式矩阵数据，不能直接替换本文结果。过程见 `docs/08_rebenchmark_process_log.md`，方案对比见 `docs/09_5e_ht_final_plan.md`；火焰图采集见 `docs/10_flamegraph_collection.md`。

---

## 1. 测试方法与有效性

### 1.1 数据与口径

原始数据（未修改）：

```text
rebenchmark/data/20261212_014412/formal/results.csv
```

分析副本与图表：

```text
rebenchmark/analysis/20261212_014412/
├── results.csv
├── summary.md
├── summary.json
├── summary_median.json
└── charts/
```

有效判定：

- `errors = 0`
- `timeouts = 0`
- `client_limited = false`
- open-loop `qps_ratio >= 0.98`
- 服务端 RSS 不超过 4 GiB
- 非 pipeline 模式 backpressure/sent 不超过 1%

`frame-pipeline` 的 depth 窗口满导致的 backpressure 属于模式本身，不计入客户端容量上限。

### 1.2 有效性总览

![Validity and client CPU](../analysis/20261212_014412/charts/09_validity_and_client_cpu.png)

| Phase | 总数 | 有效 | 无效 |
|---|---:|---:|---:|
| A1 | 40 | 22 | 18 |
| A2 | 38 | 36 | 2 |
| A3 | 54 | 54 | 0 |
| B1 | 36 | 21 | 15 |
| B2 | 120 | 114 | 6 |

A1/B1 的无效主要是 11 B 客户端 CPU 打满，以及 16 KiB 在 100/500 连接下的客户端边界。A2 只有 16 KiB @300K 两个模型无效。B2 只有 11 B async depth=1 @500K 和 64 KiB depth=16 @60K 无效。

---

## 2. Q1：Raw TCP 的最大稳定处理能力

对应：A1 Ping-Pong 与 A2 Raw Stream Saturation。

### 2.1 A1 闭环基线

![A1 Ping-Pong QPS and P99](../analysis/20261212_014412/charts/01_a1_pingpong_qps_p99.png)

| Payload | 连接数 | Sync QPS | Async QPS | 结论 |
|---|---:|---:|---:|---|
| 11 B | 1 | 105K | 64K | 单连接 RTT 基线 |
| 11 B | 100 | 635K | 642K | 客户端受限 |
| 11 B | 500 | 646K | 655K | 客户端受限 |
| 11 B | 800 | 648K | 654K | 客户端受限 |
| 16 KiB | 1 | 57K | 39K | 有效 |
| 16 KiB | 100 | 360K | 321K | 客户端受限 |
| 16 KiB | 500 | 284K | 246K | sync 受限，async 有效 |
| 64 KiB | 1 | 22K | 17K | 有效 |
| 64 KiB | 100 | 100K | 89K | 有效 |
| 64 KiB | 500 | 69K | 60K | 有效，P99 7.4–9.2 ms |

11 B 在 100 conns 已经客户端 CPU 100%，500/800 conns 没有带来吞吐提升。因此 **约 650K QPS 是本次正式 run 所用旧客户端的 11 B 闭环上限**，不是服务端容量；该客户端上限的原因和修正见顶部更新说明。

### 2.2 A2 开环饱和

![A2 Goodput and P99 vs Offered Rate](../analysis/20261212_014412/charts/02_a2_goodput_p99_vs_rate.png)

| Payload | 最高有效 Offered | 最高有效 Goodput | 观测 |
|---|---:|---:|---|
| 11 B | 600K | 约 600K | 仍未见平台；客户端 CPU 约 89% |
| 16 KiB | 250K | 约 250K | 250K 有效；300K overload |
| 64 KiB | 70K | 约 70K | 仍未见平台；客户端 CPU 约 55% |

16 KiB @300K：

```text
sync:  Goodput 233K, qps_ratio 0.776, P99 ≈ 1.01 s, RSS 156 MB
async: Goodput 210K, qps_ratio 0.700, P99 ≈ 1.02 s, RSS 173 MB
```

这是本次最明确的服务端饱和边界：**16 KiB 稳定平台约 250K QPS**。

11 B 和 64 KiB 的曲线仍近似线性，不能写成“服务端最大能力”；只能写“在本次客户端资源下，分别至少达到 600K 和 70K”。
---

## 3. Q2：延迟约束下的有效吞吐（SLO）

![A3 SLO P99](../analysis/20261212_014412/charts/04_a3_slo_p99.png)

A3 全部 54 个点有效，每点 3 次重复：

| Payload | 最高有效 rate | Goodput | P99 中位数范围 | 5 ms SLO |
|---|---:|---:|---:|---|
| 11 B | 500K | 500K | 1.15–1.52 ms | 满足 |
| 16 KiB | 250K | 250K | 2.75–2.78 ms | 满足 |
| 64 KiB | 50K | 50K | 1.49–1.65 ms | 满足 |

在已测范围内，三种 payload 都满足 5 ms SLO，因此：

- **5 ms SLO 边界尚未找到**；
- 11 B 和 64 KiB 需要更高 rate 才能找到 SLO 边界；
- 16 KiB 的边界在 250K–300K 之间，但 300K 已经是服务端 overload，不能算 SLO 有效点。

因此本报告只报告“已测到的 5 ms 内有效吞吐”，不把 5 ms SLO 最大能力写成无限。

---

## 4. Q3：协议处理增加了多少成本

![Raw vs Frame Single-flight](../analysis/20261212_014412/charts/06_raw_vs_frame_single.png)

对照：A1 Raw Ping-Pong vs B1 Frame Single-flight，使用相同 payload 和连接数。

| Payload | 连接数 | Raw QPS（sync/async） | Frame QPS（sync/async） | 观察 |
|---|---:|---:|---:|---|
| 11 B | 100 | 635K / 642K | 638K / 642K | 客户端先饱和，差异被掩盖 |
| 11 B | 500 | 646K / 655K | 649K / 654K | 基本相同 |
| 16 KiB | 100 | 360K / 321K | 337K / 303K | frame 下降约 6% |
| 16 KiB | 500 | 284K / 246K | 230K / 226K | sync 下降约 19%，async 下降约 8% |
| 64 KiB | 100 | 100K / 89K | 85K / 83K | frame 下降约 7–15% |
| 64 KiB | 500 | 69K / 60K | 59K / 55K | frame 下降约 8–15% |

结论：

- 固定长度帧解析、接收缓冲、逐帧发送在 16 KiB/64 KiB 上有可测的端到端成本；
- 11 B 的协议成本被 650K 客户端上限掩盖，不能据此说“协议没有成本”；
- 这里的差值包含缓冲管理、帧提取、响应组织和发送粒度，不是单个解析函数的纯 CPU 时间。

---

## 5. Q4：Sync / Async 的成本与收益

![Sync vs Async comparison](../analysis/20261212_014412/charts/05_sync_async_comparison.png)

![A2 CPU vs rate](../analysis/20261212_014412/charts/03_a2_cpu_vs_rate.png)

代表性 A2 点：

| Payload | Rate | Sync Goodput | Async Goodput | Sync Server CPU | Async Server CPU |
|---|---:|---:|---:|---:|---:|
| 11 B | 500K | 500K | 500K | 约 218% | 约 321% |
| 16 KiB | 250K | 250K | 250K | 约 294% | 约 418% |
| 64 KiB | 70K | 70K | 70K | 约 301% | 约 390% |

结论：

- 在相同有效 Offered Rate 下，两种模型的 Goodput 基本一致；
- 16 KiB/64 KiB 下 Async 的服务端 CPU 明显更高，来自任务投递、Worker 调度、结果回传；
- 本次没有观察到 Async 在吞吐上带来收益；
- 16 KiB @300K 时 Async 的 qps_ratio 0.70，低于 Sync 的 0.776，说明接近过载时 Async 的额外调度成本更明显；
- Async 的潜在收益（隔离慢业务）在纯 Echo 这种极短业务下体现不出来，这是本测试的边界。

---

## 6. Q5：Payload 大小的影响

![Payload effect](../analysis/20261212_014412/charts/08_payload_effect.png)

A2 最大有效点：

| Payload | 最高有效 Offered | Goodput | 回显带宽 | 主要限制 |
|---|---:|---:|---:|---|
| 11 B | 600K | 600K | 约 6.3 MiB/s | 客户端 CPU |
| 16 KiB | 250K | 250K | 约 3.9 GiB/s | 服务端饱和 |
| 64 KiB | 70K | 70K | 约 4.3 GiB/s | 尚未到平台；内存/拷贝带宽 |

结论：

- 小 payload 由 QPS 和客户端系统调用/调度成本主导；
- 16 KiB/64 KiB 由字节吞吐、内存拷贝和 TCP 栈主导；
- 11 B 的 QPS 高但字节吞吐低；64 KiB 的 QPS 低但字节吞吐更高；
---

## 7. Q6：Pipeline Depth 的影响

![B2 Pipeline Depth](../analysis/20261212_014412/charts/07_b2_pipeline_depth.png)

在固定 rate 下（11 B @300K、16 KiB @150K、64 KiB @40K）：

- Depth 1/4/16/64 的 Goodput 基本不变，因为 Offered Rate 固定；
- 16 KiB 从 depth=1 到 depth=4/16，P99 从约 1.1 ms 上升到约 2.4 ms；
- 11 B P99 在 1.0–2.2 ms 之间波动；
- 64 KiB P99 约 1.5–1.6 ms；
- 64 KiB depth=16 @60K 过载：Goodput 约 39K，qps_ratio 0.65–0.74，P99 约 1 秒，RSS 157–192 MB；
- 64 KiB depth=1/4 @60K 仍有效。

结论：

- Pipeline Depth 不是吞吐的免费放大器；它改变在途请求窗口和排队行为；
- 高 payload + 高 depth + 高 rate 是风险组合；
- Depth=1 的 backpressure 是窗口语义，不是客户端容量上限。

---

## 8. 框架纯 TCP 性能结论

### 8.1 Raw 路径

- **11 B（正式 run，旧客户端）**：约 650K QPS 闭环上限；open-loop 600K 仍有效，服务端未饱和。新客户端首次诊断已到 1.2M；第二轮 16 点锁频复测已到 3M，但正式矩阵仍待重跑。
- **16 KiB**：约 250K QPS 服务端稳定平台；300K 过载。
- **64 KiB**：至少 70K QPS 有效，尚未到平台；Frame single-flight 约 85K QPS 时服务端 CPU 接近 640%。

### 8.2 协议路径

- 固定帧解析在 16 KiB/64 KiB 上有 7%–19% 的端到端吞吐成本；
- 11 B 的协议成本被客户端上限掩盖；
- 协议增量是业务层固定帧处理 + 缓冲 + 发送粒度的综合成本，不是单一函数 CPU 时间。

### 8.3 执行模型

- 纯 Echo 下 Async 没有吞吐收益；
- 16 KiB/64 KiB 的高负载下 Async 服务端 CPU 更高；
- Async 的价值需要慢业务/阻塞业务场景才能体现，不能从纯 Echo 外推。

### 8.4 边界

- 单机 loopback，客户端和服务端共享 CPU、内存带宽、TCP 栈；
- 客户端 5 核是明确的限制因素，11 B 尤其明显；
- 16 KiB 服务端饱和点明确，11 B/64 KiB 的“最大能力”受客户端或测试档位限制；
- 报告中的 Goodput 是完整回显完成速率，不是发送速率。

---

## 9. 仍需补充的实验

为补完整 Saturation/SLO 曲线，建议只补少量点：

```text
A2 11B: 650K, 700K
A2 64K: 80K, 90K, 100K
A3 11B: 550K, 600K
A3 64K: 55K, 60K
```

这些点用于确定：

- 11 B 客户端上限；
- 64 KiB 服务端 plateau；
- 11 B/64 KiB 的 5 ms SLO 边界。

---

## 10. 火焰图：方案已就绪，尚未采集

> 新脚本：`rebenchmark/scripts/collect_flamegraph.py`；完整方案见
> `docs/10_flamegraph_collection.md`。正式矩阵通过后再执行，必须用
> root/sudo 和锁频环境。

当前正式 run **没有采集火焰图**，原因：

- `perf_event_paranoid=4`，普通用户无法使用 perf 事件；
- 没有 root 权限执行 `perf record`；
- 本次只做了吞吐、延迟、CPU/RSS、队列统计，没有函数级 CPU 归因。

因此本报告不把瓶颈归因到具体函数。

建议采集方式：

```bash
# 1. 允许 perf（需要 root；或给 perf 加 CAP_PERFMON）
sudo sysctl -w kernel.perf_event_paranoid=1

# 2. 启动服务端并记录 PID
taskset -c 0,2,4,6,8,12,13,14,15 \
  ./rebenchmark/build/rx_bench_server \
  --port 17600 --sub 4 --model sync --protocol raw \
  --stats-file /tmp/server_stats.jsonl
SERVER_PID=$!

# 3. 运行代表性负载（例如 A2 16KiB @250K）
taskset -c 10,16,17,18,19 \
  ./rebenchmark/build/rx_bench_client \
  --host 127.0.0.1 --port 17600 \
  --mode raw-open --conns 200 --workers 5 \
  --payload 16384 --rate 250000 --depth 32 \
  --warmup 10 --duration 30 --out /tmp/flame_client

# 4. 采集服务端火焰图
perf record -F 999 -g -p "$SERVER_PID" -- sleep 30
perf script | stackcollapse-perf.pl | flamegraph.pl \
  > rebenchmark/analysis/formal_server_16k_250k.svg
```

建议至少采集：

- 服务端 sync raw 16 KiB @250K；
- 服务端 async raw 16 KiB @250K；
- 服务端 sync frame 64 KiB @50K；
- 服务端 async frame 64 KiB depth=4 @60K；
- 客户端 11 B ping-pong @100 conns。

火焰图完成前，报告中的“内存拷贝/协议缓冲/调度成本”只能作为基于指标的推断，不能作为函数级定论。

---

## 11. 附件

图表目录：

```text
rebenchmark/analysis/20261212_014412/charts/
├── 01_a1_pingpong_qps_p99.png
├── 02_a2_goodput_p99_vs_rate.png
├── 03_a2_cpu_vs_rate.png
├── 04_a3_slo_p99.png
├── 05_sync_async_comparison.png
├── 06_raw_vs_frame_single.png
├── 07_b2_pipeline_depth.png
├── 08_payload_effect.png
├── 09_validity_and_client_cpu.png
├── chart_data.csv
└── chart_summary.json
```

修正后的汇总：

```text
rebenchmark/analysis/20261212_014412/summary.md
rebenchmark/analysis/20261212_014412/summary.json
rebenchmark/analysis/20261212_014412/summary_median.json
```
- 不能只用 QPS 比较不同 payload 的框架性能。