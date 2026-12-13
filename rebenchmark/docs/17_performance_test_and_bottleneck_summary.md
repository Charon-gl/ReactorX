# ReactorX 纯 TCP 性能测试与瓶颈分析报告

> 测试批次：`20261213_000750`、`20261213_120656`
> 对象：ReactorX `1 MainReactor + 4 SubReactor`，Sync / Async、Raw / Fixed-frame、纯 TCP Echo
> 数据原则：只引用原始 CSV、实验文档和火焰图统计；不补造数据，不用客户端受限结果描述服务端上限。
> 标记约定：**[事实]** 为直接观测；**[推断]** 为由多项证据支持的分析；**[待验证]** 为尚未实验确认的假设。
> 重要待核验项：16 KiB / 250K / Async 在 A2 与 A3 两个阶段的有效性判定不一致，见 §2.3。

## 摘要

- **[事实]** 16 KiB raw-open sync 在 250K QPS 有效，64 KiB raw-open sync 在 70K QPS 有效；对应服务端 CPU 分别约 294.5%、298.8%。
- **[事实]** 11 B raw-open 3M QPS 能完成，但客户端 5/5 核已满；服务端 CPU 仅 223.4%（sync）/368.6%（async），因此 3M 不能写成服务端容量。
- **[事实]** 16 KiB / 64 KiB 高负载点出现约 400% 服务端 CPU；补充实验的 18 个 proof case 全部满足 4/4 SubReactor ≥90%、main≈0%。
- **[推断]** 当前 `1 main + 4 sub` 配置在 16/64 KiB 高负载下的数据面瓶颈是 4 个 SubReactor；这是当前配置边界，不是 ReactorX 绝对上限。
- **[事实]** 纯 Echo 下 Sync / Async 在相同 offered rate 下 goodput 相同；Async 服务端 CPU 高约 83–145 个百分点，未显示吞吐收益。
- **[待验证]** 16 KiB / 250K / Async 是否可作为有效稳定点；以及 16/64 KiB 的拷贝热点在优化后能带来多少实际收益。

## 1. 测试背景与实验环境

### 1.1 被测对象

ReactorX 当前测试配置为：

```text
1 MainReactor + 4 SubReactor
MainReactor：accept + round-robin 分发新连接
SubReactor：已建立连接的数据面
Sync：业务回调在 SubReactor 线程内执行
Async：业务回调投递到 4 个 Worker，结果再投回 SubReactor
```

测试业务只做 Raw TCP Echo 和固定长度帧 Echo，不包含 HTTP、sleep、compute 或上层业务。长连接稳态下 MainReactor 不参与数据面；本轮没有 connect-churn / 短连接负载，因此不能评价 MainReactor 的批量 accept 分发能力。

### 1.2 测试环境与拓扑

| 项目 | 配置 |
|---|---|
| 主机 | `Guanlin`，`i7-13650HX`，6 个 P 核 + 8 个 E 核，20 个逻辑 CPU |
| 内核 | `7.0.0-34-generic` |
| 服务端 main | P0 |
| 服务端 SubReactor | P2、P4、P6、P8 |
| Async Worker | P11、E13、E14、E15 |
| 客户端 | 5E 单进程：E12、E16、E17、E18、E19；client main = E12 |
| 网络 | 单机 loopback |
| 调频 | `governor=performance`、`no_turbo=0`；env 快照中的 `scaling_cur_freq` 不作为测量期频率结论 |
| 构建 | 正式测试为 Release；火焰图版本额外带 `-g -fno-omit-frame-pointer` |

Sync 与 Async 使用相同的 5E 客户端核集合。客户端 main 与 worker0 共用非 SMT 的 E12；服务端和客户端没有跨进程 SMT 对。以上配置决定了本报告的所有结论只适用于当前单机、当前客户端和当前 4-Sub 配置。

### 1.3 工作负载、方法与指标

正式 campaign 共 158 个吞吐/延迟 case：

| Phase | case 数 | 工作负载 | 说明 |
|---|---:|---|---|
| A1 | 20 | Raw ping-pong | 闭环，1/100/500/800 连接；11 B、16 KiB、64 KiB |
| A2 | 42 | Raw open-loop saturation | 固定 offered rate，寻找完成量边界 |
| A3 | 18 | Raw open-loop SLO 点 | 11 B 1/2/3M；16 KiB 150/200/250K；64 KiB 30/50/70K |
| B1 | 18 | Frame single-flight | 固定帧闭环，与 A1 结构对应 |
| B2 | 60 | Frame pipeline | depth 1/4/16/64，固定 offered rate |
| 合计 | **158** |  | **124 valid / 34 invalid** |

另有：

- 连接数实验：16 KiB、sync、raw-open、depth 32、50–2000 连接、50K–200K offered、4 rates × 5 conns × 3 reps = **60 case，60/60 valid**。
- Server Boundary 补充实验：6 个 proof 点 + 3 个控制点，每点 3 reps = **27 case，25 valid / 2 invalid**。
- 每点 warmup 10 s、测量 30 s；正式矩阵 1 rep，连接数实验和边界实验 3 reps。

指标定义：

| 指标 | 定义 |
|---|---|
| `offered_rate` | 客户端计划每秒发起的请求数；A1/B1 闭环无固定 offered rate |
| `goodput_qps` | 单位时间内完整回显完成的请求数 |
| `qps_ratio` | `goodput_qps / offered_rate` |
| `P99` | 本文正文优先使用 `lat_planned_p99_us`：计划发送 → 完整回显；该口径包含客户端调度滞后 |
| `actual P99` | 实际开始发送 → 完整回显；仅用于区分客户端 lag，不替代 planned P99 |
| `client_cpu_util` | 客户端 5 个 worker 的平均 CPU 归一化值；1.000 = 5/5 核 |
| `server_cpu_pct` | 服务端进程 CPU 百分比；sync 下 400% 约等于 4 个 SubReactor 各 100%，async 还会包含 Worker |

`lat_planned_p99 ≈ 1.016 s` 的过载点主要是客户端调度落后，不是服务端 P99；其 `actual P99` 仍有 29–57 ms，但这些点已失效，不能作为服务端延迟结论。

延迟 SLO 使用候选阈值 **P99 ≤ 5 ms**；本报告只检查 valid 点是否满足，不把 invalid 点的 planned/actual P99 当作服务端 SLO 结果。

### 1.4 有效性判定与结果分类

| 分类 | 判定/含义 | 例子 |
|---|---|---|
| valid | `returncode=0`、`errors=0`、`timeouts=0`，目标 rate 完成且客户端未标记受限 | 16 KiB sync 250K；64 KiB sync 70K |
| valid，但客户端已满核 | Runner 仍为 valid，但客户端 `client_cpu_util=1.000`；只能说明“完成了目标负载” | 11 B 3M sync/async |
| client-limited invalid | 实际发送不足、`qps_ratio<0.98`、或客户端背压 | 16 KiB 300K；64 KiB 100K |
| server-saturated valid | 服务端约 400%，客户端仍有余量；用于描述当前配置容量 | 64 KiB raw c500；frame 64 KiB c500 |
| pending | 两个阶段的结果互相矛盾，不能判定 | 16 KiB 250K async |

**有效性统计 [事实]：**

| 实验 | 总数 | valid | invalid | 备注 |
|---|---:|---:|---:|---|
| 吞吐/延迟 | 158 | **124** | **34** | 34 个全部 `client_limited` |
| 连接数 | 60 | **60** | 0 | 20 个 `(rate, conns)` 组均有 3 reps |
| Server Boundary | 27 | **25** | **2** | 18 个 proof case 全部 valid |

![Case validity](figures/20261213_summary/01_validity.png)

> 图注：158 个吞吐/延迟 case 的 valid/invalid 分布，以及 invalid 的客户端 CPU 分布。

34 个 invalid 中，30/34 的客户端 CPU ≥0.99；其余 4 个分别是 A1 16K c100（0.979）、B1 frame 11B c10（0.989）、B1 frame 16K c100（0.933）、A3 async 64K 70K（0.617，窗口/背压受限）。无效点全部是客户端受限或客户端无法维持目标 rate，不是服务端报错。`summary.json` 中的 97/61 是旧 `analyze.py` CPU 规则的产物；本报告统一使用 `results.csv` 的 `valid` 列，即 124/34。

## 2. 核心性能测试结果

### 2.1 代表性结果

![Raw open-loop throughput](figures/20261213_summary/02_raw_goodput_vs_offered.png)

> 图注：A2 raw open-loop 的 goodput 与 offered rate。红叉为 invalid；11 B 的 sync/async 曲线在 K-QPS 分辨率下重合。

| 阶段 | Payload | Model | Offered | Goodput | qps_ratio | Planned P99 | Server CPU | Client CPU | Runner | 如何解释 |
|---|---:|---|---:|---:|---:|---:|---:|---:|---|---|
| A2 | 11 B | sync | 3M | 2,999,883 | 1.000 | 1.024 ms | 223.4% | 1.000 | valid | 客户端 5/5 核；不是服务端容量 |
| A2 | 11 B | async | 3M | 2,999,845 | 1.000 | 1.136 ms | 368.6% | 1.000 | valid | 同上；Async 开销更高 |
| A2 | 16 KiB | sync | 250K | 249,994 | 1.000 | 1.328 ms | 294.5% | 0.677 | valid | 可作为 16K sync 有效点 |
| A2 | 16 KiB | async | 250K | 249,976 | 1.000 | 2.496 ms | 419.9% | 0.792 | valid（A2） | **有效性待核验，见 §2.3** |
| A3 | 16 KiB | async | 200K | 199,979 | 1.000 | 2.624 ms | 342.9% | 0.635 | valid | 已确认的 16K async A3 点 |
| A2 | 64 KiB | sync | 70K | 69,997.8 | 1.000 | 0.624 ms | 298.8% | 0.531 | valid | 可作为 64K sync 有效点 |
| A2 | 64 KiB | async | 60K | 59,998 | 1.000 | 0.640 ms | 345.2% | 0.455 | valid | 可作为 64K async 有效点 |

表中的 `Client CPU=1.000` 表示 5 个客户端 worker 全部满核，而不是“还剩 20%”。11 B 3M 的服务端 CPU 只有 223.4%/368.6%，远低于 4-Sub 的约 400% 总 CPU；因此这组数据只能描述“客户端满核时仍完成 3M”，不能描述服务端最大能力。

### 2.2 边界与失效点

![Server and client CPU](figures/20261213_summary/03_raw_cpu_vs_offered.png)

> 图注：A2 各 payload 的服务端 CPU 与客户端 CPU。虚线分别为 400% 和 0.90；红叉为 invalid。

| Payload | Offered | Model | Goodput | qps_ratio | Planned P99 | Server CPU | Client CPU | 判定 |
|---|---:|---|---:|---:|---:|---:|---:|---|
| 16 KiB | 300K | sync | 211,502 | 0.705 | 1.016 s | 400.1% | 0.999 | client-limited |
| 16 KiB | 300K | async | 205,673 | 0.686 | 1.016 s | 507.5% | 1.000 | client-limited |
| 64 KiB | 70K | async | 50,117 | 0.716 | 1.016 s | 507.3% | 0.999 | client-limited |
| 64 KiB | 100K | sync | 55,308 | 0.553 | 1.016 s | 400.3% | 1.000 | client-limited |
| 64 KiB | 100K | async | 50,972 | 0.510 | 1.016 s | 505.3% | 1.000 | client-limited |

这些点的 `planned P99` 接近 1 s，是客户端调度 lag 主导；`actual P99` 约 29–57 ms，仍不应作为服务端延迟结论。部分点服务端约 400–508%，同时客户端也接近或达到 1.000，不能把失效单独归因于服务端；但客户端受限这一判定是明确的。

补充：A3 的 64 KiB/70K/async 也 invalid，但数据与 A2 不同：goodput 67,035.7、qps_ratio 0.958、planned P99 917.5 ms、server 507.6%、client 0.617。它在 A3 中依然是客户端受限，不是服务端容量点；两个阶段的 70K async 差异也说明该档位接近不稳定边界。

**延迟约束：** A3 所有 valid 点的 planned P99 最高为 2.848 ms（16 KiB/150K/async），低于 5 ms；本轮没有找到 5 ms SLO 边界。由于 16K/250K/async 存在 A2/A3 判定冲突、64K/70K/async 在 A2/A3 均 invalid，不能用它们反推 SLO 边界。

**可支持的边界：**

- 16 KiB sync：250K 完成，300K 失效；当前有效上沿为 **250K**。
- 64 KiB sync：70K 完成，100K 失效；当前有效上沿为 **70K**。
- 64 KiB async：60K 完成，70K 失效；当前有效上沿为 **60K**。
- 16 KiB async：200K 完成；250K 的 A2/A3 判定冲突，暂不作为已确认上沿。

### 2.3 必须保留的待核验项：16 KiB / 250K / Async

上一版总结的 Q1 最高有效点表把该点列为 valid，Q2 又引用了 `qps_ratio=0.799` 的 invalid 结果。原始 CSV 中确实存在两行，且配置相同，只是 phase 不同：

| Phase | Case | Goodput | qps_ratio | Planned P99 | Server CPU | Client CPU | client_limited | valid |
|---|---|---:|---:|---:|---:|---:|---|---|
| A2 | `a2_raw_saturation_async_16k_c200_d32_r250k_rep1` | 249,975.888 | 1.000 | 2.496 ms | 419.9% | 0.792 | false | **true** |
| A3 | `a3_raw_slo_async_16k_c200_d32_r250k_rep1` | 199,782.024 | 0.799 | 1.016 s | 512.6% | 0.999 | true | **false** |

两行的 payload、model、conns=200、workers=5、depth=32、offered=250K 相同，但结果和 `client_limited` 判定不同。当前文档无法解释这是运行间波动、阶段执行差异、环境残留还是判定逻辑问题。

**处理方式（不调和）：**

- 本报告同时保留两行；不认定 250K async 一定有效，也不认定它一定无效。
- 在核验前，**不把 16K/250K/Async 计入已确认的稳定上限**；§2.1 中仅作为“A2 的 valid 记录”展示。
- 16K/200K/Async 是 A3 中已确认的 valid 点，可作为当前可用的替代边界。
- Server Boundary 的 16K 250K 控制点也只有 2/3 reps valid，说明该档位本身接近边界；这支持“需要回查”，但不构成原因结论。

**回查清单 [待验证]：** 检查两个 run 目录的 `plan.json`、`env.json`、`server.log`、`client_result.json`、完整 30 s 样本和重复次数；确认两次是否同一构建、同一锁频状态、同一端口清理状态；在相同条件下独立重跑 3 次 250K async 后再决定口径。该回查不属于本轮已完成的优化。

### 2.4 如何解读核心数字

1. **11 B 的 3M 是客户端完成量。** 11 B × 3M 的单向数据量只有约 33 MB/s；客户端 5/5 核先满，服务端未到 4-Sub 的约 400%。不能拿 3M 与 16/64 KiB 的 QPS 直接比较。
2. **16/64 KiB 的有效点低于 400%，但高负载点会到 400%。** 16K sync 250K 服务端 294.5%，64K sync 70K 服务端 298.8%；这说明它们仍是“未饱和有效点”，而不是服务端极限。到 c500、frame c500 等点，服务端才稳定接近 400%。
3. **Async 的 400–508% 不能直接等同 4 个 SubReactor。** Async 总 CPU 还包含 4 个 Worker；4-Sub 饱和的证明只在 sync 的 Server Boundary 实验中完成。
4. **goodput 相同不代表成本相同。** 11 B 3M sync/async 的 goodput 只差 38 QPS，但 async 服务端 CPU 多 145.2 个百分点；详见 §5.1。
**关键限制：** `valid` 只表示目标负载完成，不等于“服务端还有余量”；`server CPU ≈400%` 也不等于“框架绝对上限”。这两个判断必须分开。

## 3. 连接规模扩展性

### 3.1 实验设计

固定工作负载：16 KiB、sync、raw-open、depth=32、offered rate=200K、warmup 10 s、测量 30 s、每点 3 reps。连接数取 50、100、500、1000、2000。选择 2000 而不是 5000，是因为 5000@200K 时客户端先受限；选择 200K 而不是 300K，是因为 300K 已进入服务端过载区。

### 3.2 固定 200K 下的吞吐与资源

![Connection scaling at 200K](figures/20261213_summary/04_connscale_200k.png)

> 图注：200K offered 下，50–2000 连接的 goodput 中位数与 planned P99；右图散点为 3 次重复。P99 使用 planned 口径。

| 连接数 | Goodput 中位数 | qps_ratio | Planned P99 中位数 | P99 重复范围 | Server CPU 中位数 | Client CPU 中位数 | Server FD | TCP tx queue 最大 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 50 | 199,987.8 | 1.000 | 1.744 ms | 1.712–1.744 ms | 215.8% | 0.464 | 66 | 1,104 KiB |
| 100 | 199,991.1 | 1.000 | 1.952 ms | 1.952 ms | 211.2% | 0.516 | 116 | 3,696 KiB |
| 500 | 199,991.0 | 1.000 | 2.528 ms | 0.136–4.032 ms | 271.3% | 0.666 | 516 | 8,176 KiB |
| 1000 | 199,983.1 | 1.000 | 0.154 ms | 0.128–6.592 ms | 288.9% | 0.775 | 1,016 | 15,968 KiB |
| 2000 | 199,964.0 | 1.000 | 0.140 ms | 0.138–0.148 ms | 293.4% | 0.779 | 2,016 | 31,952 KiB |

**[事实] 吞吐：** 连接数从 50 增到 2000，goodput 仍保持在约 199.96K–199.99K，`qps_ratio=1.000`；连接数本身没有导致 200K offered 的吞吐下降。

**[事实] 成本：** 同样 200K 下，服务端 CPU 从 215.8% 升到 293.4%（约 +77.6 个百分点），客户端从 0.464 升到 0.779，FD 从 66 增到 2016，TCP tx queue 从 1,104 KiB 增到 31,952 KiB。连接规模增加了事件、socket、缓冲和内存管理成本，只是没有在这个 offered rate 下转成 goodput 损失。

### 3.3 P99 的重复间离散

200K 下三次重复的实际 planned P99：

```text
c500:  136 µs / 4,032 µs / 2,528 µs
c1000: 128 µs / 6,592 µs / 154 µs
c2000: 138 µs / 140 µs / 148 µs
```

- c500 和 c1000 各出现一次 4.032 ms / 6.592 ms 的尾部尖峰；中位数会把尖峰隐藏。
- c2000 的 3 次重复在本轮实验中较稳定（138/140/148 µs），但这只是 3 次观测，不能反推“连接越多延迟越低”。
- c50/c100 的 planned P99 为 1.7–2.0 ms，c500 中位数为 2.528 ms，c2000 为 0.140 ms；这一非单调关系说明“连接数”不是决定 P99 的单一变量，至少在每连接在途窗口、调度和内核队列共同作用下需要更多重复才能解释。

**结论：** 固定 offered rate 下，连接数增加没有破坏 200K goodput，但显著增加了服务端 CPU、FD 和 TCP 队列；尾延迟在 500/1000 连接出现重复间离散，不能写成“连接数不影响延迟”。

## 4. 服务端性能瓶颈定位

### 4.1 现象与补充实验设计

正式矩阵中，16/64 KiB 高负载点反复出现服务端 CPU≈400%，而客户端 CPU 仍低于 1.0；64 KiB raw c100→c500 还出现吞吐下降和 P99 上升。仅凭进程总 CPU 不足以证明“4 个 SubReactor 各自饱和”，因此增加了 Server Boundary 实验：

```text
6 个 proof 点 × 3 reps = 18 case
3 个控制点 × 3 reps = 9 case
合计 27 case
```

Proof 点覆盖 raw/frame、16/64 KiB、c100/c500；控制点是 11 B 3M、16 KiB 250K、64 KiB 70K。每点同时采集 main、4 个 SubReactor 的线程 CPU（`/proc`，1 s 采样）和客户端 CPU。

单点通过条件：`valid=true`、4 个 SubReactor 都 ≥90%、main≤5%、客户端 CPU<0.85、无错误/超时。重复通过要求至少 2/3 reps 满足，且 c500 goodput 低于 c100、P99 高于 c100、客户端 CPU 没有随连接数明显升高。

### 4.2 Proof 结果

![Server boundary proof](figures/20261213_summary/05_server_boundary.png)

> 图注：proof 点 4 个 SubReactor 的中位 CPU 与 main CPU；虚线为 90%。

| Proof 点 | Goodput（3 reps） | Planned P99 | Client CPU | SubReactor | Main | Server 总 CPU |
|---|---:|---:|---:|---|---:|---:|
| raw 64 KiB c100 | 100.7–102.6K | 1.056–1.088 ms | 0.778–0.781 | 4/4 约 100% | 0.0% | 约 400.3% |
| raw 64 KiB c500 | 69.3–69.5K | 7.360–7.424 ms | 0.630–0.636 | 4/4 约 100% | 0.0% | 约 400.4% |
| frame 64 KiB c100 | 85.4–85.8K | 1.248 ms | 0.642–0.649 | 4/4 约 100% | 0.0% | 约 400.4% |
| frame 64 KiB c500 | 59.2–59.6K | 8.448–8.576 ms | 0.548–0.553 | 4/4 约 100% | 0.0% | 约 400.4% |
| raw 16 KiB c500 | 276.1–277.5K | 1.872–1.888 ms | 0.858–0.864 | 4/4 约 100% | 0.0% | 约 400.4% |
| frame 16 KiB c500 | 230.9–231.7K | 2.240–2.272 ms | 0.747–0.749 | 4/4 约 100% | 0.0% | 约 400.4% |

**结果 [事实]：**

- 18/18 proof case 全部 valid；
- 18/18 满足 4 个 SubReactor ≥90%、main=0%、服务端总 CPU 约 400.3–400.5%；
- strict proof pass = **15/18**；
- 3 个 strict no 是 raw 16 KiB c500，客户端 CPU 0.858–0.864 略高于预设的 0.85；这 3 个点的 4 个 SubReactor 仍全部约 100%、main=0%，因此同时报告 `15/18 strict` 与 `18/18 4-sub saturated`。

这里的 400% 来自 **4 个 SubReactor × 约 100%**，不是进程统计的巧合；main 在测量窗口为 0%，支持“长连接稳态 main 不参与数据面”。

### 4.3 64 KiB 退化

| 路径 | c100 Goodput / P99 | c500 Goodput / P99 | Goodput 变化 | Client CPU c100→c500 |
|---|---:|---:|---:|---:|
| raw sync 64 KiB | 101.3K / 1.072 ms | 69.3K / 7.360 ms | −31.6% | 0.783→0.631 |
| frame sync 64 KiB | 85.3K / 1.264 ms | 59.4K / 8.448 ms | −30.4% | 0.649→0.549 |

两条路径都表现为：吞吐下降约 30%，P99 上升约 6.7–6.9 倍，而客户端 CPU 反而下降；同时 4 个 SubReactor 仍为 100%。这使“客户端 CPU 先饱和导致退化”不成立。

**[推断]** 退化发生在服务端 4-Sub 饱和之后。该推断由三组证据共同支持：4/4 SubReactor 饱和、main=0%、客户端 CPU 下降且仍有明显余量；不是单独由某一张火焰图或某一个函数占比推出。

### 4.4 控制点

| 控制点 | 结果 | 说明 |
|---|---|---|
| raw-open 11 B 3M | 3/3 valid；server 227–245%，client 1.0；0/4 sub 饱和 | 高 QPS 不等于服务端 4-Sub 上限 |
| raw-open 16 KiB 250K | 2/3 valid；valid reps server 276–303%，client 0.698–0.745；0/4 | 1 次 rep 进入 server 400% / client 1.0，说明接近边界 |
| raw-open 64 KiB 70K | 2/3 valid；valid reps server 299–301%，client 0.530–0.531；0/4 | 1 次 rep 进入 server 400% / client 1.0，说明接近边界 |

控制点表明：11 B 3M 是客户端满核完成量；16 KiB 250K 和 64 KiB 70K 是接近边界的有效点，不适合当成“低负载基准”。16 KiB 250K 控制点只有 2/3 valid，也与 §2.3 的待核验状态一致。

### 4.5 证据链

```text
现象：
  16/64 KiB 高负载 → server CPU ≈400%，client CPU 未满
  64 KiB c100→c500 → goodput 下降约 30%，P99 上升约 7 倍
        ↓
Server Boundary：
  18/18 proof → 4/4 SubReactor ≈100%，main=0%
  strict 15/18 的限制来自 client CPU 0.858–0.864
        ↓
Flamegraph：
  64 KiB 用户态 __memmove self 25.53%
  16 KiB __memmove self 11.99%
  11 B __memmove 0.16%，成本在 syscall/epoll
        ↓
判断：
  当前 1 main + 4 sub 配置在 16/64 KiB 高负载下受 4 个
  SubReactor 的数据面容量限制；这不是框架绝对上限，也不是
  仅由 memmove 占比推出的结论。
```

Server Boundary 只测 sync；Async 的 400–508% 包含 Worker，不能用这组 18 个 proof 点直接证明 Async 的 4-Sub 饱和。Async 的边界结论仍需单独实验。

### 4.6 Flamegraph：热点形状

![Server hotspots](figures/20261213_summary/06_flamegraph_hotspots.png)

> 图注：服务端 sync 路径的热点占比；`on_read`/`on_send` 为 inclusive，`__memmove`/copy 为 self。11 B 为 2M 采样点，不是 3M 正式点。

采集方法：`perf record -F 199 -g --call-graph fp`，服务端/client 各约 18 s；框架和 benchmark 都使用 `-O2 -DNDEBUG -g -fno-omit-frame-pointer`。百分比按 `perf` period 加权，不是样本条数占比。

| 符号 | 11 B sync | 16 KiB sync | 64 KiB sync | frame 64 KiB sync |
|---|---:|---:|---:|---:|
| `on_read` inclusive | 28.72% | 72.97% | **79.01%** | **79.64%** |
| `on_send` inclusive | **56.21%** | 21.81% | 18.60% | 18.61% |
| `__libc_read` | 14.99% | 41.25% | 42.74% | 40.70% |
| `__libc_send` | **50.56%** | 20.00% | 18.07% | 17.92% |
| `epoll_ctl` | **10.93%** | 5.23% | 1.60% | 1.27% |
| `entry_SYSCALL_64` | **85.92%** | 67.26% | 62.10% | 58.77% |
| `__memmove` self | 0.16% | 11.99% | **25.53%** | **27.46%** |
| `_copy_to_iter` self | 2.28% | 7.98% | 7.95% | 7.35% |
| `_copy_from_iter` self | 0.46% | 2.28% | 3.25% | 3.77% |
| `publish_stream` inclusive | 8.92% | 15.61% | 18.15% | 21.08% |
| `send_operation` inclusive | 5.75% | 7.20% | 9.37% | 4.79% |

**读法：**

- `on_read`、`on_send`、`__libc_read`、`__libc_send`、`publish_stream`、`send_operation`、`entry_SYSCALL_64` 都是 inclusive，存在父子/调用包含关系，不能相加。`__memmove` 和 `_copy_*` 是 self，可分别看。
- 11 B 的主要形状是 `on_send=56.21%`、`__libc_send=50.56%`、`epoll_ctl=10.93%`、`entry_SYSCALL_64=85.92%`，而 `__memmove=0.16%`；热点在 syscall/epoll/网络栈，不在用户态拷贝。
- 16 KiB 与 64 KiB 的主要形状转为 `on_read=72.97%/79.01%`、`__libc_read=41.25%/42.74%`，同时 `__memmove` 从 11.99% 升到 25.53%。`on_read` 也包含业务回调/同步发送路径，不能把 79.01% 全部当拷贝。
- frame 64 KiB sync 与 raw 64 KiB sync 形状相近，`publish_stream` 更高（21.08% vs 18.15%），提示固定帧路径在 ByteStream 发布/回调附近有额外成本；但这是路径差异，不是“解析函数占用 2.9 个百分点”的定量结论。

### 4.7 `__memmove` 归因与拷贝分布

![memmove attribution](figures/20261213_summary/07_memmove_attribution.png)

> 图注：有效 sync 点上 `__memmove` 的最长栈归因。`on_read total` 包含 resize/append；`publish_stream` 含 ByteStream 生命周期噪声。

| 数据路径 | 64 KiB sync | 16 KiB sync | 说明 |
|---|---:|---:|---|
| `send_operation` | 8.21% | 2.81% | `to_send` 内联，发送分支 |
| `publish_stream` / ByteStream 生命周期 | 7.92% | 4.69% | 深层内联有噪声，不能精确到字节 |
| `on_read` | 9.40% | 4.48% | 接收/业务/同步发送分支 |
| 其中 `resize → append` | 4.12% | 2.25% | 可明确归为接收缓冲扩容拷贝 |
| 其中 `~ByteStream` 回栈 | 5.28% | — | 析构不调用 memmove，视为内联/回栈噪声 |

**[事实]** 64 KiB sync 的 `__memmove` self 为 25.53%，三项最长栈归因约为 8.21% + 7.92% + 9.40% = 25.53%；5.28% 是 `on_read` 内的回栈噪声，不能重复相加。

**[推断]** 在这两个有效 sync 点上，按 `__memmove` 叶子归因：

- 64 KiB：read 侧 9.40% > send 侧 8.21%，其中明确的 `resize/append` 为 4.12%；
- 16 KiB：read 侧 4.48% > send 侧 2.81%，其中 `resize/append` 为 2.25%；但 `publish_stream` 4.69% 高于 read 侧，说明“只盯 send 前缀拷贝”并不完整。

**内核 ↔ 用户拷贝：**

| Case | `_copy_to_iter` self | `_copy_from_iter` self | 合计 |
|---|---:|---:|---:|
| 16 KiB sync | 7.98% | 2.28% | 10.26% |
| 64 KiB sync | 7.95% | 3.25% | 11.20% |
| frame 64 KiB sync | 7.35% | 3.77% | 11.12% |

在有效的 16/64 KiB sync 点，用户态 `__memmove` 与内核/用户拷贝都在“约一到两成”的量级；64 KiB 的用户态 `__memmove`（25.53%）高于内核拷贝合计（11.20%），但这是采样权重，不是可直接换算的 CPU 时间或吞吐收益。

**Async 的火焰图限制：**

- raw 16 KiB/64 KiB async 点客户端受限（qps_ratio 约 0.795/0.702），且 folded 总权重只有 `perf` period 的 85%，服务端百分比只能看路径形状，不能当容量结论。
- raw async 的 `__memmove` 为 28.70%/28.96% self，看起来更高，但包含客户端受限与采样不完整两个混杂因素，不能与 sync 的 11.99%/25.53% 直接比大小。
- frame 64 KiB async 是 valid 点，但 folded 权重约 81.2%，仍只作方向性参考。

**线程分布：** sync 的 4 个 SubReactor 各约 24–26%，main 约 0.1%；async 的 4 个 Worker 约 15–20%，SubReactor 约 2–9%，main 约 0.1%。这支持“稳态 main 不参与数据面”，但不包含 connect-churn 场景，不能评价 MainReactor accept 分发。

## 5. 关键实验发现

### 5.1 Sync 与 Async：纯 Echo 下没有吞吐收益

| 点 | Sync Goodput / Server CPU | Async Goodput / Server CPU | Async 额外 CPU |
|---|---:|---:|---:|
| 11 B 3M（A2） | 2,999,883 / 223.4% | 2,999,845 / 368.6% | +145.2 pp |
| 16 KiB 200K（A3） | 199,984 / 225.7% | 199,979 / 342.9% | +117.2 pp |
| 64 KiB 60K（A2） | 59,998 / 262.0% | 59,998 / 345.2% | +83.2 pp |

**事实：** 相同 offered rate 下，Sync/Async 的 goodput 基本相同；Async 服务端 CPU 高出约 83–145 个百分点。A1 闭环 11 B c100 也一致：sync 758.8K/305.7%，async 758.1K/520.3%，goodput 几乎相同而 Async CPU 更高。

**推断：** 在纯 Echo 中，Async 的 Worker 投递、调度、跨线程唤醒和结果回投没有带来吞吐收益。这里不能外推为“Async 没有价值”：本轮没有 sleep、compute、阻塞 I/O 等慢业务；Async 的设计价值需要在那些场景单独验证。

### 5.2 Payload：QPS 下降，但字节吞吐先上升后趋平

| 场景 | QPS | Payload | 单向 payload 吞吐 | Server CPU | Client CPU | 解释 |
|---|---:|---:|---:|---:|---:|---|
| 11 B raw-open 3M | 3.0M | 11 B | ≈33 MB/s | 223.4%（sync） | 1.000 | 客户端先满核 |
| 16 KiB sync 250K | 250K | 16 KiB | ≈4.1 GB/s | 294.5% | 0.677 | 有效点，接近 4-Sub 边界 |
| 64 KiB sync 70K | 70K | 64 KiB | ≈4.6 GB/s | 298.8% | 0.531 | 有效点，接近 4-Sub 边界 |

Echo 会回写同样大小的数据，实际内存/网络搬运量约为表中的两倍。16/64 KiB 的单向 payload 吞吐都约 4–4.6 GB/s，说明不能只看 QPS 判断“64 KiB 比 16 KiB 慢很多”；QPS 下降主要来自每请求字节数增加。

### 5.3 Pipeline Depth：不是免费放大器

B2 frame-pipeline 的 valid/invalid 矩阵（`true`=valid）：

| Payload | Offered | depth 1 (sync/async) | depth 4 (sync/async) | depth 16 (sync/async) | depth 64 (sync/async) |
|---|---:|---|---|---|---|
| 11 B | 300K | true / true | true / true | true / true | true / true |
| 11 B | 1M | **false / false** | true / true | true / true | true / true |
| 11 B | 2M | **false / false** | true / **false** | true / true | true / true |
| 16 KiB | 250K | true / true | true / true | true / true | — |
| 64 KiB | 40K | true / true | true / true | true / true | — |
| 64 KiB | 60K | true / true | true / true | **false / true** | — |
| 64 KiB | 100K | **false / false** | **false / false** | **false / false** | — |

**事实：** depth 不能把最大 goodput 提升到更高档位；在高 payload/rate 组合下，depth 1/4/16 仍可能失效。所有 invalid 都带 `client_limited` 或 `qps_ratio<0.98`，不能当成服务端上限；例如 11 B 1M depth1 的 goodput 约 787K（sync）/783K（async），而 depth4 可完成 1M。

**解释边界：** frame-pipeline 的 depth 窗口本身会产生背压，客户端对 pipeline 背压的判定与 raw-open 不同；因此这里只能说明“这些配置下能否维持目标 rate”，不能把某个 depth 的失效归因于 SubReactor 或协议解析。

### 5.4 Raw 与 Frame：端到端路径差异

| Payload | conns | Raw sync Goodput / P99 | Frame sync Goodput / P99 | qps 变化 | Runner 状态 |
|---|---:|---:|---:|---:|---|
| 16 KiB | 100 | 373,149 / 304 µs | 350,016 / 316 µs | −6.2% | 两者均 client-limited |
| 16 KiB | 500 | 273,617 / 1.904 ms | 231,142 / 2.272 ms | −15.5% | 两者 valid |
| 64 KiB | 100 | 101,314 / 1.072 ms | 85,309 / 1.264 ms | −15.8% | 两者 valid |
| 64 KiB | 500 | 69,278 / 7.360 ms | 59,387 / 8.448 ms | −14.3% | 两者 valid |

**事实：** 在 16/64 KiB 的有效同步对照点，frame single-flight 的 qps 低约 14%–16%；64 KiB c500 的 P99 从 7.360 ms 升到 8.448 ms。16 KiB c100 的 −6.2% 只能作路径参考，因为 raw/frame 两个点都带 `client_limited`。

**推断：** 差异包含拆帧、连接级 input buffer、逐帧提交发送和发送粒度，是端到端路径成本；不能把 14%–16% 直接解释为“协议解析函数消耗了 14%–16% CPU”。11 B 的 frame 测试同样受客户端小包能力影响，不能用于协议成本结论。

## 6. 总结与后续验证方向

### 6.1 当前测试能够支持的结论

| 结论 | 证据 | 强度 |
|---|---|---|
| 16 KiB sync 的有效上沿为 250K | A2 249,994，qps_ratio 1.000；300K 失效 | 事实 |
| 64 KiB sync 的有效上沿为 70K | A2 69,997.8，qps_ratio 1.000；100K 失效 | 事实 |
| 64 KiB async 的有效上沿为 60K | A2 59,998，qps_ratio 1.000；70K 失效 | 事实 |
| 11 B 3M 不能作为服务端容量 | 客户端 5/5；服务端 223.4%/368.6% | 事实 |
| 16 KiB async 250K 暂不能确认 | A2 valid / A3 invalid，qps_ratio 1.000 / 0.799 | 待核验 |
| 16/64 KiB 高负载受 4-Sub 限制 | 18/18 proof 4/4 Sub≈100%、main=0%；15/18 strict | 强证据支持的推断 |
| 400% 只是当前配置边界 | 4 sub × 100%；未测 5/8/16 sub | 事实边界，不是绝对上限 |
| 纯 Echo 中 Async 没吞吐收益 | 相同 goodput；服务端 CPU +83–145 pp | 事实（仅本场景） |
| 11 B 热点在 syscall/epoll | memmove 0.16%，on_send 56.21%，epoll_ctl 10.93% | 采样事实 |
| 16/64 KiB 用户态 memmove 上升 | 11.99% → 25.53% self | 采样事实 |
| 连接数增加不破坏 200K goodput，但增加成本 | 50→2000：goodput 稳定；server CPU 215.8→293.4% | 事实 |
| 连接数不单调决定 P99 | c500/c1000 有 4–6.6 ms 重复尖峰 | 事实 |

### 6.2 当前实验不能回答的问题

- ReactorX 的**绝对**性能上限：没有 5/8/16 Sub、没有更多机器、没有真实网卡对照。
- 11 B 服务端容量：5E 客户端先满核，3M 只是完成量。
- Async 的 4-Sub 边界：Server Boundary 只测 sync；Async 总 CPU 包含 4 个 Worker。
- 16 KiB async 250K 的真实有效性：A2/A3 矛盾未回查。
- 真实网络/NUMA/多机表现：本轮是单机 loopback，客户端与服务端共享内存带宽和内核协议栈。
- 连接建立/关闭、短连接、accept 风暴：本轮没有 connect-churn。
- 慢业务、阻塞 I/O、compute/delay：本轮是纯 Echo；Async 的价值不能在此判断。
- 统计置信区间：正式矩阵 1 rep；连接实验/边界实验只有 3 reps，尾部仍有明显离散。
- 任何优化后的吞吐提升：没有实现优化，火焰图百分比不能换算成提升比例。

### 6.3 值得进一步验证的方向

以下均为 **[待验证]**，不是已实施方案，也不承诺收益：

1. **先回查 16 KiB / 250K / Async。** 这是当前最优先的口径问题；在结果稳定前不应把它写入容量表。建议独立重跑至少 3 次，保留完整 `client_result.json` 和服务端统计。
2. **验证拷贝路径。** 火焰图显示 64 KiB 的 `__memmove` 为 25.53% self，其中 `resize/append` 4.12%、`send_operation` 8.21%、`publish_stream` 附近 7.92%。可以分别验证接收缓冲扩容、ByteStream 发布/生命周期、发送前缀复制的 A/B 影响；必须以端到端 goodput 和 P99 判定，不能把采样占比当收益。
3. **区分 11 B 的 syscall/epoll 成本。** 11 B 的有效瓶颈在客户端；要研究服务端小包路径，需要服务端单侧能力测量或更强的客户端，而不是继续提高 5E 客户端的 offered rate。
4. **验证 Async 的真实适用场景。** 纯 Echo 已测得 Async 无吞吐收益且 CPU 更高；下一步应使用 sleep/compute/阻塞 I/O，验证 Async 是否通过隔离慢业务获得收益。
5. **验证连接规模成本。** 200K 下 50→2000 连接服务端 CPU 增加约 77.6 pp、FD 增加 1950；可进一步拆分每连接事件、缓冲、epoll 集合和 TCP 队列成本，但当前数据不支持“连接数导致吞吐下降”的说法。
6. **如果业务需要更高数据面容量，再验证 SubReactor 数量。** 当前 4-Sub 是已测配置边界；5/8/16 Sub 的线性度、内存带宽和客户端匹配都需要独立实验，不能从 4-Sub 结果外推。

## 附录 A：数据目录与可追溯性

```text
rebenchmark/data/20261213_000750/
├── campaign.json
├── throughput_latency/
│   ├── plan.json
│   ├── env.json
│   ├── results.csv          # 158 cases: 124 valid / 34 invalid
│   └── summary.json         # 注意：97/61 为旧 analyze 规则，非本报告口径
└── connscale/
    ├── plan.json
    ├── env.json
    ├── results.csv          # 60 cases: 60 valid
    └── summary.json

rebenchmark/data/20261213_120656/server_boundary/
├── plan.json
├── env.json
├── results.csv
├── cpu_results.csv          # per-thread/per-CPU 测量
├── cpu_summary.md
└── cpu_summary.json

rebenchmark/analysis/flamegraph/20261213_perf_fp/
├── summary.json
├── raw_11b_sync_2m/
├── raw_16k_sync_250k/
├── raw_64k_sync_70k/
├── frame_64k_sync_d4_50k/
└── ...
```

图表生成：

```bash
python3 rebenchmark/scripts/plot_summary_20261213.py
```

输出：`rebenchmark/docs/figures/20261213_summary/`，包含 7 张 PNG、图表输入 CSV 和 `chart_summary.json`。图表只从上述 CSV / 文档统计生成，不手工填数。

## 附录 B：有效性口径与分阶段统计

### B.1 Runner 判定

`results.csv` 的 `valid` 由 runner 生成，`valid=false` 时 `notes` 至少包含：

```text
client_returncode   # 客户端异常退出
errors              # 业务/协议错误
timeouts            # 请求超时
client_limited      # 实际发送不足、qps_ratio<0.98、或客户端背压
qps_ratio<0.98      # 目标 rate 未达到
server_rss_high     # RSS 超限
worker_queue_high   # Async Worker 队列超限
```

`client_limited` 在客户端侧的判定（源码 `client_main.cpp`）是：

```text
实际发送速率 / offered_rate < 0.98
或 非 pipeline 模式且 backpressure_ratio > 0.01
或 非 open-loop 模式且客户端 worker CPU 饱和
```

因此：**open-loop 的客户端 CPU=1.0 不自动等于 client_limited**。11 B 3M 达到目标 rate，runner 仍判 valid，但客户端已无余量；这类点必须单独标为“客户端满核完成量”。

### B.2 分阶段计数

| Phase | 总数 | valid | invalid |
|---|---:|---:|---:|
| A1 | 20 | 13 | 7 |
| A2 | 42 | 35 | 7 |
| A3 | 18 | 16 | 2 |
| B1 | 18 | 12 | 6 |
| B2 | 60 | 48 | 12 |
| **合计** | **158** | **124** | **34** |

所有 case 的 `returncode=0`、`errors=0`、`timeouts=0`。34 个 invalid 的 `client_cpu_util` 分布：

```text
>= 0.99        : 30 / 34
0.979          : A1 sync raw 16K c100
0.989          : B1 sync frame 11B c10
0.933          : B1 sync frame 16K c100
0.617          : A3 async raw 64K 70K（窗口/背压受限，qps_ratio=0.958）
```

旧 `summary.json` / `summary.md` 的 97 valid / 61 invalid 使用旧的 `client_cpu_util >= 0.90` 规则，已被 `results.csv` 的 runner 口径取代。本报告不引用 97/61 作为结论。

## 附录 C：补充实验明细

### C.1 A1 Raw ping-pong（闭环）

| Payload | Model | conns | Goodput | Planned P99 | Server CPU | Client CPU | valid |
|---|---:|---:|---:|---:|---:|---:|---|
| 11 B | sync | 100 | 758,761 | 250 µs | 305.7% | 1.000 | false（client-limited） |
| 11 B | async | 100 | 758,088 | 234 µs | 520.3% | 1.000 | false（client-limited） |
| 16 KiB | sync | 100 | 373,149 | 304 µs | 400.4% | 0.979 | false（client-limited） |
| 16 KiB | async | 100 | 317,876 | 392 µs | 537.7% | 0.836 | true |
| 16 KiB | sync | 500 | 273,617 | 1.904 ms | 400.3% | 0.853 | true |
| 16 KiB | async | 500 | 243,182 | 2.240 ms | 504.1% | 0.748 | true |
| 64 KiB | sync | 100 | 101,314 | 1.072 ms | 400.0% | 0.783 | true |
| 64 KiB | async | 100 | 87,568 | 1.472 ms | 514.3% | 0.699 | true |
| 64 KiB | sync | 500 | 69,278 | 7.360 ms | 400.2% | 0.631 | true |
| 64 KiB | async | 500 | 57,455 | 9.600 ms | 476.6% | 0.585 | true |

A1 闭环的 server CPU 已到约 400%（sync）或 400%+（async，含 Worker，最高 537.7%）；其 P99 是闭环 RTT，计划/实际基本一致。

### C.2 B1 Frame single-flight

| Payload | conns | Model | Goodput | Planned P99 | Server CPU | Client CPU | valid |
|---|---:|---|---:|---:|---:|---:|---|
| 16 KiB | 100 | sync | 350,016 | 316 µs | 400.0% | 0.933 | false（client-limited） |
| 16 KiB | 500 | sync | 231,142 | 2.272 ms | 400.5% | 0.751 | true |
| 64 KiB | 100 | sync | 85,309 | 1.264 ms | 400.4% | 0.634 | true |
| 64 KiB | 500 | sync | 59,387 | 8.448 ms | 400.6% | 0.549 | true |
| 64 KiB | 500 | async | 52,713 | 10.752 ms | 561.6% | 0.566 | true |

Frame 的 16 KiB c100 与 raw 一样落在客户端边缘；16/64 KiB 的有效对照见 §5.4。Frame 的 server CPU 约 400% 只说明该路径也到达 4-Sub 容量区，不能把 qps 差值直接换算为协议解析成本。

### C.3 B2 Frame pipeline

完整 60 行的 `results.csv` 在 `data/20261213_000750/throughput_latency/`。valid/invalid 矩阵见 §5.3；关键失效行：

| Model | Payload | Offered | depth | Goodput | qps_ratio | Server CPU | Client CPU | notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| sync | 11 B | 1M | 1 | 786,972 | 0.787 | 331.4% | 1.000 | client_limited |
| sync | 11 B | 2M | 1 | 806,952 | 0.403 | 332.3% | 1.000 | client_limited |
| async | 11 B | 2M | 4 | 1,103,589 | 0.552 | 390.6% | 1.000 | client_limited |
| sync | 64 KiB | 60K | 16 | 42,984 | 0.716 | 400.2% | 0.999 | client_limited |
| async | 64 KiB | 100K | 1 | 94,125 | 0.941 | 594.4% | 1.000 | client_limited |
| sync | 64 KiB | 100K | 1 | 96,679 | 0.967 | 400.5% | 1.000 | client_limited |

这些失效点的共同特征是客户端 CPU 1.000 或 qps_ratio<0.98，不能写成服务端上限；64 KiB 100K 同时出现 server 400–594%，说明服务端和客户端都可能已经饱和。

## 附录 D：火焰图清单与解释限制

### D.1 采集 case

| Case | 采集状态 | Goodput | Client CPU | Server CPU 中位数 | 用途 |
|---|---|---|---:|---:|---|
| `raw_11b_sync_2m` | 有效，但客户端满核 | 1,999,937 | 5.000 | 281.1% | 11 B syscall 路径 |
| `raw_11b_async_2m` | 采样有效，但客户端满核 | 1,999,890 | 4.997 | 393.2% | 11 B async 路径 |
| `raw_16k_sync_250k` | 有效 | 249,978 | 3.781 | 278.7% | 16 KiB 服务端热点 |
| `raw_16k_async_250k` | 客户端受限 | 198,842 | 4.994 | 507.2% | 仅路径观察 |
| `raw_64k_sync_70k` | 有效 | 69,997 | 2.715 | 299.1% | 64 KiB 服务端热点 |
| `raw_64k_async_70k` | 客户端受限 | 49,108 | 4.994 | 508.7% | 仅路径观察 |
| `frame_64k_sync_d4_50k` | 有效 | 49,996.7 | 1.795 | 226.8% | frame 路径 |
| `frame_64k_async_d4_60k` | 有效 | 59,997.8 | 2.116 | 345.5% | frame async 路径 |

火焰图数据目录：`rebenchmark/analysis/flamegraph/20261213_perf_fp/`。`raw_11b_sync_2m` 首次在 19000 端口因 bind 失败，22:53–22:54 在 19100 端口补采成功；补采 `qps_ratio=1.000`、errors/timeouts=0。

### D.2 统计与限制

- `perf record -F 199 -g --call-graph fp`，采样窗口约 18 s；服务端和客户端分开采样。
- 百分比按 `perf` period（cycles）加权，不是简单样本数；sync/frame 的 folded 总权重与 perf period 一致。
- async 的 folded 总权重只有 perf period 的 75%–85%，因此 async 百分比只用于判断路径形状，不用于与 sync/frame 做精确数值比较。
- `on_read`、`on_send`、`__libc_read`、`__libc_send`、`publish_stream`、`send_operation`、`entry_SYSCALL_64` 为 inclusive，存在调用树包含关系，不能相加。
- `__memmove`、`_copy_to_iter`、`_copy_from_iter` 为 self；它们是采样权重，不是可直接换算的 CPU 时间或吞吐提升。
- `~ByteStream` 回栈、`_M_valid`、variant 析构等深层栈存在内联/回栈噪声；`publish_stream` 7.92% 不能精确解释为“按值拷贝字节数”。
- 火焰图不反映内存延迟、锁等待、内核队列和网络排队；它只能回答“采样时 CPU 花在哪些栈上”，不能单独证明瓶颈。
- 11 B 采样点为 2M，不是 3M 正式点；其客户端已满核，只能看路径，不能推服务端容量。

## 附录 E：复现入口

本轮报告是对既有数据的重写与分析，没有重新执行性能测试，也没有修改 ReactorX 框架。

正式矩阵（数据 `20261213_000750`）：

```bash
# 具体参数见 rebenchmark/data/20261213_000750/campaign.json
sudo python3 rebenchmark/scripts/run_experiments.py \
  --reps 1 --a2-reps 1 --a3-reps 1 \
  --formal-port 17600 --conn-port 17800
```

连接数实验：

```bash
sudo python3 rebenchmark/scripts/run_connscale.py \
  --rates 50000,100000,150000,200000 \
  --conns 50,100,500,1000,2000 \
  --depth 32 --reps 3 \
  --warmup 10 --duration 30
```

Server Boundary：

```bash
sudo python3 rebenchmark/scripts/run_server_boundary.py \
  --reps 3 --warmup 10 --duration 30 \
  --monitor-interval 1 --monitor-cpu 10 --port 18000
```

火焰图：

```bash
sudo python3 rebenchmark/scripts/collect_flamegraph.py \
  --out rebenchmark/analysis/flamegraph/20261213_perf_fp
```

相关方法文档：

```text
rebenchmark/docs/03_detailed_test_plan.md        # 测试目标、指标与阶段
rebenchmark/docs/09_5e_ht_final_plan.md          # 5E 客户端与 HT-free 绑核
rebenchmark/docs/11_test_execution_guide.md      # 构建、锁频与执行
rebenchmark/docs/12_connection_scaling.md        # 连接数实验设计
rebenchmark/docs/13_formal_matrix_analysis_20261213.md
rebenchmark/docs/14_server_bottleneck_proof.md
rebenchmark/docs/16_flamegraph_baseline.md
```

## 附录 F：结论表述边界

本报告将以下说法视为不成立：

- “ReactorX 最大只能到 16/64 KiB 的某个 QPS”：本报告只测了当前 4-Sub 配置；没有 5/8/16 Sub 对照。
- “11 B 3M 是服务端能力”：客户端 5/5 核，服务端 CPU 未到 4-Sub 边界。
- “Async 比 Sync 吞吐更高”：纯 Echo 的相同 offered 下 goodput 相同，Async CPU 更高。
- “火焰图中 `__memmove` 25.53%，所以优化后能提升 25.53%”：采样占比不能直接换算成吞吐收益。
- “连接数增加导致延迟升高”：200K 下 c500/c1000 有尖峰，但 c2000 在本轮 3 次重复中稳定；需要更多重复才能判断趋势。
- “16 KiB/250K/Async 已经确定有效/无效”：A2 与 A3 冲突，待回查原始记录；本报告只将其列为 pending。
- “400% 是框架绝对上限”：它只是当前 `1 main + 4 sub`、当前绑核、当前客户端和 loopback 下的测量边界。
