# ReactorX 纯 TCP 性能测试与瓶颈分析报告

> 测试批次：`20261213_000750`、`20261213_120656`
> 被测对象：ReactorX `1 MainReactor + 4 SubReactor`，Sync / Async，Raw / Fixed-frame，纯 TCP Echo
> 数据依据：原始 `results.csv`、实验计划、环境快照、火焰图统计和现有分析文档
> 重写说明：本版不重新执行测试，也不修改框架代码；所有数据仍来自上述批次。

## 摘要

本报告分析 ReactorX 在当前测试环境下的纯 TCP Echo 性能。测试使用 `1 MainReactor + 4 SubReactor`：MainReactor 只负责接收新连接并分发，SubReactor 负责已建立连接的数据收发；Sync 模式直接在 SubReactor 线程执行业务回调，Async 模式把业务任务投递到 4 个 Worker，完成后把结果交回 SubReactor。测试不包含 HTTP、数据库、sleep、compute 或阻塞 I/O，因此它观察的是框架自身的网络收发、事件调度、数据搬运和跨线程通信成本，而不是完整业务服务的性能。

如果把本轮结果压缩成一句话：**小包场景首先暴露的是客户端和每请求固定开销，16 KiB / 64 KiB 场景才逐步把服务端的 4 个 SubReactor 推到容量边界；当前 400% 左右的进程 CPU 对应这 4 个 SubReactor 各约 100%，但这是当前配置的边界，不是 ReactorX 的绝对上限。**

具体而言，11 B raw-open 能完成 3M QPS，但客户端 5 个 E 核已经全部满核，服务端 CPU 只有 223.4%（sync）/368.6%（async），所以 3M 只能说明“客户端满核时仍完成了这个负载”，不能说明服务端还能处理更多。16 KiB sync 的有效测试上沿是 250K（服务端 294.5%，客户端 0.677）；64 KiB sync 的有效上沿是 70K（服务端 298.8%，客户端 0.531）；64 KiB async 的有效上沿是 60K。到 16 KiB 300K、64 KiB 100K 等点，服务端接近 400%，客户端也接近或达到 1.0，已经无法把失效单独归因于服务端容量。

服务端瓶颈的证据不是单一的总 CPU 数字。补充的 Server Boundary 实验在 18 个 sync proof case 中同时观察到 4 个 SubReactor 各约 100%、MainReactor 约 0%，服务端总 CPU 约 400.3–400.5%；其中 15/18 满足更严格的“客户端 CPU < 0.85”条件，剩余 3 个只是客户端 CPU 0.858–0.864，略高于预设阈值，SubReactor 仍然是 4/4 饱和。这个证明只覆盖 sync，不能直接外推到 Async，因为 Async 的总 CPU 还包含 4 个 Worker。

火焰图进一步解释了这些线程在忙什么：11 B 的主要形状是系统调用、epoll 和网络栈，`__memmove` self 只有 0.16%；16 KiB / 64 KiB 则出现明显的用户态内存复制，`__memmove` self 从 11.99% 升到 25.53%，且复制同时分布在接收、发送和 ByteStream 发布路径上。火焰图是采样权重，不是优化后的吞吐收益预测；它回答“CPU 采样集中在哪些调用栈”，不能单独证明瓶颈。

报告还必须保留一个未解问题：**16 KiB / 250K / Async 在 A2 与 A3 两个阶段的有效性判定互相矛盾**。A2 记录为 valid、qps_ratio=1.000；A3 记录为 invalid、qps_ratio=0.799。两行配置相同，只是 phase 不同。本报告不挑选其中一个作为结论，也不把它计入已确认的稳定上限；在回查原始运行记录并独立复跑之前，它保持 `pending`。

> 下文按“为什么测 → 怎么测 → 观察到什么 → 如何解释 → 能支持什么结论”的顺序展开。图表和表格用于提供证据，正文负责解释技术逻辑。

## 1. 为什么需要进行这轮性能测试

### 1.1 ReactorX 的数据面结构

ReactorX 采用 Main-Reactor / Sub-Reactor 结构。当前配置可以概括为：

```text
1 MainReactor + 4 SubReactor
MainReactor：accept 新连接，并 round-robin 分发给 SubReactor
SubReactor：已建立连接的数据面，负责读写事件和连接状态
Sync：业务回调直接在 SubReactor 线程执行
Async：业务任务投递到 4 个 Worker，结果再投回 SubReactor
```

这个结构决定了本轮测试需要区分两件事：**连接建立阶段**和**长连接稳态数据面**。连接建立时 MainReactor 参与 accept 和分发；连接建立后，MainReactor 不再位于该连接的数据路径上。因此，在长连接稳态测试中，服务端进程 CPU 主要由 4 个 SubReactor 构成；Async 场景下还会额外包含 4 个 Worker。后文的服务端瓶颈分析，尤其是 400% 的解释，都建立在这个结构上。

测试业务是 Raw TCP Echo 和固定长度帧 Echo。Echo 的含义是：服务端收到数据后，把同样的数据回写。它不包含业务计算，也不模拟数据库或阻塞服务，所以很适合观察框架本身。它的局限也同样明显：Echo 没有慢业务，不能据此判断 Async 在真实业务中的价值；Echo 是最短路径，不能代表 HTTP 解析、序列化或磁盘 I/O 的成本。

本轮希望回答六个问题：

1. 当前框架在不同数据规模下能达到什么性能？
2. 客户端和服务端分别在什么条件下成为瓶颈？
3. Sync 和 Async 在纯 Echo 场景下有什么区别？
4. 连接数增加会产生什么影响？
5. 当前服务端的主要性能瓶颈在哪里？
6. 火焰图能否解释这些性能现象？

这些问题不是彼此独立的。比如，QPS 很高的 11 B 结果可能只是客户端先满核；服务端 CPU 接近 400% 也可能只是进程总 CPU 的巧合；连接数增加可能只增加管理成本而不降低吞吐；火焰图的热点也可能只是采样噪声。报告后续的每个实验，都是为了排除其中一种解释。

### 1.2 测试环境与结论边界

| 项目 | 配置 |
|---|---|
| 主机 | `Guanlin`，`i7-13650HX`，6 个 P 核 + 8 个 E 核，20 个逻辑 CPU |
| 内核 | `7.0.0-34-generic` |
| 服务端 MainReactor | P0 |
| 服务端 SubReactor | P2、P4、P6、P8 |
| Async Worker | P11、E13、E14、E15 |
| 客户端 | 5E 单进程：E12、E16、E17、E18、E19；client main = E12 |
| 网络 | 单机 loopback |
| 调频 | `governor=performance`、`no_turbo=0` |
| 构建 | 正式测试为 Release；火焰图版本额外带 `-g -fno-omit-frame-pointer` |

环境快照中的 `scaling_cur_freq` 只是采样时刻的值，不是整个测量窗口的平均频率；本报告不据此做频率结论。

这些配置对结论有两个重要影响。

第一，**客户端不是无限强的负载发生器**。客户端只有 5 个 E 核，client main 和 worker0 还共用 E12。客户端总 CPU 用 `client_cpu_util` 表示，1.000 表示 5 个 worker 平均达到 1 个逻辑核，也就是 5/5 核；它不是“还剩 20%”的意思。11 B 3M、16 KiB 300K、64 KiB 100K 等点都出现了客户端接近或达到 1.000 的情况，因此这些点的 goodput 不能直接当作服务端容量上限。

第二，**单机 loopback 让服务端和客户端共享内核协议栈和内存带宽**。本报告能观察到系统调用、epoll、内核/用户拷贝和用户态拷贝，但不能把结果直接外推到真实网卡、NUMA 或多机环境。单机 loopback 也意味着没有物理网卡的中断和 DMA 成本；真实网络中这些成本会改变绝对数字和热点比例。

因此，本报告的结论都属于“当前 `1 Main + 4 Sub`、当前绑核、5E 客户端、loopback”的测量范围，而不是 ReactorX 的绝对性能上限。

## 2. 测试方法与指标：怎样避免把数字读错

### 2.1 为什么需要四种测试模型

同一个服务端，在不同客户端模型下会暴露不同的瓶颈。只用一种模型，很容易把“客户端发不出去”误读成“服务端只能做到这里”。

**Ping-Pong（闭环）**：客户端发一个请求，等响应回来后再发下一个。它描述的是单连接或少量连接下的请求响应能力，适合观察往返延迟和连接调度。缺点是没有固定 offered rate，客户端本身的速度会限制结果，因此更适合比较 Sync/Async 或 Raw/Frame 的路径差异，不适合单独拿来画“服务端最大吞吐”。

**Open-loop（开环）**：客户端按预设速率持续发起请求，不等待前一个完成。它回答的是“在固定输入负载下，服务端能完成多少”。本报告的 A2/A3 主要使用这种模型。Open-loop 的关键是 `offered_rate`：客户端希望每秒发起多少请求；实际完成多少由 `goodput_qps` 表示。如果客户端发不到目标速率，`qps_ratio` 会下降，runner 可能标记 `client_limited`，这时不能用该点描述服务端上限。

**Frame Pipeline**：客户端在固定长度帧协议上维持一定数量的在途请求（`depth`）。它用于回答“增加在途请求能否填满 RTT 等待，提升有效完成量”。在途窗口可以掩盖一部分往返等待，但也会带来客户端队列、服务端排队和背压，因此不是越大越好。

**Raw TCP 与 Fixed-frame**：Raw 直接处理 TCP 字节流；Fixed-frame 在字节流上增加固定长度帧的边界和拆帧处理。两者对照用于观察“帧路径的端到端成本”，但两者不是同一个函数的微基准，差异包含拆帧、输入缓冲、逐帧提交和发送粒度，不能直接等同于“解析函数消耗了多少 CPU”。

正式矩阵的 phase 设计如下：

| Phase | case 数 | 负载模型 | 它主要回答的问题 |
|---|---:|---|---|
| A1 | 20 | Raw ping-pong | 闭环请求响应能力；连接数变化对 Raw 路径的影响 |
| A2 | 42 | Raw open-loop saturation | 固定 offered rate 下的完成量与失效边界 |
| A3 | 18 | Raw open-loop SLO 点 | 较低 offered rate 下的延迟与有效点 |
| B1 | 18 | Frame single-flight | Fixed-frame 闭环路径与 Raw ping-pong 的对照 |
| B2 | 60 | Frame pipeline | 在途深度对 frame 路径有效吞吐的影响 |
| 合计 | **158** |  | **124 valid / 34 invalid** |

另有连接数实验 60 个 case（60/60 valid），以及 Server Boundary 补充实验 27 个 case（25 valid / 2 invalid）。连接数和边界实验各做 3 次重复；正式矩阵的每个 case 为 1 次。每点 warmup 10 s、测量 30 s。正式矩阵只有 1 rep，这一点会影响对尾延迟和偶发失效的解释，后文会在相应位置说明。

A2/A3 的 open-loop 连接数固定为 200，但 depth 按 payload 调整：11 B 使用 depth64，16 KiB 使用 depth32，64 KiB 使用 depth8。这样连接数保持一致，但总在途窗口仍随 depth 变化；因此把 64 KiB 的 QPS 直接和 11 B 比较时，会混入“每请求字节数”和“每连接在途窗口”两个差异。正文主要比较 16/64 KiB 的字节吞吐，并把 11 B 单列为小包场景。

### 2.2 指标的含义，以及为什么不能只看 QPS

| 指标 | 含义 | 为什么需要它 |
|---|---|---|
| `offered_rate` | 客户端计划每秒发起的请求数 | 区分“系统只能做这么多”和“客户端只想发这么多” |
| `goodput_qps` | 单位时间内完整完成回显的请求数 | 衡量实际完成量，而不是客户端尝试量 |
| `qps_ratio` | `goodput_qps / offered_rate` | 判断目标负载是否完成；小于 0.98 通常表示客户端或系统无法维持目标 |
| `lat_planned_p99_us` | 从“计划发送”到“完整回显”的 P99 | 本文正文优先使用的延迟口径；包含客户端调度滞后 |
| `lat_actual_p99_us` | 从“实际开始发送”到“完整回显”的 P99 | 用于识别客户端 lag；不能替代 planned P99 作为正式延迟 |
| `client_cpu_util` | 5 个客户端 worker 的平均 CPU 归一化值 | 判断客户端是否是瓶颈；1.000 表示 5/5 核 |
| `server_cpu_pct` | 服务端进程 CPU 百分比 | 判断服务端总体忙碌程度；100% = 一个逻辑核 |
| `valid` | runner 对目标负载完成情况、错误、超时、客户端限制的综合判定 | 决定一个点能否进入容量结论 |

这里最容易误读的是两个 CPU 指标。

`server_cpu_pct=400%` 不是“服务器总 CPU 的 400%”，而是进程使用了约 4 个逻辑核。本机有 20 个逻辑 CPU，400% 只相当于整机的约 20%。当前 sync 数据面只有 4 个 SubReactor，因此 400% 与“4 个 SubReactor 各约 100%”相容。但“相容”不等于“证明”：进程总 CPU 可能来自 main、Worker、不均匀的 SubReactor，或者测量窗口的统计误差。要证明 4 个 SubReactor 都饱和，必须看每线程/每 CPU 的数据，这就是第 5 节 Server Boundary 实验存在的原因。

`client_cpu_util=1.000` 也不是“客户端还有余量”。它表示 5 个 worker 平均已经达到 5/5 核。Open-loop 下，客户端 CPU=1.000 不一定自动等于 `client_limited`：如果它仍然完成了目标 rate，runner 可以判 valid；但这种 valid 只说明“完成了这个负载”，不能说明客户端还能继续加压。11 B 3M 正是这种情况，后文会单独解释。

延迟也不能只取一个平均值。P99 是尾部延迟，反映少数请求是否被排队或调度拖慢。`planned P99` 从客户端计划发送时刻开始计时，因此会把客户端自己没有按时发出的时间算进去；`actual P99` 从实际开始发送时刻开始，能把客户端 lag 排除，但它不包含“客户端没有按计划发”的一部分真实等待。过载点上 `planned P99≈1.016 s` 往往主要是客户端调度落后，不能当作服务端 P99；这类点已经 invalid，不能用它描述服务端延迟。

本报告使用候选 SLO **P99 ≤ 5 ms**，只检查 valid 点；invalid 点的 planned/actual P99 只用于诊断，不用于 SLO 结论。A3 的 valid 点 planned P99 最高为 2.848 ms（16 KiB / 150K / async），所以本轮没有找到 5 ms 边界，而不是“5 ms 内一定安全”。

### 2.3 有效性判定：invalid 不等于服务端失败

`results.csv` 的 `valid` 由 runner 生成。`valid=false` 时，`notes` 至少包含以下之一：

```text
client_returncode   # 客户端异常退出
errors              # 业务/协议错误
timeouts            # 请求超时
client_limited      # 实际发送不足、qps_ratio<0.98、或客户端背压
qps_ratio<0.98      # 目标 rate 未达到
server_rss_high     # RSS 超限
worker_queue_high   # Async Worker 队列超限
```

本轮 158 个正式 case 中，124 valid / 34 invalid；34 个 invalid 全部包含 `client_limited`，且所有 case 的 `returncode=0`、`errors=0`、`timeouts=0`。也就是说，invalid 的来源是客户端无法维持目标负载，而不是服务端崩溃或业务错误。30/34 的 invalid 点客户端 CPU ≥0.99；其余 4 个是 A1 16K c100（0.979）、B1 frame 11B c10（0.989）、B1 frame 16K c100（0.933）、A3 async 64K 70K（0.617，窗口/背压受限）。即便如此，**invalid 也不是“服务端没有饱和”的同义词**：在 16K 300K、64K 100K 等点，服务端也同时接近 400%，只是客户端的 `client_limited` 先被 runner 标记，不能反过来当服务端容量点。

`summary.json` / `summary.md` 中仍能看到 97 valid / 61 invalid。这是旧 `analyze.py` 用 `client_cpu_util >= 0.90` 覆盖后的结果；本报告统一使用 `results.csv` 的 runner 字段，即 **124 / 34**。旧口径只在附录 B 解释，不参与正文结论。

下图展示 158 个 case 的 valid/invalid 分布和 invalid 的客户端 CPU 分布。它说明“失败几乎都发生在客户端接近满核时”，但不说明失败点的服务端没有压力。

![Case validity](figures/20261213_summary/01_validity.png)

> 图注：158 个吞吐/延迟 case 的有效性分布。invalid 集中在客户端 CPU 高值区；这是分类结果，不是服务端容量证明。

### 2.4 测试顺序与结果之间的关系

正式矩阵和补充实验不是同一批运行。A1/A2/A3/B1/B2 来自 `20261213_000750`；Server Boundary 来自 `20261213_120656`；火焰图来自 `20261213_perf_fp`。因此：

- A2/A3 用来寻找 offered-rate 边界和延迟点；
- Server Boundary 只在 sync 的少量 proof/control 点上做每线程证明；
- Flamegraph 用较短的 perf 窗口观察热点形状，不把其 QPS 当作正式吞吐。

三者不能混成一个“总实验”，也不能用火焰图的短窗口去修正 A2/A3 的有效性。报告的每个结论都会注明它来自哪一组证据。

## 3. 不同 Payload 下的性能：QPS 不是唯一的“快慢”

### 3.1 为什么选择 11 B、16 KiB 和 64 KiB

Payload 大小不是随意选的。它决定了每次请求中“固定开销”和“按字节计费的成本”各占多大比例：

- **11 B** 接近“只有请求头和极短数据”的场景。单次请求的数据很小，系统调用、epoll 事件、连接调度、回调分发等每请求固定成本更容易成为主导。它适合观察框架在大量小请求下的调度能力，但也很容易先把客户端压满。
- **16 KiB** 代表中等大小的 RPC/消息块。它既需要每请求的事件和系统调用，也开始产生明显的内存复制和数据搬运。它通常能同时暴露“每请求成本”和“每字节成本”。
- **64 KiB** 代表较大的数据块。单次请求的字节数更大，用户态/内核态拷贝、缓存压力和内存带宽更容易显现；QPS 会自然下降，但字节吞吐量未必下降。

如果只测一个 Payload，就无法判断 QPS 的变化是“请求处理变慢”还是“每个请求变大了”。因此本轮同时看 QPS、`payload × goodput` 的字节吞吐、CPU 和延迟。后文的解释都遵循这个原则：**QPS 描述请求数，字节吞吐描述数据量，两者不能互相替代。**

### 3.2 11 B：3M QPS 是客户端完成量，不是服务端容量

11 B raw-open 的正式结果中，sync 在 3M offered 下完成 2,999,883 QPS，async 完成 2,999,845 QPS；P99 分别约 1.024 ms 和 1.136 ms。单看 QPS，这是一个很醒目的数字。但同一组数据还有两个关键条件：

| 点 | Goodput | P99 | Server CPU | Client CPU | 解释 |
|---|---:|---:|---:|---:|---|
| 11 B sync 3M | 2,999,883 | 1.024 ms | 223.4% | 1.000 | 客户端 5/5 核；不是服务端上限 |
| 11 B async 3M | 2,999,845 | 1.136 ms | 368.6% | 1.000 | 客户端先满；Async 还包含 Worker 成本 |

客户端 `client_cpu_util=1.000` 表示 5 个 E 核已经全部投入，其中 client main 还与 worker0 共用 E12。服务端 CPU 只有 223.4%（sync）/368.6%（async），没有达到 4 个 SubReactor 的约 400% 总容量。因此，3M 的正确表述是：**在客户端满核的条件下，系统仍完成了 3M 个 11 B 请求**；它不能证明服务端还能接受更高的 offered rate，也不能和 16/64 KiB 的 QPS 直接比较“谁更强”。

从字节吞吐看，3M × 11 B ≈ 33 MB/s（单向，按 payload 粗算）；Echo 回写后约 66 MB/s。这个数字远低于 16/64 KiB 点的数 GB/s，但 QPS 却高得多。原因不是 11 B 的“网络效率更高”，而是每个请求只有 11 B，系统主要在处理大量小请求的固定成本，而不是搬运大量数据。客户端 5 个 E 核先被这些固定成本耗尽，所以这组数据描述的是客户端负载生成能力，不是服务端数据面容量。

![Raw open-loop throughput](figures/20261213_summary/02_raw_goodput_vs_offered.png)

> 图注：A2 raw open-loop 的 goodput 与 offered rate。红叉为 invalid；11 B 的 sync/async 曲线在 K-QPS 分辨率下几乎重合。曲线到达 3M 不代表服务端还有余量，因为客户端已经满核。

### 3.3 16 KiB 和 64 KiB：QPS 下降，字节吞吐接近

16/64 KiB 的代表性有效点如下。这里的“有效”只表示目标 offered rate 完成，不表示服务端已经到极限。

| 场景 | Goodput | Planned P99 | Server CPU | Client CPU | 证据意义 |
|---|---:|---:|---:|---:|---|
| 16 KiB sync 250K | 249,994 | 1.328 ms | 294.5% | 0.677 | 16K sync 的有效上沿 |
| 16 KiB async 200K | 199,979 | 2.624 ms | 342.9% | 0.635 | 已确认的 16K async A3 点 |
| 64 KiB sync 70K | 69,997.8 | 0.624 ms | 298.8% | 0.531 | 64K sync 的有效上沿 |
| 64 KiB async 60K | 59,998 | 0.640 ms | 345.2% | 0.455 | 64K async 的有效点 |

把 QPS 乘以 payload，可以得到表中的单向 payload 吞吐（不含协议头、内核开销；Echo 实际搬运约为两倍）：

| 场景 | QPS | 单向 payload 吞吐 | Echo 近似搬运量 | Server CPU |
|---|---:|---:|---:|---:|
| 11 B sync 3M | 3.0M | ≈33 MB/s | ≈66 MB/s | 223.4% |
| 16 KiB sync 250K | 250K | ≈4.10 GB/s | ≈8.19 GB/s | 294.5% |
| 64 KiB sync 70K | 70K | ≈4.59 GB/s | ≈9.18 GB/s | 298.8% |

这张表解释了一个容易被 QPS 掩盖的现象：64 KiB 的 QPS 只有 16 KiB 的约 28%，但单向字节吞吐反而略高。**QPS 下降的主要原因是每个请求变大了，而不是“64 KiB 路径一定比 16 KiB 慢四倍”。** 16/64 KiB 的字节吞吐处在同一量级，而服务端 CPU 都在约 295–300%，这与“每字节数据搬运成本逐渐成为主要成本”的预期一致。它是一个合理推断，不是严格的线性模型：协议头、缓冲管理、cache 行为和内核队列都会影响结果，不能仅凭这两个点就断言“成本完全按字节线性增长”。

服务端 CPU 约 300% 在当前 4-Sub 配置下意味着什么？100% 是一个逻辑核，400% 才是 4 个 SubReactor 各约 100%。因此 294.5% 约等于 2.95 个核的总量，平均到 4 个 SubReactor 约为 74%；它说明系统已经用掉了大部分 4-Sub 容量，但仍低于 400% 的总边界。这里不能把它解释成“还剩 25% 的吞吐”，因为 CPU 利用率不是线性可售容量：连接分布、排队、尾部延迟和每连接窗口都会让系统在达到 400% 之前先出现失效。实际能支持的是：**250K/70K 是当前测试点中的有效上沿，不是理论极限；再往上一个测试档位就进入客户端或服务端同时受限的区域。**

这也解释了为什么需要同时看 goodput、字节吞吐、CPU 和延迟：如果只看 QPS，会误以为 64 KiB “性能掉了四倍”；如果只看 CPU，会误以为 300% 以下一定还有等比例余量；如果只看延迟，又可能把客户端的 planned lag 错当成服务端响应时间。三种指标必须一起读。

### 3.4 失效点：为什么 16K 300K 和 64K 100K 不能当作服务端容量

再往上加 offered rate，系统进入另一种状态：

| Payload / Model | Offered | Goodput | qps_ratio | Planned P99 | Server CPU | Client CPU | 结论 |
|---|---:|---:|---:|---:|---:|---:|---|
| 16 KiB sync | 300K | 211,502 | 0.705 | 1.016 s | 400.1% | 0.999 | client-limited |
| 16 KiB async | 300K | 205,673 | 0.686 | 1.016 s | 507.5% | 1.000 | client-limited |
| 64 KiB sync | 100K | 55,308 | 0.553 | 1.016 s | 400.3% | 1.000 | client-limited |
| 64 KiB async | 100K | 50,972 | 0.510 | 1.016 s | 505.3% | 1.000 | client-limited |

这些点的 `planned P99≈1.016 s` 不能直接当作服务端 P99。它主要来自客户端调度 lag：客户端没有按计划把请求发出去，计划时刻到实际发送之间的时间也计入了 planned 延迟。`actual P99` 约为 29–57 ms，仍然不适合作为服务端延迟结论，因为这些 case 已经 invalid。它们能说明的是：**目标负载已经超出当前客户端/服务端组合的可持续范围，系统开始积压；不能说明服务端单独能处理多少。**

另外，64 KiB / 70K / async 在两个阶段都不稳定：A2 为 goodput 50,117、qps_ratio 0.716、server 507.3%、client 0.999；A3 为 goodput 67,035.7、qps_ratio 0.958、server 507.6%、client 0.617。两行都是 invalid，且数据差异很大，说明这个档位接近当前客户端/服务端组合的边界；不能把 A3 的 0.958 当成“70K async 有效”，也不能把 A2 的 0.716 当成服务端容量。

注意 16K 300K 和 64K 100K 同时出现服务端接近 400% 与客户端接近 1.000。它们既可能是“服务端先饱和，客户端随后被反压”，也可能是“客户端先发不出去，服务端没有被充分加压”。本轮没有在这一点上做单侧隔离，因此只能确认 `client_limited`，不能把服务端 400% 当作独立的容量点。这也是后文需要 Server Boundary 和 64K c100→c500 证据的原因。

![Server and client CPU](figures/20261213_summary/03_raw_cpu_vs_offered.png)

> 图注：A2 各 payload 的服务端与客户端 CPU。虚线分别为 400% 和 0.90；红叉为 invalid。服务端接近 400% 时客户端也往往接近 1.0，说明这些失效点不能简单归因于单侧。

**当前可以支持的边界：**

- 16 KiB sync：250K 完成，300K 失效；有效上沿为 **250K**。
- 64 KiB sync：70K 完成，100K 失效；有效上沿为 **70K**。
- 64 KiB async：60K 完成，70K 失效；有效上沿为 **60K**。
- 16 KiB async：200K 完成；250K 的 A2/A3 判定冲突，暂不作为已确认上沿。

这些“上沿”都是测试点意义上的上沿，不是硬 cliff。控制实验中 16 KiB 250K 和 64 KiB 70K 都出现 2/3 valid（另一次 rep 进入服务端约 400%、客户端 1.0），说明它们已经接近边界，不能当成“低负载基准”反复引用。

### 3.5 必须保留的矛盾：16 KiB / 250K / Async

16 KiB / 250K / Async 不能用一个简单的“有效”或“无效”覆盖。原始 CSV 中有两行配置相同、phase 不同的记录：

| Phase | Case | Goodput | qps_ratio | Planned P99 | Server CPU | Client CPU | client_limited | valid |
|---|---|---|---:|---:|---:|---:|---|---|
| A2 | `a2_raw_saturation_async_16k_c200_d32_r250k_rep1` | 249,975.888 | 1.000 | 2.496 ms | 419.9% | 0.792 | false | **true** |
| A3 | `a3_raw_slo_async_16k_c200_d32_r250k_rep1` | 199,782.024 | 0.799 | 1.016 s | 512.6% | 0.999 | true | **false** |

两行的 payload、model、conns=200、workers=5、depth=32、offered=250K 相同。A2 认为客户端完成了目标 rate，A3 认为客户端受限、只完成 79.9%。A2 的服务端 CPU 419.9% 也高于 4 个 SubReactor 的 400%，但这是 Async 总 CPU（还包含 Worker），不能据此说“4-Sub 已满”；A3 的 512.6% 同样不能。

这与上一版总结中的 Q1/Q2 差异对应：Q1 的“最高有效点”表引用了 A2 的 valid 记录，Q2 又引用了 A3 的 `qps_ratio=0.799` invalid 结果。本版不覆盖任何一方的原始记录，而是把两行并列展示并标记为 pending。

为什么不能直接选一个？

- 如果选 A2，会把一次 valid 记录当作稳定上沿，但 A3 的 invalid 也在同一配置下出现；
- 如果选 A3，会把一次 invalid 当作服务端容量上限，但 A2 确实完成了 250K；
- 两行都不是明显的业务错误或崩溃，不能靠“多数票”解决。

因此本报告将它标为 **pending**。处理方式是：

1. 同时保留两行，不修改原始 CSV 的 valid 字段；
2. 在核验前不把 16K/250K/Async 计入已确认稳定上限；
3. 16K/200K/Async 是 A3 中已确认的 valid 点，可以作为当前可用的替代边界；
4. Server Boundary 的 16K 250K 控制点也只有 2/3 reps valid（其中一次进入 400%/客户端 1.0），说明该档位确实接近边界，但**只能支持“需要回查”，不能解释矛盾的原因**；
5. 回查两行对应的 `plan.json`、`env.json`、`server.log`、`client_result.json`、完整 30 s 样本和重复次数，确认是否同一构建、同一锁频状态、同一端口清理状态，并在相同条件下独立重跑至少 3 次。

这不是一个可以靠“取平均”或“选更好看的结果”解决的数据问题。它目前是一个有效性口径/运行稳定性的问题，必须先修好证据，再谈容量。

## 4. 连接数扩展性：吞吐稳定，不等于成本不变

### 4.1 为什么连接数需要单独测

网络框架不仅要搬运数据，还要管理连接、fd、epoll 注册、socket 状态、发送/接收缓冲区和连接对象。连接数增加时，即使总 offered rate 不变，也可能出现额外成本：事件集合更大、每连接状态更多、缓存局部性更差、内核队列更多。吞吐可能暂时不变，但 CPU、内存、fd 和尾延迟会先变化。

因此本实验固定 16 KiB、sync、raw-open、depth=32，offered rate 覆盖 50K/100K/150K/200K，连接数覆盖 50、100、500、1000、2000，每点 3 reps，完整矩阵为 4 × 5 × 3 = 60 case。正文重点展示 200K 这一档，因为它最接近服务端边界且仍保持 60/60 valid；其余 rate 的完整记录在 `connscale/results.csv`。

选择 200K 而不是 300K，是因为 300K 已进入服务端过载区；不选 5000，是因为 5000@200K 时客户端先受限，测到的会是客户端瓶颈。50 是最低连接数，因为 `depth=32` 时 50 个连接提供约 1600 个在途请求，低于这个窗口可能在 250K 下先被客户端窗口限制；最终矩阵选择最高 200K，是为了让总负载仍处于服务端可承受范围。

注意，这个实验只覆盖 **16 KiB / sync / raw-open** 一个组合。它不能直接推广到 64 KiB、Async 或 frame 路径；这些组合的连接成本可能不同。

### 4.2 固定 200K 时观察到了什么

![Connection scaling at 200K](figures/20261213_summary/04_connscale_200k.png)

> 图注：200K offered 下，50–2000 连接的 goodput 中位数与 planned P99；右图散点为 3 次重复。P99 使用 planned 口径。

| 连接数 | Goodput 中位数 | qps_ratio | Planned P99 中位数 | P99 重复范围 | Server CPU 中位数 | Client CPU 中位数 | Server FD | TCP tx queue 最大 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 50 | 199,987.8 | 1.000 | 1.744 ms | 1.712–1.744 ms | 215.8% | 0.464 | 66 | 1,104 KiB |
| 100 | 199,991.1 | 1.000 | 1.952 ms | 1.952 ms | 211.2% | 0.516 | 116 | 3,696 KiB |
| 500 | 199,991.0 | 1.000 | 2.528 ms | 0.136–4.032 ms | 271.3% | 0.666 | 516 | 8,176 KiB |
| 1000 | 199,983.1 | 1.000 | 0.154 ms | 0.128–6.592 ms | 288.9% | 0.775 | 1,016 | 15,968 KiB |
| 2000 | 199,964.0 | 1.000 | 0.140 ms | 0.138–0.148 ms | 293.4% | 0.779 | 2,016 | 31,952 KiB |

先看吞吐：从 50 到 2000，goodput 始终在 199.96K–199.99K，`qps_ratio=1.000`。这说明在 200K 这个固定输入速率下，连接数本身没有把系统推过容量边界。**“吞吐维持”不等于“连接数没有成本”**：服务端 CPU 从 215.8% 升到 293.4%，总体增加约 77.6 个百分点；客户端从 0.464 升到 0.779；FD 从 66 增到 2016；TCP tx queue 最大值从 1,104 KiB 增到 31,952 KiB。连接管理、事件集合、socket 缓冲和队列确实在变重，只是这个 200K 负载还没有把这些成本转化为 goodput 损失。

服务端 CPU 并不是单调上升的：50→100 从 215.8% 降到 211.2%，之后到 500/1000/2000 才升到 271.3%/288.9%/293.4%。这更像是连接数、每连接速率、调度和测量波动共同作用的结果，不能用一个线性公式解释。能够确认的是：**2000 连接时仍有约 293% 的服务端 CPU，低于 4-Sub 的约 400%，但已经比 50 连接高很多。**

FD 的增加几乎是线性的：50 连接 66 个 fd，2000 连接 2016 个 fd；这符合“每连接至少一个 socket fd，再加服务端自身 fd”的结构。TCP tx queue 的上升说明更多连接带来了更多内核发送缓冲；它不等于应用层积压，也不直接等于吞吐下降，但提示“连接数增加时，内核和内存管理成本不能忽略”。

### 4.3 P99 为什么出现离散

3 次重复的 planned P99 如下：

```text
c500:  136 µs / 4,032 µs / 2,528 µs
c1000: 128 µs / 6,592 µs / 154 µs
c2000: 138 µs / 140 µs / 148 µs
```

c500 和 c1000 各出现一次 4.032 ms / 6.592 ms 的尾部尖峰，中位数会把尖峰隐藏。c2000 的 3 次重复在本轮中较稳定（138/140/148 µs），但这只是 3 次观测，不能反推“连接越多延迟越低”。c50/c100 的中位数约 1.7–2.0 ms，c500 中位数反而更高；这说明连接数不是决定 P99 的单一变量，每连接在途窗口、事件调度、内核队列和单次运行的偶然因素都会影响尾延迟。

一个合理的解释是：连接数增加后，每连接的平均请求速率下降，单连接突发性变弱，可能让某些重复的 P99 看起来更低；但连接更多也意味着事件集合和队列更复杂，某些重复会出现尾部尖峰。这个解释目前只是 **推断**，3 次重复不足以证明趋势。**结论应写成“固定 200K 下吞吐稳定，连接数增加了 CPU/FD/队列成本；P99 存在重复间离散，不能声称连接数不影响延迟”。**

## 5. 服务端真的遇到瓶颈了吗

### 5.1 为什么“进程 CPU≈400%”还不够

在 16/64 KiB 高负载点，服务端进程 CPU 反复接近 400%，客户端 CPU 仍低于 1.0。这看起来很像“4 个 SubReactor 都满了”，但进程总 CPU 只能说明“服务端大约用了 4 个核”，不能说明这 4 个核分别是谁：

- 可能是 4 个 SubReactor 各 100%；
- 可能是 3 个 SubReactor 很忙、另一个空闲，加上 main 或 Worker；
- 可能是 Async 的 4 个 Worker 占了大部分，SubReactor 只占少量；
- 也可能包含测量窗口内的偶发线程。

Async 场景尤其不能用 400% 直接对应 4-Sub：Async 总 CPU 包含 4 个 Worker，Worker 和 SubReactor 的分工不同。因此，要证明“数据面受 4 个 SubReactor 限制”，必须直接观察每个 SubReactor 的 CPU，并且排除 MainReactor 和客户端的混杂。

### 5.2 Server Boundary 实验怎样设计

补充实验选择 6 个 sync proof 点和 3 个控制点，每点 3 reps，共 27 case：

```text
proof：
  raw 64 KiB c100 / c500
  frame 64 KiB c100 / c500
  raw 16 KiB c500
  frame 16 KiB c500
control：
  raw-open 11 B 3M
  raw-open 16 KiB 250K
  raw-open 64 KiB 70K
```

proof 点用于证明“高负载下 4 个 SubReactor 饱和”；控制点用于避免把“高 QPS”或“客户端满核”误当成服务端 4-Sub 上限。实验通过 `/proc/<pid>/task/<tid>/stat` 等只读接口采集每线程 CPU，按绑核识别 main、sub_p2/sub_p4/sub_p6/sub_p8，并用 `client_result.json` 的测量窗口过滤 warmup。采样周期 1 s，监测线程放在 P10，避免抢占服务端线程。

单点通过条件同时要求：

```text
valid=true
4 个 SubReactor 都 >= 90%
main <= 5%
client_cpu_util < 0.85
client_limited=false
errors=0
timeouts=0
```

其中 `client_cpu_util < 0.85` 是 proof 的额外保护条件：如果客户端自己已经接近满核，就不能把服务端饱和的结论建立在“客户端还能继续加压”的假设上。重复通过要求每个 proof 点至少 2/3 reps 满足，并且 64 KiB c500 的 goodput 低于 c100、P99 高于 c100。这个标准比普通 valid 更严格，因此会出现“18/18 4-sub 饱和，但只有 15/18 strict proof”的差异。

### 5.3 结果：4 个 SubReactor 同时饱和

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

观察到的事实很集中：

- 18/18 proof case 全部 valid；
- 18/18 满足 4 个 SubReactor ≥90%、main≈0%、服务端总 CPU 约 400.3–400.5%；
- strict proof pass 为 **15/18**；
- 3 个 strict no 全部是 raw 16 KiB c500，客户端 CPU 0.858–0.864，略高于预设的 0.85；这 3 个点的 4 个 SubReactor 仍全部约 100%、main=0%。

因此可以同时写下两个结论而不矛盾：**4-Sub 饱和的证据是 18/18；严格 proof 的通过数是 15/18，差额来自客户端阈值，而不是 SubReactor 没满。** 这里的 400% 不是“进程统计刚好到 4 核”，而是 4 个被绑定的 SubReactor 各自约 100% 的直接结果；main 在测量窗口为 0%，支持“长连接稳态下 MainReactor 不参与数据面”。

### 5.4 控制点：高 QPS 和客户端满核都不是服务端容量

| 控制点 | 结果 | 它排除了什么错误解释 |
|---|---|---|
| raw-open 11 B 3M | 3/3 valid；server 227–245%，client 1.0；0/4 sub 饱和 | 高 QPS 不等于服务端 4-Sub 上限 |
| raw-open 16 KiB 250K | 2/3 valid；valid reps server 276–303%，client 0.698–0.745；0/4 | 有效上沿不是 4-Sub 饱和点，且该档位接近边界 |
| raw-open 64 KiB 70K | 2/3 valid；valid reps server 299–301%，client 0.530–0.531；0/4 | 同上；70K 不是服务端满负荷 |

11 B 控制点尤其重要：它完成 3M，但 4 个 SubReactor 没有一个达到 90%，服务端总 CPU 只有 227–245%，而客户端已经是 1.0。这直接说明“3M QPS”不能写成服务端能力。16 KiB 250K 和 64 KiB 70K 的控制点则说明：它们在多数 rep 中有效，但服务端只有约 3 个核的总量，且偶尔会进入 400%/客户端 1.0；它们是“接近边界的有效点”，不是可以随便拿来证明“还有余量”的低负载点。

16 KiB 250K 控制点 2/3 valid 也与 §3.5 的 pending 状态一致：该档位本身接近边界，运行间会出现失效。但这只能说明“需要回查”，不能说明 A2/A3 谁对谁错。

### 5.5 64 KiB 从 100 到 500 连接：退化的形状

| 路径 | c100 Goodput / P99 | c500 Goodput / P99 | Goodput 变化 | Client CPU c100→c500 |
|---|---:|---:|---:|---:|
| raw sync 64 KiB | 101.3K / 1.072 ms | 69.3K / 7.360 ms | −31.6% | 0.783→0.631 |
| frame sync 64 KiB | 85.3K / 1.264 ms | 59.4K / 8.448 ms | −30.4% | 0.649→0.549 |

这两条路径的形状几乎一致：吞吐下降约 30%，P99 上升约 6.7–6.9 倍，客户端 CPU 反而下降，同时 4 个 SubReactor 仍为 100%。如果是“客户端先饱和”，客户端 CPU 通常不会在 c500 反而下降；这里的下降更像是服务端处理不过来，连接在等待响应，客户端完成速率下降，因此 CPU 有余量。这个解释与 4/4 SubReactor 饱和、main=0%、c500 goodput 下降、P99 上升四组证据一致。

但要注意：这仍是一个 **推断**，不是对“连接数增加导致退化”的单独因果实验。c100 和 c500 的每连接在途窗口、排队长度和总并发都不同；服务端已经饱和是明确事实，但退化中连接管理、队列和调度各占多少，本轮没有拆开。

### 5.6 这个瓶颈结论的边界

Server Boundary 只测 sync。Async 的 400–508% 包含 4 个 Worker，不能用这 18 个 proof 点直接证明 Async 的 4-Sub 饱和；Async 需要单独的每线程实验。

即使对 sync，结论也应写成：

> 在当前 `1 Main + 4 Sub`、当前绑核、当前 5E 客户端和 loopback 条件下，16/64 KiB 高负载点的数据面容量主要受 4 个 SubReactor 限制。

不能写成：

> ReactorX 最多只能做到这个 QPS，或者 400% 是框架的绝对上限。

本轮没有测试 5/8/16 SubReactor，也没有多机/真实网卡/独立客户端；因此“增加 SubReactor 是否能线性扩展”“瓶颈是否会转移到内存带宽或内核”都仍然是待验证问题。

## 6. 火焰图：CPU 时间究竟花在哪里

### 6.1 为什么在发现瓶颈后还要看火焰图

Server Boundary 回答的是“哪些线程已经忙到 100%”，但它不回答“这些线程在忙什么”。同样是 4 个 SubReactor 各 100%，可能是在系统调用、epoll 管理、用户态拷贝、锁竞争、内存分配或业务回调。火焰图用 `perf` 在固定时间窗口采样调用栈，可以观察 CPU 时间在各调用路径上的分布，从而把“线程饱和”进一步解释成“某类操作占主导”。

本轮采集使用：

```text
perf record -F 199 -g --call-graph fp -p <pid>
```

服务端和客户端分开采集，窗口约 18 s；框架和 benchmark 都使用 `-O2 -DNDEBUG -g -fno-omit-frame-pointer`。百分比按 `perf` 的 period（cycles）加权，不是简单地数样本条数。这里的“百分比”是采样权重，不是可直接换算的 CPU 秒数或优化收益。

读火焰图必须先区分两种口径：

- **inclusive**：该符号及其所有子调用合计。`on_read`、`on_send`、`__libc_read`、`__libc_send`、`publish_stream`、`send_operation`、`entry_SYSCALL_64` 都是 inclusive，彼此存在父子/调用包含关系，不能相加。
- **self**：只算该符号自身，不包含子调用。`__memmove`、`_copy_to_iter`、`_copy_from_iter` 是 self，可以分开看，但它们仍然是采样权重，不是精确耗时。

另外，Async 的 folded 总权重只有 `perf` period 的 75%–85%，说明一部分 Async 样本没有可用调用栈；因此 Async 百分比只能看路径形状，不能和 sync/frame 做精确数值比较。11 B 火焰图采集的是 2M，不是 3M 正式点；16 KiB/64 KiB Async 采集点还处于客户端受限状态，不能当作服务端容量点。

![Server hotspots](figures/20261213_summary/06_flamegraph_hotspots.png)

> 图注：服务端 sync 路径的热点占比；`on_read`/`on_send` 为 inclusive，`__memmove`/copy 为 self。11 B 为 2M 采样点，不是 3M 正式点。

### 6.2 11 B：小包的 CPU 花在系统调用和事件循环

11 B 的采样形状与 16/64 KiB 明显不同：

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

11 B 的主要成本集中在 `on_send`（56.21%）、`__libc_send`（50.56%）、`epoll_ctl`（10.93%）和 `entry_SYSCALL_64`（85.92%），而 `__memmove` self 只有 0.16%。这说明小包路径的时间主要花在系统调用、epoll 管理和内核网络栈上，用户态大块拷贝几乎不是热点。每个请求只有 11 B，却仍然要经历一次或多次事件处理、系统调用和回调分发；这些固定成本在小包场景被放大成“高 QPS、低字节吞吐”。

这并不意味着“11 B 的瓶颈在服务端”。该火焰图是 2M 采样点，客户端已经满核；它只能说明 11 B 路径的 CPU 形状，不能说明服务端 3M 时的容量。3M 的正式结果仍由 A2 给出，且同样受客户端 5/5 核限制。

### 6.3 16 KiB / 64 KiB：接收路径和内存复制变得突出

到 16 KiB/64 KiB，形状发生明显变化：`on_read` 从 28.72% 升到 72.97%/79.01%，`__libc_read` 从 14.99% 升到 41.25%/42.74%，同时 `__memmove` self 从 0.16% 升到 11.99%/25.53%。这说明随着 payload 增大，接收路径和用户态内存复制逐渐成为主要组成部分；发送侧的 `on_send`/`__libc_send` 占比则从 11 B 的约 50–56% 降到约 18–22%。

64 KiB 的 `__memmove` self 为 25.53%，frame 64 KiB sync 为 27.46%。作为对照，内核/用户拷贝的 `_copy_to_iter` + `_copy_from_iter` 在 16 KiB sync 约 10.26%，在 64 KiB sync 约 11.20%，frame 64 KiB sync 约 11.12%。这些都是“约一到两成”的量级，说明 16/64 KiB 路径的成本不只是系统调用，还包括真实的数据搬运。不能把 `on_read=79.01%` 全部当成拷贝：`on_read` 是 inclusive，包含接收、业务回调和同步发送等子路径；只有 self 的 `__memmove` 和 `_copy_*` 才能用于更细的归因。

### 6.4 `__memmove` 归因：读侧、写侧和 ByteStream 都有份

![memmove attribution](figures/20261213_summary/07_memmove_attribution.png)

> 图注：有效 sync 点上 `__memmove` 的最长栈归因。`on_read total` 包含 resize/append；`publish_stream` 含 ByteStream 生命周期噪声。

| 数据路径 | 64 KiB sync | 16 KiB sync | 说明 |
|---|---:|---:|---|
| `send_operation` | 8.21% | 2.81% | `to_send` 内联，发送分支 |
| `publish_stream` / ByteStream 生命周期 | 7.92% | 4.69% | 深层内联有噪声，不能精确到字节 |
| `on_read` | 9.40% | 4.48% | 接收/业务/同步发送分支 |
| 其中 `resize → append` | 4.12% | 2.25% | 可明确归为接收缓冲扩容拷贝 |
| 其中 `~ByteStream` 回栈 | 5.28% | — | 析构不调用 memmove，视为内联/回栈噪声 |

64 KiB sync 的 25.53% 可以按最长栈归到 `send_operation` 8.21%、`publish_stream` 7.92%、`on_read` 9.40%；三者相加约 25.53%。但 `on_read` 内还有 5.28% 落在 `~ByteStream` 回栈上；析构函数本身不调用 `memmove`，这部分应视为内联/回栈噪声，不能重复相加，也不能说成“析构拷贝”。

从这份归因可以看出，64 KiB 的复制不是只发生在发送侧：读侧 9.40% 高于发送侧 8.21%，其中 `resize/append` 4.12% 是接收缓冲扩容的明确拷贝。16 KiB 的读侧 4.48% 也高于发送侧 2.81%，但 `publish_stream` 4.69% 更高，说明“只优化发送前缀”并不完整。更准确的说法是：**在 16/64 KiB sync 点，用户态复制分布在接收缓冲、ByteStream 发布/生命周期和同步发送三处；其中只有一部分能被当前栈精确归因。**

内核与用户之间的拷贝也同时存在：`_copy_to_iter` + `_copy_from_iter` 在 64 KiB sync 约 11.20%，16 KiB sync 约 10.26%。64 KiB 的用户态 `__memmove`（25.53%）高于内核拷贝合计（11.20%），但这两个数字来自不同符号、不同采样路径，不能直接相减或相加；它们共同说明“大包路径存在明显的数据搬运成本”，而不是给出一个可加总的 CPU 预算。

Frame 64 KiB sync 的 `publish_stream` 为 21.08%，高于 raw 64 KiB sync 的 18.15%；`__memmove` self 为 27.46%，也高于 raw 的 25.53%。这提示固定帧路径在 ByteStream 发布/回调附近有额外成本，但差异不等于“帧解析函数消耗了 2.9 个百分点”。Frame 路径还包含拆帧、输入缓冲和逐帧提交发送，不能把端到端差异压到一个符号上。

### 6.5 Async 和线程分布：只作方向性参考

Async 的火焰图有三个限制：

- raw 16 KiB/64 KiB Async 点客户端受限（qps_ratio 约 0.795/0.702），不是服务端容量点；
- folded 总权重只有 `perf` period 的 75%–85%，有部分样本没有完整栈；
- Async 的总 CPU 同时包含 4 个 Worker 和 4 个 SubReactor，线程分工与 sync 不同。

因此 raw Async 的 `__memmove` 28.70%/28.96% self 看起来比 sync 的 11.99%/25.53% 更高，但不能直接得出“Async 拷贝更多”的结论：客户端受限、采样不完整和 Worker/Sub 分工都是混杂因素。frame 64 KiB Async 是 valid 点，但 folded 权重约 81.2%，仍只作方向性参考。

线程分布提供了另一个角度：sync 的 4 个 SubReactor 各约 24–26%，main 约 0.1%；Async 的 4 个 Worker 约 15–20%，SubReactor 约 2–9%，main 约 0.1%。这支持“长连接稳态 main 不参与数据面”，也解释了为什么 Async 的总 CPU 不能直接和 4-Sub 的 400% 对齐。它不包含 connect-churn（短连接/频繁建连），因此不能评价 MainReactor 的 accept 分发能力。

### 6.6 火焰图与 Server Boundary 怎样组合

两组证据回答的是不同问题：

- Server Boundary：哪些线程成为瓶颈？答案是 sync 的 4 个 SubReactor；
- Flamegraph：这些线程在 CPU 上主要执行什么？答案随 payload 变化：11 B 偏 syscall/epoll，16/64 KiB 出现明显的 read 和 memmove；
- 64 KiB c100→c500：线程饱和后，更多连接和排队使 goodput 下降、P99 上升，客户端因等待而 CPU 下降；
- 三者合起来，才形成“4-Sub 数据面容量限制 + 大包拷贝成本 + 连接排队”的解释链。

火焰图不能单独证明瓶颈，也不能预测优化收益。它不反映内存延迟、锁等待、内核队列和网络排队；即使某个符号占 25%，也不意味着优化它就能提升 25% 吞吐。后续验证必须以端到端 goodput 和 P99 判定。

## 7. Sync / Async、Pipeline 与 Frame 路径

前面的结果已经说明当前配置的主要边界在 4 个 SubReactor。接下来要回答的是：改变执行模型、增加在途请求、或增加帧处理，能否绕开这个边界？

### 7.1 Sync 与 Async：纯 Echo 下没有吞吐收益

Async 的设计动机是把业务任务从 SubReactor 投递到 Worker，避免慢业务阻塞事件循环。纯 Echo 没有慢业务，因此 Async 的跨线程投递、唤醒和结果回投都是额外成本。测试结果与这个判断一致：

| 点 | Sync Goodput / Server CPU | Async Goodput / Server CPU | Async 额外 CPU |
|---|---:|---:|---:|
| 11 B 3M（A2） | 2,999,883 / 223.4% | 2,999,845 / 368.6% | +145.2 pp |
| 16 KiB 200K（A3） | 199,984 / 225.7% | 199,979 / 342.9% | +117.2 pp |
| 64 KiB 60K（A2） | 59,998 / 262.0% | 59,998 / 345.2% | +83.2 pp |

在相同 offered rate 下，Sync 和 Async 的 goodput 基本相同，但 Async 的服务端总 CPU 高出约 83–145 个百分点。A1 闭环 11 B c100 也能看到同一形状：sync 758.8K/305.7%，async 758.1K/520.3%，goodput 几乎一样而 Async CPU 更高。原因是 Async 多了 Worker 线程、任务队列、跨线程唤醒和结果回投；这些成本在纯 Echo 中没有任何“慢业务被隔离”的收益来抵消。

这里必须限定结论：**纯 Echo 下 Async 没有吞吐收益**，不能说“Async 没有价值”。本轮没有 sleep、compute、阻塞 I/O 或长业务；Async 能否在慢业务中保护 SubReactor 的事件循环，必须用另一组工作负载验证。Async 的 345–508% 总 CPU 也不能当作 4-Sub 饱和证据，因为它包含 Worker。

### 7.2 Pipeline Depth：不是免费放大器

Frame-pipeline 通过增加每个连接的在途请求数，减少“等上一个响应再发下一个”的空闲。它可以把客户端窗口填满，也可能把服务端排队和背压放大。B2 的 valid/invalid 矩阵如下（`true` 表示 valid）：

| Payload | Offered | depth 1 (sync/async) | depth 4 (sync/async) | depth 16 (sync/async) | depth 64 (sync/async) |
|---|---:|---|---|---|---|
| 11 B | 300K | true / true | true / true | true / true | true / true |
| 11 B | 1M | **false / false** | true / true | true / true | true / true |
| 11 B | 2M | **false / false** | true / **false** | true / true | true / true |
| 16 KiB | 250K | true / true | true / true | true / true | — |
| 64 KiB | 40K | true / true | true / true | true / true | — |
| 64 KiB | 60K | true / true | true / true | **false / true** | — |
| 64 KiB | 100K | **false / false** | **false / false** | **false / false** | — |

从 11 B 1M 可以看到 pipeline 的作用：depth 1 时客户端只能完成约 787K（sync）/783K（async），depth 4 后能完成 1M。增加在途请求确实减少了等待，让客户端更接近目标 rate。但 depth 不是“把容量放大”的开关：

- 11 B 2M 时，depth 4 的 async 仍 invalid；depth 16/64 又 valid，呈现非单调。B2 大多数点是 1 rep，因此这种非单调不能直接归因于某一种机制，可能是客户端调度、队列和运行波动共同作用。
- 64 KiB 60K 时 sync depth 16 invalid，而 async depth 16 valid；同样不能据此说 Async 更强，路径和客户端窗口不同。
- 64 KiB 100K 在所有已测 depth 下都 invalid；pipeline 无法把目标变成服务端容量。
- 所有 invalid 都带 `client_limited` 或 `qps_ratio<0.98`，不能当服务端上限。比如 64 KiB 100K depth 1 的 async goodput 为 94,125，qps_ratio 0.941；它没有达到 100K，不能作为“100K 有效”的证据。

因此 pipeline 的结论是：**depth 能改善客户端等待、提高某些目标 rate 的完成率，但不能证明服务端还有额外容量；在目标超过客户端/服务端组合能力时，增加 depth 只会增加排队或背压。** 这张矩阵还提醒我们，B2 的“true”只表示目标完成，不表示还有余量；11 B 的许多 true 点客户端已经满核。

### 7.3 Raw 与 Frame：端到端路径差异，不是解析函数微基准

Raw 与 Fixed-frame 的对照用于观察帧路径的端到端成本。B1 与 A1 使用相同的闭环结构，但 B1 走 fixed-frame。有效同步对照点如下：

| Payload | conns | Raw sync Goodput / P99 | Frame sync Goodput / P99 | qps 变化 | 状态 |
|---|---:|---:|---:|---:|---|
| 16 KiB | 100 | 373,149 / 304 µs | 350,016 / 316 µs | −6.2% | 两者均 client-limited |
| 16 KiB | 500 | 273,617 / 1.904 ms | 231,142 / 2.272 ms | −15.5% | 两者 valid |
| 64 KiB | 100 | 101,314 / 1.072 ms | 85,309 / 1.264 ms | −15.8% | 两者 valid |
| 64 KiB | 500 | 69,278 / 7.360 ms | 59,387 / 8.448 ms | −14.3% | 两者 valid |

在 16/64 KiB 的有效同步点上，frame single-flight 的 QPS 低约 14%–16%，P99 也更高；16 KiB c100 的 −6.2% 只能作路径参考，因为 raw/frame 两边都带 `client_limited`，客户端能力影响了结果。

这 14%–16% 是端到端差异，不应直接解释为“协议解析函数消耗了 14%–16% CPU”。Frame 路径至少可能包含：帧边界识别、连接级输入缓冲、逐帧回调和提交、发送粒度变化，以及不同路径的 cache 行为。火焰图中 frame 64 KiB sync 的 `publish_stream` 为 21.08%、`__memmove` self 为 27.46%，确实提示 ByteStream 发布/生命周期附近更重，但这也只是路径形状，不是解析函数的独立耗时。11 B frame 测试还受客户端小包能力限制，不能用于协议成本结论。

**这一节能支持的结论：** 在当前实现和当前测试下，Frame 的端到端 QPS 低于 Raw，差异量级约 14%–16%；这为后续定位拆帧/缓冲/发送粒度提供了线索，但还不足以把差异归因到某一个函数。

## 8. 总结：目前真正理解了什么

### 8.1 从系统机制看，性能呈现三种区域

把本轮数据放在一起，可以把系统行为分成三个区域。

**第一区：11 B 小包，固定开销主导，客户端先满。** 3M QPS 的 goodput 很亮眼，但客户端 5/5 核已经用尽，服务端 CPU 只有 223.4%（sync）/368.6%（async），4 个 SubReactor 没有饱和。火焰图显示这一区域以 syscall、`epoll_ctl` 和网络栈为主，`__memmove` 只有 0.16%。因此 3M 是“客户端满核完成量”，不是服务端容量；小包的服务端能力本轮没有被单独测到。

**第二区：16/64 KiB，数据搬运和 4-Sub 容量逐渐主导。** 250K 16 KiB 和 70K 64 KiB 的 QPS 相差很大，但单向 payload 吞吐都在约 4.1–4.6 GB/s；64 KiB 的 QPS 下降主要是每请求变大，而不是路径一定“慢四倍”。服务端 CPU 约 295–300%，接近但还没有到 4-Sub 的 400%。再增加到 300K/100K，服务端到 400% 左右、客户端也到 1.0，目标完成率大幅下降。火焰图中 `__memmove` 从 11.99% 升到 25.53%，且复制分布在接收缓冲、ByteStream 发布和发送路径上。

**第三区：4-Sub 饱和后的排队。** Server Boundary 证明 sync 高负载下 4 个 SubReactor 各约 100%、main≈0%。64 KiB 从 c100 到 c500，goodput 下降约 30%，P99 上升约 7 倍，而客户端 CPU 反而下降；这更像是服务端处理能力饱和后连接等待，而不是客户端先撑不住。400% 是当前 4-Sub 配置的 CPU 边界，不是 ReactorX 的绝对上限。

这三个区域解释了为什么同一份报告里会同时出现“3M QPS 但不是容量”“250K 是有效上沿”“400% 不是绝对上限”这些看似矛盾的说法。它们描述的是不同资源约束，不能混成一个单一排名。

### 8.2 当前能够支持的结论

| 结论 | 主要证据 | 证据强度 |
|---|---|---|
| 16 KiB sync 当前有效上沿为 250K | 249,994 QPS，qps_ratio 1.000；300K 失效 | 测试点事实 |
| 64 KiB sync 当前有效上沿为 70K | 69,997.8 QPS，qps_ratio 1.000；100K 失效 | 测试点事实 |
| 64 KiB async 当前有效上沿为 60K | 59,998 QPS；70K 失效 | 测试点事实 |
| 11 B 3M 不是服务端容量 | 客户端 5/5 核；服务端 CPU 223.4%/368.6%；4-Sub 未饱和 | 事实 |
| 16/64 KiB 高负载受 4-Sub 限制 | 18/18 proof 4/4 Sub≈100%，main=0%；15/18 strict | 强证据支持的推断 |
| 400% 只是当前配置边界 | 4 Sub × 100%；未测 5/8/16 Sub | 事实边界，不是绝对上限 |
| 纯 Echo 中 Async 没有吞吐收益 | 相同 offered 下 goodput 相同；服务端 CPU 高 83–145 pp | 仅本场景的事实 |
| 11 B 热点在 syscall/epoll | `__memmove` 0.16% self；`epoll_ctl` 10.93%；`entry_SYSCALL_64` 85.92% | 采样事实，仅路径 |
| 16/64 KiB 用户态 memmove 上升 | 0.16% → 11.99% → 25.53% self | 采样事实，非收益 |
| 连接数增加不破坏 200K goodput，但增加成本 | 50→2000：goodput 稳定；server CPU 215.8→293.4%；FD/队列上升 | 事实（仅 16K/sync/raw） |
| 连接数不单调决定 P99 | c500/c1000 有 4–6.6 ms 重复尖峰 | 3 reps 的观测事实 |
| 16 KiB/250K/Async 暂不能确认 | A2 valid/A3 invalid；同配置不同 phase | 待核验 |

这张表不是“结论清单”的替代品；每一条都能在正文找到对应的实验动机、数据和限制。表中特意把“采样事实”和“测试点事实”分开：火焰图百分比不能直接当作容量或优化收益，测试点上的 valid 也不能自动外推到其他配置。

### 8.3 当前不能回答的问题

- **ReactorX 的绝对性能上限。** 没有 5/8/16 Sub、没有独立客户端机器、没有真实网卡/NUMA 对照，当前 400% 只是已测配置的边界。
- **11 B 的服务端容量。** 5E 客户端先满核，3M 只是完成量；要测服务端小包容量，需要更强客户端或在服务端侧做单侧测量。
- **Async 的 4-Sub 边界。** Server Boundary 只测 sync；Async 总 CPU 包含 Worker，需要单独的每线程 proof。
- **16 KiB/250K/Async 的真实有效性。** A2/A3 矛盾未回查，不能把它写成稳定上沿，也不能反过来写成确定失效。
- **真实网络下的性能。** 单机 loopback 没有物理网卡中断、DMA、NUMA 和跨机 RTT；结论不能直接外推。
- **连接建立/关闭和短连接。** 本轮没有 connect-churn、accept 风暴或大量 TIME_WAIT；MainReactor 的分发能力未被压力测试。
- **慢业务、阻塞 I/O、compute/delay。** 纯 Echo 不能评价 Async 的业务隔离价值。
- **统计置信区间。** 正式矩阵 1 rep；连接数和边界实验只有 3 reps，尾延迟有明显离散。
- **优化后的实际收益。** 本轮没有实现优化，火焰图占比不能换算成吞吐提升。

### 8.4 后续值得验证的方向

以下都是待验证方向，不是已实施方案，也不承诺收益。优先级按当前证据链排列：

1. **先解决 16 KiB / 250K / Async 的口径问题。** 这是最优先事项。回查 A2/A3 的 `plan.json`、`env.json`、`server.log`、`client_result.json` 和完整测量窗口，确认构建、锁频、端口清理和重复次数；在相同条件下独立重跑至少 3 次。只有结果稳定后，才能把它放进容量表。
2. **做拷贝路径 A/B，而不是直接优化“25.53%”。** 64 KiB 的 `__memmove` 归因中，`resize/append` 4.12%、`send_operation` 8.21%、`publish_stream` 附近 7.92%；可以分别验证接收缓冲扩容、ByteStream 发布/生命周期、发送前缀复制的影响。评判标准必须是端到端 goodput 和 P99，采样占比只能用来选候选点。
3. **单独测量 11 B 服务端能力。** 当前 5E 客户端先满核，继续提高 offered rate 只会测客户端。需要更强客户端、服务端单侧统计或更轻的客户端协议，才能判断 11 B 的 4-Sub 容量。
4. **验证 Async 的真实适用场景。** 纯 Echo 已显示 Async 没有吞吐收益且 CPU 更高；下一步应使用 sleep/compute/阻塞 I/O，观察 Async 是否通过隔离慢业务降低 SubReactor 的尾延迟。
5. **拆分连接规模成本。** 200K 下 50→2000 连接服务端 CPU 增加约 77.6 pp、FD 增加 1950；可进一步区分 epoll 集合、每连接缓冲、socket 对象和 TCP 队列的贡献。当前数据不支持“连接数导致吞吐下降”，因为 200K 下 goodput 稳定。
6. **如果业务需要更高数据面容量，再验证 SubReactor 数量。** 5/8/16 Sub 的线性度、内存带宽、客户端匹配和真实网络都需要独立实验；不能从 4-Sub 结果直接外推。
7. **补足真实网络和统计重复。** 真实网卡、跨机、NUMA、connect-churn 和更多 reps 才能把当前“单机 loopback + 3 reps/1 rep”的结论变成生产容量结论。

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
|---|---|---:|---:|---:|---:|---:|---|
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

A1 闭环的服务端 CPU 已到约 400%（sync）或 400%+（async，含 Worker，最高 537.7%）；其 P99 是闭环 RTT，planned/actual 基本一致。闭环没有固定 offered rate，因此不能使用 qps_ratio 画“容量曲线”。

### C.2 B1 Frame single-flight

| Payload | conns | Model | Goodput | Planned P99 | Server CPU | Client CPU | valid |
|---|---:|---|---:|---:|---:|---:|---|
| 16 KiB | 100 | sync | 350,016 | 316 µs | 400.0% | 0.933 | false（client-limited） |
| 16 KiB | 500 | sync | 231,142 | 2.272 ms | 400.5% | 0.751 | true |
| 64 KiB | 100 | sync | 85,309 | 1.264 ms | 400.4% | 0.634 | true |
| 64 KiB | 500 | sync | 59,387 | 8.448 ms | 400.6% | 0.549 | true |
| 64 KiB | 500 | async | 52,713 | 10.752 ms | 561.6% | 0.566 | true |

Frame 的 16 KiB c100 与 raw 一样落在客户端边缘；16/64 KiB 的有效对照见 §7.3。Frame 的服务端 CPU 约 400% 只说明该路径也到达 4-Sub 容量区，不能把 QPS 差值直接换算为协议解析成本。

### C.3 B2 Frame pipeline 关键失效行

完整 60 行的 `results.csv` 在 `data/20261213_000750/throughput_latency/`。valid/invalid 矩阵见 §7.2；关键失效行：

| Model | Payload | Offered | depth | Goodput | qps_ratio | Server CPU | Client CPU | notes |
|---|---|---:|---:|---:|---:|---:|---:|---|
| sync | 11 B | 1M | 1 | 786,972 | 0.787 | 331.4% | 1.000 | client_limited |
| sync | 11 B | 2M | 1 | 806,952 | 0.403 | 332.3% | 1.000 | client_limited |
| async | 11 B | 2M | 4 | 1,103,589 | 0.552 | 390.6% | 1.000 | client_limited |
| sync | 64 KiB | 60K | 16 | 42,984 | 0.716 | 400.2% | 0.999 | client_limited |
| async | 64 KiB | 100K | 1 | 94,125 | 0.941 | 594.4% | 1.000 | client_limited |
| sync | 64 KiB | 100K | 1 | 96,679 | 0.967 | 400.5% | 1.000 | client_limited |

这些失效点的共同特征是客户端 CPU 1.000 或 qps_ratio<0.98，不能写成服务端上限；64 KiB 100K 同时出现 server 400–594%，说明服务端和客户端都可能已经饱和。

## 附录 D：火焰图清单与解释限制

### D.1 采集 case

| Case | 采集状态 | Goodput | Client CPU（cores） | Server CPU 中位数 | 用途 |
|---|---|---|---:|---:|---|
| `raw_11b_sync_2m` | 有效，但客户端满核 | 1,999,937 | 5.000 | 281.1% | 11 B syscall 路径 |
| `raw_11b_async_2m` | 采样有效，但客户端满核 | 1,999,890 | 4.997 | 393.2% | 11 B async 路径 |
| `raw_16k_sync_250k` | 有效 | 249,978 | 3.781 | 278.7% | 16 KiB 服务端热点 |
| `raw_16k_async_250k` | 客户端受限 | 198,842 | 4.994 | 507.2% | 仅路径观察 |
| `raw_64k_sync_70k` | 有效 | 69,997 | 2.715 | 299.1% | 64 KiB 服务端热点 |
| `raw_64k_async_70k` | 客户端受限 | 49,108 | 4.994 | 508.7% | 仅路径观察 |
| `frame_64k_sync_d4_50k` | 有效 | 49,996.7 | 1.795 | 226.8% | frame 路径 |
| `frame_64k_async_d4_60k` | 有效 | 59,997.8 | 2.116 | 345.5% | frame async 路径 |

火焰图数据目录：`rebenchmark/analysis/flamegraph/20261213_perf_fp/`。`raw_11b_sync_2m` 首次在 19000 端口因 bind 失败，22:53–22:54 在 19100 端口补采成功；补采 `qps_ratio=1.000`、errors/timeouts=0。表中的 `Client CPU（cores）` 是实际占用核数，不是正文的 `client_cpu_util` 归一化值；例如 5.000 表示 5 核，3.781 表示 3.781 核。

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
