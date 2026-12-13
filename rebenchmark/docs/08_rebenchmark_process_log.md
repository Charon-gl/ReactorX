# ReactorX 重做 Benchmark 过程记录

> 记录范围：从 `rebenchmark` 分支建立，到正式矩阵、图表分析和客户端瓶颈诊断。
>
> 记录原则：只记录已经发生的事实；诊断数据和正式数据分开标注。
>
> 当前分支：`rebenchmark`，基于 `benchmark` 的 `4c585b6`；原 `benchmark` 分支未改动。

**一句话总结：** 先按 A/B 两组和 A1/A2/A3/B1/B2 建立纯 TCP 矩阵；修复框架读缓冲和 CPU 锁频问题；第一次正式矩阵得到 247/288 有效；随后定位客户端瓶颈，发现 64 KiB 清零和 P/E 核等分片问题；修复后 5E 单进程和 4E 多进程诊断都能到 3M；第二轮 16 点锁频复测（用户确认）后正式推荐 5E 单进程，4E 作为备选；2026-12-13 完整 campaign 得到吞吐/延迟 124/158 有效、连接数 60/60 有效，并通过每 CPU 补充实验确认当前 4-sub 配置在 16 KiB/64 KiB 高负载下受 4 个 SubReactor 饱和限制。

## 0. 时间线

| 时间 | 事件 | 结果/数据 |
|---|---|---|
| 2026-12-12 00:30 | 正确性验证 | `data/20261212_003025/correctness` |
| 00:31 | 冒烟 | `data/20261212_003102/smoke` |
| 00:34 | 第一轮标定（no_turbo=1） | 11B 约 345K，作废 |
| 01:01 | 第二轮冒烟 | 11B 约 638K |
| 01:04 | sink 标定 | `data/20261212_010429/calibration` |
| 01:22 | C3 echo 标定 | `data/20261212_012207/calibration_echo` |
| 01:44–02:00 | 第一次正式矩阵 | 288 case，247 有效 |
| 09:46 | 图表与报告 | 9 张图、`docs/07` |
| 10:00–11:30 | 客户端瓶颈诊断 | `analysis/client_diag` |
| 12:00 | 纯 E 核对照 | 4E/600K 已 100% CPU |

## 1. 为什么重做

旧 `benchmark/` 已经有一套 HTTP/业务层结果，但存在两个问题：

1. 测试目标混入了应用层协议和 HTTP 解析，不能单独回答 ReactorX 纯 TCP 数据路径的能力；
2. 旧数据中的客户端上限、CPU 锁频、payload 正确性需要重新标定。

因此重新建立 `rebenchmark/`，目标是回答六个问题：

| 编号 | 问题 | 对应场景 |
|---|---|---|
| Q1 | Raw TCP 最大稳定处理能力是多少 | A1 Ping-Pong、A2 Raw Saturation |
| Q2 | 延迟约束下有效吞吐是多少 | A2/A3 SLO |
| Q3 | 增加消息边界和协议处理后增加多少成本 | A1 vs B1 |
| Q4 | 业务卸载到 Worker 的成本和收益 | Sync vs Async |
| Q5 | 不同 payload 如何影响性能 | 11 B / 16 KiB / 64 KiB |
| Q6 | Pipeline Depth 如何影响吞吐、延迟和资源 | B2 Pipeline |

## 2. 方案设计

### 2.1 测试分组

按原始 `ReactorX_纯TCP_Benchmark测试方案.txt` 分成两组：

- **A. Raw TCP Echo**
  - 服务端收到多少字节，原样回显；
  - 不识别消息边界；
  - 用于测纯 TCP 数据路径。
- **B. Protocol-aware TCP Echo**
  - Benchmark 业务层实现固定长度帧；
  - 处理半包、粘包、任意 read 分段；
  - 用于测协议边界还原和缓冲管理成本。

协议解析不放入 ReactorX 框架，保持在 `rebenchmark/` 业务模块。

### 2.2 子场景

| 阶段 | 场景 | 负载方式 | 目的 |
|---|---|---|---|
| A1 | Raw Ping-Pong | Closed-loop | 基础闭环基线 |
| A2 | Raw Stream | Open-loop 固定 rate | 饱和吞吐 |
| A3 | Raw Stream | Open-loop 固定 rate | 5 ms SLO 有效吞吐 |
| B1 | Frame Single-flight | Closed-loop | 协议处理基础对照 |
| B2 | Frame Pipeline | 有界在途 + Open-loop | Depth 对比 |

### 2.3 公平性约束

- 单机 loopback；
- 服务端固定 4 个 SubReactor；
- 服务端 CPU：`main=0, sub=2,4,6,8, worker=12,13,14,15`；
- 客户端 CPU：`10,16,17,18,19`；
- Sync/Async 使用同一套客户端资源；
- 不把客户端上限写成服务端容量；
- 每轮提高 nofile、预热 10 s、正式采样 30 s，关键点 60 s；
- A1/B1/B2 默认 2 次重复，A2 1 次，A3 3 次；
- 原始结果保存在带时间戳目录，不覆盖。

### 2.4 客户端设计

客户端需要证明“不是客户端先饱和”，因此实现了：

- 非阻塞 socket + epoll；
- 多 Worker、连接分片、独立发送队列；
- `pingpong` / `raw-open` / `frame-single` / `frame-pipeline`；
- 固定 offered rate、batch send、有界 depth；
- `planned_rtt` 和 `actual_rtt`；
- 固定桶直方图；
- client CPU、lag、backpressure、`client_limited`；
- `--sink` 发送能力标定；
- 客户端与服务端 CPU affinity。

## 3. 框架层前置修正

### 3.1 CPU 亲和性

新增：

```text
include/utils/CpuAffinity.hpp
src/utils/CpuAffinity.cpp
```

`MainReactor` 增加 `AffinityConfig`：

- main/sub 线程按配置绑定 P 核；
- 绑定失败直接退出，避免测试期间线程漂移；
- 服务端 main/sub 与客户端 Worker 分离。

### 3.2 TCP 读缓冲 bug

`src/net/TCPConnection.cpp` 原实现按 `capacity()` 读取，随后 `resize(size)`，导致超过 `size()` 的已读数据被丢弃。

表现为：

- 大 payload 的后段出现 0；
- 16 KiB/64 KiB 的结果不可信；
- 旧的大 payload 数据处理路径不能直接使用。

修复为单次最多读取 `MAX_BUF_SIZE`，并做 16 KiB/64 KiB 正确性验证。

> 这是框架层改动，已单独提案并确认；`rebenchmark/` 本身不把协议逻辑塞进框架。

## 4. 实现与验证流程

### 4.1 服务端

`rebenchmark/src/server/server_main.cpp`：

- raw/frame 两种协议；
- sync/async 两种执行模型；
- 4 个 SubReactor、4 个 Worker；
- raw 直接 echo；
- frame 在业务层做固定长度拆帧；
- sink 模式只读丢弃；
- JSONL 统计 CPU、RSS、FD、队列；
- P/E 绑核。

### 4.2 客户端

`rebenchmark/src/client/client_main.cpp`：

- 四种模式；
- 多 Worker、独立 epoll、连接不跨 Worker；
- 开环固定 rate，batch 发送；
- 有界 outstanding；
- 固定桶延迟直方图；
- 客户端 CPU、lag、backpressure；
- `client_limited` 判定；
- `--sink` 发送能力标定。

### 4.3 脚本

```text
preflight.py        环境检查、锁频、nofile
verify.py           payload 正确性
bench_common.py     公共启动/结果读取
run_correctness.py  正确性
run_smoke.py        单点冒烟
run_smoke_suite.py  冒烟套件
run_calibration.py  sink/echo 标定
run_phase1.py       A1 -> A2 -> A3 -> B1 -> B2 正式矩阵
analyze.py          summary/median/有效性
plot_formal.py      图表
archive_preformal.sh 非正式数据归档
```

## 5. 第一次试跑：锁频错误

### 5.1 现象

第一轮 `env.json`：

```text
governor = performance
no_turbo = 1
```

`no_turbo=1` 是关闭 turbo/锁基频，不是最高频。

冒烟结果：

| 场景 | QPS |
|---|---:|
| sync raw pingpong 11B | 345.4K |
| async raw pingpong 11B | 344.8K |

这个结果明显低于旧数据，不能作为正式结论。

### 5.2 修正

锁频目标改为：

```text
governor=performance
no_turbo=0
boost=1
scaling_min_freq=scaling_max_freq
```

第二轮冒烟：

| 场景 | 第一轮 QPS | 第二轮 QPS | 第二轮客户端 CPU |
|---|---:|---:|---:|
| sync raw pingpong 11B | 345.4K | 637.8K | 5.00 / 5 |
| async raw pingpong 11B | 344.8K | 637.6K | 5.00 / 5 |
| sync raw open 11B @200K | 199.99K | 199.99K | 1.48 / 5 |
| async frame pipeline 11B @100K | 99.99K | 99.99K | 1.32 / 5 |

结论：

- 第一轮数据全部作废；
- 第二轮 11B pingpong 恢复约 1.85 倍；
- 11B pingpong 仍客户端受限，只能作为客户端上限基线。

## 6. 正确性、冒烟、C3 标定

### 6.1 正确性

数据：

```text
rebenchmark/data/20261212_003025/correctness/result.json
```

验证内容：

- pingpong 回显字节一致；
- raw-open 累计偏移正确；
- frame-single 单帧正确；
- frame-pipeline 多帧顺序正确；
- 半包、粘包、任意 read 分段；
- 16 KiB / 64 KiB 不再出现后段 0。

### 6.2 冒烟

数据：

```text
rebenchmark/data/20261212_010116/smoke/
```

结论：

- 所有模式可启动；
- 无错误、无超时；
- 11B pingpong 约 638K，客户端 5 核打满；
- 16K/64K 的 sink 高 rate 需要限制，否则服务端 RSS 会暴涨。

### 6.3 sink 标定

数据：

```text
rebenchmark/data/20261212_010429/calibration/
```

关键结果：

| Payload | 结论 |
|---|---|
| 11 B sink | 发送能力可到 2.0M，不是 echo 能力 |
| 16 KiB sink | 4 workers 400K 接近组合上限；5 workers 500K overload |
| 64 KiB sink | 4 workers 80K 接近上限；5 workers 100K RSS 8.6 GB |

由此确定：sink 只能测发送能力，不能替代 echo；正式网格必须用 C3 echo 标定。

### 6.4 C3 echo 标定

数据：

```text
rebenchmark/data/20261212_012207/calibration_echo/
```

结果：

- 全部 `qps_ratio=1.0`；
- 零错误、零超时、零 backpressure；
- 11B 500K 客户端 CPU 86.8%；
- 16K 250K 客户端 83.1%，服务端 291%；
- 64K 50K 客户端 42.2%，服务端 224%。

据此生成正式网格，并对 11B 500K、16K 250K、64K 60K+ 标注为“接近上限/补充点”。

## 7. 第一次正式矩阵

数据目录：

```text
rebenchmark/data/20261212_014412/formal/
```

### 7.1 执行完整性

```text
计划 case:     288
实际 result:   288
returncode 0: 288 / 288
errors:       0
timeouts:     0
最大 RSS:     约 192 MB
```

矩阵分布：

```text
A1:  40
A2:  38
A3:  54
B1:  36
B2: 120
```

### 7.2 第一次正式结果

| 场景 | 结果 |
|---|---|
| A1 11B | 100/500/800 conns 约 635K–655K，客户端 100%，客户端受限 |
| A1 16K | 100 conns 360K/321K；500 conns 284K/246K；客户端接近上限 |
| A1 64K | 100 conns 100K/89K；500 conns 69K/60K，P99 7.4–9.2 ms |
| A2 11B | 600K 仍有效，客户端 CPU 89%，服务端未饱和 |
| A2 16K | 250K 稳定；300K overload，qps_ratio 0.70–0.78，P99≈1 s，RSS 156–173 MB |
| A2 64K | 70K 仍有效，客户端 CPU 55%，未到平台 |
| A3 | 54/54 有效，三种 payload 均低于 5 ms，SLO 边界未找到 |
| B1 11B | frame single 约 640K，仍客户端受限 |
| B1 64K | 10/100/500 conns 约 87K/84K/55K；async 服务端 CPU 最高约 644% |
| B2 | 114/120 有效；64K depth=16 @60K overload，depth=1/4 可到 60K |

### 7.3 第一次正式数据的问题

1. `formal/summary.md` 使用旧判定，得到 **219/288**；
2. `frame-pipeline` 的 depth 窗口 backpressure 被误判为客户端受限；
3. 修正后有效 **247/288**，无效 41 个全部是客户端/负载边界；
4. 原始 `formal/summary.md` 没有覆盖（root 权限），修正版写在：
   ```text
   rebenchmark/analysis/20261212_014412/summary.md
   ```
5. 11B 的 650K 被记录为“客户端上限”，但当时还没有查清客户端为什么只有 650K。

## 8. 图表与报告

正式数据之后增加了：

```text
rebenchmark/scripts/plot_formal.py
rebenchmark/analysis/20261212_014412/charts/
rebenchmark/docs/07_pure_tcp_performance_report.md
```

共 9 张图：

- A1 QPS/P99；
- A2 Goodput/P99；
- A2 CPU；
- A3 SLO；
- Sync/Async；
- Raw vs Frame；
- B2 Depth；
- Payload；
- 有效性与客户端 CPU。

此阶段结论以旧客户端数据为准：11B 约 650K 是客户端上限，不是服务端容量。

## 9. 用户的决定：先查客户端瓶颈

正式报告完成后，用户决定：

> 先找到客户端瓶颈在哪里，再进行下一步，不然测出来总是被客户端影响。

因此暂停补点/重跑正式矩阵，转入客户端诊断。

### 9.1 诊断方法

1. 代码审查 + 反汇编；
2. `sink`（服务端只读丢弃）vs 真实 echo；
3. `pidstat -t` 看每个 Worker 的 CPU 和绑核；
4. 增加 `--worker-weights`，验证 P/E 核不等权分片；
5. 用 `client_result.json` 和 server `process_cpu_pct` 交叉检查。

### 9.2 发现一：每事件 64 KiB 清零

原代码：

```cpp
void process_recv(...)
{
    std::array<char, 65536> buffer{};
    ...
}
```

反汇编确认每次调用都有：

- 64 KiB 栈分配；
- 每 4 KiB 栈探测；
- `memset(64 KiB)`。

修改为 Worker 复用一块接收缓冲，并把 buffer 传入 `process_recv`。600K 11B echo 客户端 CPU 从约 **4.43 核**降到约 **4.26 核**，改善约 4%。

### 9.3 发现二：P/E 核被平均分片

客户端 CPU：

```text
10                = 1 个 P-core
16,17,18,19       = 4 个 E-core
```

原逻辑：

```text
conns / workers
rate  / workers
```

每个 Worker 平均分配，但 P 核和 E 核能力不同。

600K 11B echo 的 `pidstat`：

| Worker | CPU | 状态 |
|---|---:|---|
| Worker 0 / CPU10 (P) | 约 30–43% | 大量空闲 |
| Worker 1 / CPU16 (E) | 95–97% | 饱和 |
| Worker 2 / CPU17 (E) | 96–100% | 饱和 |
| Worker 3 / CPU18 (E) | 93–95% | 饱和 |
| Worker 4 / CPU19 (E) | 94–96% | 饱和 |

进程总 CPU 约 4.15 核，`client_cpu_util=0.83`，平均指标看起来还没到 90%，但 **4 个 E 核 Worker 已经饱和，P 核 Worker 被浪费**。

这解释了为什么“总 CPU 没满 5 核，但 11B 上不去”。

### 9.4 sink vs echo

11B：

| 场景 | Offered | Actual/Goodput | 客户端 CPU |
|---|---:|---:|---:|
| sink 只发不收 | 600K | 600K | 3.10 核 |
| echo | 600K | 600K | 4.26–4.43 核 |
| sink 只发不收 | 1.2M | 1.2M | 4.35 核 |

结论：

- 发送路径本身能到 1.2M；
- 600K 时 send-only 只用了 3.1 核；
- 真实 echo 多消耗约 1.2–1.3 核，瓶颈在接收/回显匹配路径；
- 不是单纯的“发送 syscall 不够快”。

### 9.5 加权分片验证

新增：

```text
--worker-weights 3,1,1,1,1
```

含义：

- P Worker 拿 3 份 rate/连接；
- 4 个 E Worker 各拿 1 份；
- 权重不是 CPU 核数，而是按 P/E 实际能力校准。

11B echo 结果（诊断数据，未锁频）：

| Offered | Goodput | Ratio | 客户端 CPU | client_limited |
|---:|---:|---:|---:|---|
| 600K | 600K | 1.000 | 2.855 | false |
| 700K | 700K | 1.000 | 4.310 | false |
| 800K | 800K | 1.000 | 4.979 | true |
| 1.0M | 1.0M | 1.000 | 4.999 | true |
| 1.2M | 1.2M | 1.000 | 5.000 | true |

1.2M 点：

```text
P99 planned = 1.36 ms
client_cpu_cores = 5.0
server process_cpu_pct ≈ 310%
errors = 0
timeouts = 0
backpressure = 0
```

结论：

- 旧客户端的 650K 上限，主要不是服务端能力；
- 加权分片后 700K 仍不触发 `client_limited`；
- 800K/1M/1.2M 已到 5 核客户端 CPU 上限；
- 1.2M 仍保持 `qps_ratio=1.0`、P99 1.36 ms、服务端 310%；
- 因此 **旧 650K 是旧客户端的容量，不是 ReactorX 的服务端容量**。

> 注意：诊断没有锁频，当前系统还有 VS Code/Chrome 等负载；这些数字只用于定位方向，正式报告必须重新锁频并重跑。不能把 1.2M 直接写进正式结论。

### 9.6 全 E 核方案评估

用户提出：客户端是否干脆全部改用 E 核，统计上更简单。

实测配置：

```text
client CPUs = 16,17,18,19
workers = 4
11B raw-open echo
```

结果：

| Offered | Goodput | Ratio | 客户端 CPU | client_limited |
|---:|---:|---:|---:|---|
| 600K | 600K | 1.000 | 4.000 / 4 | true |

解释：

- 4 个 E 核同构，`client_cpu_util` 不再被 P/E 平均掩盖；
- 但 600K 已经打满 4 个 E 核，没有任何余量；
- 刚才 1P + 4E 的加权方案可以到 1.2M，纯 E 方案容量明显更低；
- 如果要用 8 个 E 核，就必须处理 Async 服务端 Worker 已占用 E12–15 的公平性问题，不能简单把 12–19 全给客户端。

结论：

- **纯 E 核适合做“干净的同构标定”**，但不适合用来追服务端容量；
- 如果正式报告优先讨论 Client/Serve 同构，建议固定 4E 客户端 + 4E 服务端，并把 11B 上限写成约 600K；
- 如果要继续找服务端上限，保留 1P + 4E 并使用 `--worker-weights` 更合理。

### 9.7 诊断结论

客户端瓶颈有两层：

1. **热路径每事件清零 64 KiB**；
2. **P/E 核能力不同，却按 Worker 数平均分片**，导致 E 核先饱和、P 核空转。

优先级：

- 先修复 64 KiB 清零（已做）；
- 再加权分片（已做）；
- 然后用锁频环境重跑标定，确定 `--worker-weights` 是否作为默认策略。

## 10. 当前代码状态

已修改（均在 `rebenchmark/` 内）：

```text
rebenchmark/src/client/client_main.cpp
```

- `process_recv` 不再每次创建/清零 64 KiB；
- 每个 Worker 复用 `kRecvBufSize` 接收缓冲；
- 新增 `--worker-weights`；
- 连接数和 offered rate 按权重分配；
- 默认权重仍为等权，保持旧行为可复现。

新增诊断脚本：

```text
rebenchmark/scripts/diagnose_client.py
```

诊断数据与汇总：

```text
rebenchmark/analysis/client_diag/
rebenchmark/analysis/client_diag/README.md
```

框架层 `include/`、`src/` 本轮没有再改。

## 11. 下一步

1. **锁频后重跑 11B 客户端标定**：
   ```text
   600K, 700K, 800K, 1.0M, 1.2M
   weights = 3,1,1,1,1
   ```
2. 每个点记录：
   - `qps_ratio`
   - `client_cpu_cores`
   - 每 Worker CPU / 绑核
   - `client_limited`
   - P99
   - server CPU/RSS
3. 确认 1.2M 是否稳定；如果 1.2M 是客户端硬上限，再决定：
   - 是否允许 `3,1,1,1,1` 作为正式客户端默认；
   - 是否补 HT 11 或调整 client CPU 集合（必须保持 Sync/Async 公平）。
4. 用新客户端重新做 A1/A2 11B 标定，再决定正式矩阵是否需要重跑。
5. 16K/64K 仍以服务端饱和为主，客户端修复不应改变其结论，但需要用新客户端复核有效点。
6. 火焰图仍待采集；当前 `perf_event_paranoid=4`，需要 root 或 CAP_PERFMON。
7. 更新 `docs/06`/`docs/07` 中“11B 650K 客户端上限”的表述，明确它是旧客户端的历史结果。

## 12. 文件索引

```text
rebenchmark/
├── docs/
│   ├── 01_client_design.md
│   ├── 02_server_business_design.md
│   ├── 03_detailed_test_plan.md
│   ├── 04_round2_lock_and_calibration.md
│   ├── 05_c3_echo_calibration.md
│   ├── 06_formal_analysis.md
│   ├── 07_pure_tcp_performance_report.md
│   └── 08_rebenchmark_process_log.md
├── scripts/
│   ├── diagnose_client.py
│   ├── plot_formal.py
│   └── ...
├── analysis/
│   ├── 20261212_014412/   正式数据图表与修正 summary
│   └── client_diag/       客户端瓶颈诊断
└── data/
    ├── 20261212_014412/formal/  第一次正式矩阵
    └── ...
```
## 13. 5E / 4E 多进程方案（2026-12-12）

### 13.1 用户提出的 HT 问题

本机只有 8 个 E 核：

```text
client 5E + async server 4E = 9E
```

如果客户端坚持 5E，Async Worker 必须借一个 P 核；早期配置把 client main 放 P10、
Async Worker 0 放 P11，形成 P10/P11 跨进程 HT。用户要求重新考虑 4E 多进程。

### 13.2 新方案

4E 多进程：

```text
client p0..p3 = E16,E17,E18,E19（每进程 1 worker）
server async  = P0,P2,P4,P6,8 + E12,E13,E14,E15
server sync   = P0,P2,P4,P6,8
```

- 客户端 4 个进程对应 4 个 E 核；
- Async 服务端保留完整 4E；
- P10/P11 不参与数据路径；
- 每轮结束、服务端停止后，聚合统计绑定 P10；
- 没有跨进程 HT。

5E 单进程仍作为容量/低延迟候选：

```text
client = E12,E16,E17,E18,E19；main=E12
server async = P0,P2,P4,P6,8 + P11,E13,E14,E15
```

### 13.3 独立实验目录

没有继续修改 `run_phase1.py`，而是新增：

```text
rebenchmark/experiments/client_4e_multi/run_single_round.py
rebenchmark/experiments/client_4e_multi/README.md
```

脚本支持 `4e_multi` 和 `5e_single` 两种配置，每个 case 只跑一次，预热 10 s、
采样 30 s；不锁频，由用户在 sudo 环境运行。

### 13.4 未锁频结果

4E 多进程，11B raw-open，200 conns，单次：

| Model | Offered | Goodput | Ratio | 客户端 CPU | P99 | Server CPU |
|---|---:|---:|---:|---:|---:|---:|
| sync | 600K | 600K | 1.000 | 4.000 | 1.11 ms | 238% |
| sync | 1M | 1M | 1.000 | 4.000 | 1.15 ms | 274% |
| sync | 2M | 2M | 1.000 | 4.000 | 1.50 ms | 224% |
| sync | 3M | 3M | 1.000 | 4.000 | 1.63 ms | 197% |
| async | 1M | 1M | 1.000 | 4.000 | 1.50 ms | 369% |
| async | 2M | 2M | 1.000 | 4.000 | 1.64 ms | 321% |
| async | 3M | 3M | 1.000 | 4.000 | 1.96 ms | 269% |

全部 `max_worker_cpu=1.000`、`client_limited=false`、错误/超时为 0。
4E 多进程并不是 600K 上限；本轮未锁频下能到 3M。

同一脚本、同一时间对比 5E 单进程：

| Config | Model | Offered | Ratio | Client CPU | P99 |
|---|---|---:|---:|---:|---:|
| 4e_multi | sync | 2M | 1.000 | 4.0 | 1.50 ms |
| 5e_single | sync | 2M | 1.000 | 5.0 | 1.09 ms |
| 4e_multi | sync | 3M | 1.000 | 4.0 | 1.63 ms |
| 5e_single | sync | 3M | 1.000 | 5.0 | 1.33 ms |
| 4e_multi | async | 2M | 1.000 | 4.0 | 1.64 ms |
| 5e_single | async | 2M | 1.000 | 5.0 | 1.26 ms |
| 4e_multi | async | 3M | 1.000 | 4.0 | 1.96 ms |
| 5e_single | async | 3M | 1.000 | 5.0 | 1.57 ms |

### 13.5 结论与下一步

- 4E 多进程和 5E 单进程都避开 HT；
- 4E 多进程给 Async 服务端保留完整 4E，资源划分更直观；
- 4E 多进程只用 4.0 核，但 3M 时余量很小，锁频后可能先受限；
- 5E 单进程 P99 更低，单进程直方图更精确，但 Async 要借 P11；
- 4E 多进程的 A1 `conns=1` 不能平均分给 4 个进程，正式 runner 需要
  `min(4, conns)` 个进程；当前实验脚本只覆盖 open-loop 200 conns；
- 第二轮锁频复测（13.7）后，正式推荐改为 5E 单进程；4E 保留为备选；
- 正式矩阵仍必须全量重跑（旧客户端数据不可复用）；
- 单轮筛查设置：`--reps 1 --a2-reps 1 --a3-reps 1`；
- 详见 `docs/09_5e_ht_final_plan.md`。

### 13.6 锁频运行命令

```bash
sudo python3 rebenchmark/experiments/client_4e_multi/run_single_round.py \
  --configs 4e_multi,5e_single --models sync,async \
  --rates 600000,1000000,2000000,3000000
```

### 13.7 锁频复测（20261212_123409，用户确认）

用户确认这轮在锁频环境运行。16 个 case 全部完成，`failed=0`，
11B raw-open，200 conns，单次。4E 和 5E 的 3M 结果：

| Config | Model | 3M P99 | 3M 客户端 CPU | 3M max worker | 3M 背压 |
|---|---|---:|---:|---:|---:|
| 4e_multi | sync | 1.204 ms | 4.0 | 1.000 | 16,284 |
| 5e_single | sync | 0.968 ms | 5.0 | 1.000 | 0 |
| 4e_multi | async | 1.476 ms | 4.0 | 1.000 | 100,100 |
| 5e_single | async | 1.152 ms | 5.0 | 1.000 | 0 |

- 16/16 成功，`qps_ratio` 均在 `0.99994–0.99998`；
- 5E 的 P99 全面更低，3M 没有背压；
- 4E 只用 4.0 核，但 3M 时发送队列打满，已经接近客户端容量边缘；
- **正式矩阵推荐 5E 单进程**；4E 作为少占一个 E 核的备选；
- 这轮目录没有保存当轮 `env.json`；当前 `governor=powersave`、
  `no_turbo=0` 是测试结束后的恢复状态，不能作为测量时快照。锁频状态
  以用户确认为准。脚本已补 `env.json`（start/end 的 governor、
  no_turbo、每 CPU 频率/拓扑）以及 `backpressure_ratio`、
  `send_queue_max` 字段，正式矩阵必须保留这些文件。


## 14. 连接数实验与统一 campaign 目录（2026-12-12）

### 14.1 用户要求

吞吐/延迟实验和连接数实验必须分开：

- 两个实验使用独立矩阵、独立结果目录；
- 可以由一个 campaign 脚本顺序驱动；
- 时间戳目录下分：

```text
data/<timestamp>/throughput_latency/
data/<timestamp>/connscale/
```

- 记录项目 log；
- 本轮不测服务端事件循环延迟；
- 百万连接后续单独做。

### 14.2 连接数矩阵

固定：

```text
sync + raw + 16 KiB + raw-open
depth  = 32
warmup = 10 s
duration = 30 s
```

矩阵：

```text
rates = 50K, 100K, 150K, 200K chunks/s
conns = 50, 100, 500, 1000, 2000
reps  = 3
cases = 60
```

最低 50 连接的原因：`50 × 32 = 1600` 总在途窗口，能覆盖约 700 的在途需求；
10 连接只有 320，会先被客户端窗口限制。最高只到 2000：5000 在 200K 下
出现 `client_limited=true`，已从矩阵移除；百万连接不在本轮。

### 14.3 实现

新增：

```text
rebenchmark/scripts/run_connscale.py
rebenchmark/scripts/analyze_connscale.py
rebenchmark/scripts/plot_connscale.py
rebenchmark/scripts/run_experiments.py
rebenchmark/docs/12_connection_scaling.md
```

`run_experiments.py` 顺序调用：

```text
run_phase1.py  -> throughput_latency, 158 cases
run_connscale.py -> connscale, 60 cases
```

两个子 runner 各自启动/停止 `CpuLock`，没有嵌套锁频，也没有后台调度。

### 14.4 统计字段

服务端 `server_stats.jsonl` 增加：

```text
server_conns_established
server_tcp_tx_queue_kb
server_tcp_rx_queue_kb
```

通过 `/proc/net/tcp` 按服务端监听端口过滤 ESTABLISHED socket，读取
`tx_queue:rx_queue`。Sync 没有 Worker 队列，因此 `worker_queue_max=0`。

客户端 `client_result.json` 增加：

```text
measure_start_ns
measure_end_ns
```

runner 用它们筛选服务端统计窗口，排除 10 s warmup。

没有修改 `EventLoop` 或 ReactorX 框架。

### 14.5 已做验证

dry-run：

```text
run_phase1 --dry-run       -> 158 cases
run_connscale --dry-run    -> 60 cases
run_experiments --dry-run  -> 两个 plan 都生成
```

无 root 的技术冒烟（未锁频，只验证字段和建连，不作为性能结论）：

```text
5000 conns @50K:
  client_limited = false
  qps_ratio       = 0.9996
  errors/timeouts = 0
  server_conns_established = 5000
  server_fds      = 5016
  server_rss_mb   = 105
  tx/rx queue 字段有值
```

锁频冒烟结果（2026-12-12 18:59–19:01）：

```text
5000 conns @50K:
  qps_ratio = 0.9996, client_limited=false, errors/timeouts=0

50 conns @250K:
  qps_ratio = 0.911, client_limited=true
  P99 991 ms, backpressure_ratio 47.27, client CPU 5/5

5000 conns @250K:
  qps_ratio = 0.779, client_limited=true
  P99 1.05 s, client CPU 5/5, server tx queue 85 MB
```

50 连接是客户端在途窗口先受限；5000 连接是 5E 客户端 CPU 先饱和。两者都
不能归因于服务端，250K 档位因此不进入正式矩阵。

矩阵调整为 4 个 rate：`50K/100K/150K/200K`，仍为 5 个连接档位、3 reps，
共 60 cases。还需补 50@200K、2000@200K 两条锁频冒烟后才能跑正式矩阵。

200K 补充冒烟（2026-12-12 19:10–19:12）：

```text
50 conns @200K:
  qps_ratio = 0.999958, client_limited=false, P99=1.744 ms

5000 conns @200K:
  qps_ratio = 0.974782, client_limited=true
  P99=1.04 s, client CPU=4.90/5, server tx queue=85 MB
```

50@200K 通过；5000@200K 仍然是客户端先受限。5000 因此从矩阵移除，最高连接数
改为 2000，正式矩阵保持 4 rates × 5 conns × 3 reps = 60 cases。

2000@200K 补测（2026-12-12 19:21）：

```text
qps_ratio       = 1.000
client_limited  = false
P99             = 11.14 ms
client CPU      = 4.095 / 5
server CPU      = 283%
server tx queue = 39.6 MB
server fds      = 2016
```

这条通过，60 点正式矩阵可以开始。`run_connscale` 的 tx queue 异常上限已从
4 MiB 调整为 64 MiB；2000@200K 的约 40 MiB 属于本次连接数实验要观察的队列成本，
不应被误判为测试失败。

### 14.6 下一步

```bash
# 锁频冒烟：50/200K、2000/50K、2000/200K
sudo python3 rebenchmark/scripts/run_smoke.py ...

# 两个实验顺序执行（已就绪，尚未启动）
sudo python3 rebenchmark/scripts/run_experiments.py \
  --reps 1 --a2-reps 1 --a3-reps 1 \
  --conn-reps 3
```

正式结果分别落在：

```text
data/<timestamp>/throughput_latency/
data/<timestamp>/connscale/
```

连接数分析：

```bash
python3 rebenchmark/scripts/analyze_connscale.py \
  --run-dir data/<timestamp>/connscale
```
## 15. 完整 campaign 20261213_000750 与 4-sub 瓶颈判断（2026-12-13）

### 15.1 执行完整性

用户执行了完整 campaign：

```text
rebenchmark/data/20261213_000750/
started_at  = 2026-12-13T00:07:50
finished_at = 2026-12-13T02:38:57
returncode  = 0
```

| 子实验 | 时间 | case 数 | 结果 |
|---|---|---:|---|
| throughput_latency | 00:07:50–01:57:18 | 158 | 124 valid / 34 invalid |
| connscale | 01:57:18–02:38:57 | 60 | 60 valid |

`env.json` 记录 `governor=performance`、`no_turbo=0`、
`scaling_max_freq=4700000`、`perf_event_paranoid=4`。

### 15.2 数据结论

- 158 个吞吐/延迟 case 全部返回 0，`errors=0`、`timeouts=0`；
- 34 个无效点全部带 `client_limited`，其中 30/34 的客户端 CPU ≥ 0.99；
- 60 个连接数 case 全部 valid；
- 11 B raw-open 3M 有效，P99 约 0.94–1.14 ms，但客户端 5/5，服务端只有 223–369%；
- 16 KiB raw-open 的有效上沿约 250K，300K 失效；
- 64 KiB raw-open 的有效上沿约 60–70K，100K 失效；
- 64 KiB c100 → c500 出现吞吐下降约 30%、P99 从约 1 ms 升到 7–10 ms，而客户端 CPU 仍低于 0.86。

### 15.3 汇总口径问题

`summary.json` / `summary.md` 当前显示 `97 valid / 61 invalid`。  
这是 `analyze.py` 旧规则 `client_cpu_util >= 0.90` 覆盖后的结果。

`results.csv` 中的 runner 判定才是本轮正式口径：

```text
158 total / 124 valid / 34 invalid
```

相差的 27 个点是 CPU 100% 但完成目标的 case。后续报告统一引用
`docs/13_formal_matrix_analysis_20261213.md`，不再把旧 summary 当作正式判定。

### 15.4 服务端 4-sub 推断

当前服务端固定：

```text
1 MainReactor + 4 SubReactor
main = P0
sub  = P2, P4, P6, P8
```

长连接建立后 main 只处理 accept 和分发，数据面由 4 个 SubReactor 承担。
16 KiB/64 KiB 的多个有效点服务端进程 CPU 稳定在约 400%，且客户端 CPU
仍有明显余量：

```text
A1 sync raw 64K c100: 101.3K qps, P99 1.072 ms, server 400%, client 0.783
A1 sync raw 64K c500:  69.3K qps, P99 7.360 ms, server 400%, client 0.631
B1 sync frame 64K c100: 85.3K qps, P99 1.264 ms, server 400%, client 0.634
B1 sync frame 64K c500: 59.4K qps, P99 8.448 ms, server 400%, client 0.549
```

初步判断：400% 是当前 4-sub 配置的数据面容量上限，不是 ReactorX 的绝对
上限。当时数据还只有进程级 CPU，不能证明每个 sub 都 100%；§15.7 的补充
实验已经补上每 CPU / 每线程证据。

### 15.5 用户决策

用户明确：

- 不做 5-sub；
- 不再做扩展性实验；
- 之前 16-sub + 上层业务达到百万吞吐，但环境不同，只作为历史参考，
  不作为本轮证据。

因此本轮不修改框架，不调整 4-sub 配置，只增加一个服务端瓶颈补充实验。

### 15.6 下一步

已准备：

```text
rebenchmark/docs/13_formal_matrix_analysis_20261213.md
rebenchmark/docs/14_server_bottleneck_proof.md
rebenchmark/scripts/per_cpu_monitor.py
rebenchmark/scripts/run_server_boundary.py
rebenchmark/scripts/analyze_server_boundary.py
```

补充实验：

```text
9 个点 × 3 reps = 27 cases
warmup 10 s, duration 30 s
5E client, 4-sub sync server
```

目标是证明：

1. 4 个 SubReactor 各自接近 100%；
2. main 接近 0%；
3. 客户端 CPU 仍有明显余量；
4. 64 KiB c100 → c500 的吞吐/P99 退化发生在服务端饱和之后。

补充实验已执行，结果见 15.7。
### 15.7 补充实验结果（20261213_120656）

用户执行了 9 点 × 3 reps 的服务端瓶颈实验：

```text
rebenchmark/data/20261213_120656/server_boundary/
27 cases
```

结果：

```text
25 valid / 2 invalid
18 proof cases, 18 valid
strict proof pass (client < 0.85) = 15/18
all 18 proof cases: 4/4 SubReactors >= 90%
all 18 proof cases: main = 0%
client CPU range: 0.548–0.864
```

证明点：

```text
raw pingpong 64K c100: 100.7–102.6K qps, P99 1.056–1.088 ms, client 0.778–0.781
raw pingpong 64K c500:  69.3–69.5K qps, P99 7.360–7.424 ms, client 0.630–0.636
frame single 64K c100:  85.4–85.8K qps, P99 1.248 ms, client 0.642–0.649
frame single 64K c500:  59.2–59.6K qps, P99 8.448–8.576 ms, client 0.548–0.553
raw pingpong 16K c500:  276.1–277.5K qps, P99 1.872–1.888 ms, client 0.858–0.864
frame single 16K c500:   230.9–231.7K qps, P99 2.240–2.272 ms, client 0.747–0.749
```

所有证明点的 4 个 SubReactor 都约 100%，main 为 0%，服务端总 CPU 约
400.3–400.5%。

3 个 strict no 都是 raw pingpong 16K c500，客户端 CPU 0.858–0.864 略高于
0.85；不是 SubReactor 未饱和。因此报告同时给出：

```text
15/18 strict proof pass
18/18 4-sub saturated
```

控制点：

```text
11B 3M:       3/3 valid, server 227–245%, client 1.0, 0/4 saturated
16K 250K:     2/3 valid, valid server 276–303%, client 0.698–0.745, 0/4
64K 70K:      2/3 valid, valid server 299–301%, client 0.530–0.531, 0/4
```

16K 250K 和 64K 70K 各有 1 次 rep 进入 server 400% / client 1.0，说明控制点
本身离边界很近；11B 3M 稳定在 227–245%，说明 3M 小包不是 4-sub 上限。

结论：

> 当前 `1 main + 4 sub` 配置在 16 KiB/64 KiB 高负载下，瓶颈是 4 个
> SubReactor；64 KiB c100 → c500 的退化发生在服务端饱和之后，不是客户端
> CPU 先饱和。400% 是该配置的容量边界，不是 ReactorX 框架的绝对上限。

用户查看结果后确认：推测成立。

结果文档：

```text
rebenchmark/docs/13_formal_matrix_analysis_20261213.md
rebenchmark/docs/14_server_bottleneck_proof.md
```

### 15.8 火焰图基线（20261213_perf_fp，重新采集）

2026-12-13 22:03–22:09，在框架和 benchmark 都使用
`-O2 -g -fno-omit-frame-pointer` 的构建下，重新采集了默认 8 个 case；
`raw_11b_sync_2m` 因首次采集端口冲突，于 22:53–22:54 在 19100 端口补采：

```text
raw_11b_sync_2m
raw_11b_async_2m
raw_16k_sync_250k
raw_16k_async_250k
raw_64k_sync_70k
raw_64k_async_70k
frame_64k_sync_d4_50k
frame_64k_async_d4_60k
```

上一轮 `20261213_perf_baseline` 的框架库没有 `-g` /
`-fno-omit-frame-pointer`，调用链不可用，已作废。

采集结果：

```text
8 个 case 均有完整 perf/SVG；raw_11b_sync_2m 首次 Bind failed，22:53 在 19100 补采成功。
有效吞吐点：16K sync、64K sync、frame 64K sync、frame 64K async。
raw_11b_sync：client 5.0 核，已满核；qps_ratio 1.000，但只能作路径观察。
raw_11b_async：client 4.997 核，已满核。
raw_16k_async / raw_64k_async：client_limited，qps_ratio 0.795 / 0.702。
```

服务端 CPU 中位数（约 40 个 1 s 统计点）：

```text
16K sync:       278.7%
64K sync:       299.1%
frame 64K sync: 226.8%
frame 64K async:345.5%
raw_11b_sync:   281.1%（client 5.0 核满核，不能外推服务端上限）
raw_11b_async:  393.2%（client 满核，不能外推服务端上限）
```

线程分布：

```text
sync:  main ≈0.1%，4 个 Sub 各约 25%
async: main ≈0.1%，4 个 worker 各约 19%–21%，4 个 Sub 各约 3%–9%
```

长连接稳态下 main 仍基本不参与数据面；本轮没有 connect-churn，因此不能
据此评价 `MainReactor` 批量分发。

完整栈下最关键的修正：

```text
11B sync: on_send 56.21%，on_read 28.72%，__memmove 0.16%，
          epoll_ctl 10.93%，entry_SYSCALL_64 85.92%
64K sync: on_read 79.01% inclusive（上一轮误读为 51.73%）
64K sync: __memmove 25.53% self
          其中 send_operation 8.21%
          其中 on_read 的 resize/append 4.12%
          其中 publish_stream / ByteStream 生命周期附近 7.92%
64K sync: _copy_to_iter 7.95% + _copy_from_iter 3.25% ≈ 11.2% self
16K sync: on_read 72.97%，__memmove 11.99%，内核/用户拷贝约 10.3%
```

`__memmove` 的深层内联仍有噪声（例如 `~ByteStream -> ~basic_string` 不应
调用 memmove），因此不能把 25.53% 全部逐字节归到某个源码复制点；但
`send_operation` 和 `on_read` 的 `recv_buf.resize` 已经有明确上层调用点。

11B sync 的形态与大包不同：`__memmove` 只有 0.16%，成本集中在
`on_send` / `__libc_send`、`on_read` / `__libc_read`、`epoll_ctl` 和
`entry_SYSCALL_64`。因此小包路径不是用户态拷贝瓶颈；客户端此时也已满核，
只能用于路径观察。

async 的 folded 总权重只有 perf period 的 75%–85%，部分样本没有可用栈；
async 数据只作路径观察，不能和 sync/frame 做精确百分比比较。

详细分析见：

```text
rebenchmark/docs/16_flamegraph_baseline.md
```
