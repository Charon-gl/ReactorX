# 正式矩阵结果分析

> 图表版完整报告见 `docs/07_pure_tcp_performance_report.md`。
>
> 后续客户端诊断见 `docs/08_rebenchmark_process_log.md`：本文的 11 B 约 650K 是旧客户端（等分 Worker + 每事件 64 KiB 清零）的历史上限；修复后 5E 单进程和 4E 多进程的首次诊断都到 3M，但那次未锁频；第二轮 16 点锁频复测已完成（用户确认），5E 的 P99 更低且 3M 无背压，因此正式矩阵推荐 5E 单进程，4E 多进程保留为备选。诊断数据仍不能直接替换本文正式数据；详见 `docs/09_5e_ht_final_plan.md`；火焰图采集见 `docs/10_flamegraph_collection.md`。

数据目录：

```text
rebenchmark/data/20261212_014412/formal/
```

## 1. 执行完整性

```text
计划 case:       288
实际 result:     288
returncode 0:   288 / 288
errors:         0
timeouts:       0
```

矩阵分布：

```text
A1:  40
A2:  38
A3:  54
B1:  36
B2: 120
```

环境：

```text
governor          performance
no_turbo          0
scaling_max_freq  4700000
```

服务端 RSS 最大约 192 MB，没有出现 sink 标定中 GB 级内存增长。

## 2. 有效性修正

原始 `summary.md` 使用客户端旧判定，把 `frame-pipeline` 的 depth 窗口 backpressure 当成客户端受限，得到：

```text
valid = 219 / 288
```

修正后：

```text
frame-pipeline 的 depth 窗口满属于模式本身，不计入客户端容量
valid = 247 / 288
invalid = 41
```

分布：

| Phase | 总数 | 有效 | 无效 |
|---|---:|---:|---:|
| A1 | 40 | 22 | 18 |
| A2 | 38 | 36 | 2 |
| A3 | 54 | 54 | 0 |
| B1 | 36 | 21 | 15 |
| B2 | 120 | 114 | 6 |

41 个无效点的原因：

- 35 个仅 `client_limited`；
- 6 个同时 `client_limited + qps_ratio<0.98`。

无效点全部是客户端/负载边界，不是错误或超时。

重新生成正式目录下的汇总：

```bash
sudo python3 rebenchmark/scripts/analyze.py \
  --run-dir rebenchmark/data/20261212_014412/formal
```

说明：`formal/summary.md` 是正式 run 结束时由旧判定生成的，当前仍是 219/288；上面命令会用修正后的 247/288 覆盖它。原始 `results.csv` 不改动。

## 3. A1：Raw Ping-Pong

### 11 B

| conns | sync QPS | async QPS | 客户端 CPU | 结论 |
|---:|---:|---:|---:|---|
| 1 | 104K | 64K | 0.33–0.56 | 有效 |
| 100 | 635K | 642K | 1.00 | 客户端受限 |
| 500 | 646K | 655K | 1.00 | 客户端受限 |
| 800 | 648K | 654K | 1.00 | 客户端受限 |

结论：

- 当前客户端 11B 闭环上限约 **650K**；
- 100/500/800 conns 已全部客户端饱和；
- 旧数据 800K 本轮没有复现，不能把 650K 写成服务端容量；
- 1 conn 时 sync 约 104K、async 约 64K，属于单连接 RTT 基线。

### 16 KiB

| conns | sync QPS | async QPS | 客户端 CPU | 结论 |
|---:|---:|---:|---:|---|
| 1 | 57K | 39K | 0.26–0.37 | 有效 |
| 100 | 360K | 321K | 0.93–0.98 | 客户端受限 |
| 500 | 284K | 246K | 0.89–0.97 | async 有效，sync 受限 |

16K 在 100 conns 已经接近客户端 CPU 上限；500 conns 的 sync 也超过 90%，async 500 略低 CPU，保留为有效点。服务端 CPU 接近 400%，16K 的闭环上限大约在 **250–360K**。

### 64 KiB

| conns | sync QPS | async QPS | 客户端 CPU | P99 | 结论 |
|---:|---:|---:|---:|---:|---|
| 1 | 21.7K | 17.0K | 0.24–0.31 | 53–66 µs | 有效 |
| 100 | 100K | 89K | 0.72–0.85 | 1.1–1.4 ms | 有效 |
| 500 | 69K | 60K | 0.60 | 7.4–9.2 ms | 有效但延迟明显上升 |

64K 是明确的带宽/拷贝瓶颈，连接数从 100 增到 500 后吞吐下降、P99 上升到 7–9 ms。

## 4. A2：Raw Open-loop Saturation

### 11 B

100K–600K 全部有效：

| rate | sync QPS | async QPS | 客户端 CPU | P99 | 结论 |
|---:|---:|---:|---:|---:|---|
| 100K | 100K | 100K | 0.23–0.26 | 3.0–3.2 ms | 有效 |
| 300K | 300K | 300K | 0.47–0.62 | 1.7–2.4 ms | 有效 |
| 500K | 500K | 500K | 0.86–0.89 | 1.1–1.4 ms | 有效 |
| 600K | 600K | 600K | 0.89 | 1.2–1.3 ms | 有效，接近客户端上限 |

11B 在 600K 仍然没有进入 Goodput 平台，客户端 CPU 已到 89%；服务端 CPU 约 188%–220%。结论是 **11B raw 的客户端上限约 650K，服务端 saturation 未测到**。

### 16 KiB

| rate | sync QPS | async QPS | 客户端 CPU | 服务端 CPU | RSS | 结论 |
|---:|---:|---:|---:|---:|---:|---|
| 100K | 100K | 100K | 0.35–0.36 | 132–195% | 20–23 MB | 有效 |
| 200K | 200K | 200K | 0.66–0.68 | 231–353% | 25–28 MB | 有效 |
| 250K | 250K | 250K | 0.84–0.86 | 294–418% | 25–27 MB | 有效，接近上限 |
| 300K | 233K | 210K | 0.98–1.00 | 400–520% | 156–173 MB | 无效，overload |

16K 的稳定平台在 **250K 左右**。300K 时 qps_ratio 掉到 0.70–0.78，P99 约 1 秒，RSS 涨到 156–173 MB，属于服务端过载。

### 64 KiB

| rate | sync QPS | async QPS | 客户端 CPU | 服务端 CPU | 结论 |
|---:|---:|---:|---:|---:|---|
| 40K | 40K | 40K | 0.35–0.33 | 183–243% | 有效 |
| 60K | 60K | 60K | 0.47–0.45 | 264–334% | 有效 |
| 70K | 70K | 70K | 0.55 | 301–390% | 有效，未到平台 |

64K 到 70K 仍然 qps_ratio=1.0、零错误、RSS 约 30 MB，客户端 CPU 只有 55%；**64K 的 raw saturation 还没找到**。B1 frame 路径在 64K 约 85K 已经出现服务端 CPU 640% 左右，说明 64K 的真实上限可能在 80K–90K 附近。

## 5. A3：Raw SLO

A3 全部 54 个点有效，重复 3 次：

| Payload | 最高有效 rate | P99 范围 | 结论 |
|---|---:|---:|---|
| 11 B | 500K | 1.15–1.38 ms | 5 ms 内 |
| 16 KiB | 250K | 2.75–2.78 ms | 5 ms 内 |
| 64 KiB | 50K | 1.49–1.78 ms | 5 ms 内 |

当前所有 A3 点都远低于 5 ms SLO，**5 ms 边界还没有被找到**；11B 和 64K 需要更高 rate 才能定位 SLO 边界，16K 的 SLO 边界在 250K–300K 之间，但 300K 已经 server overload。

## 6. B1：Frame Single-flight

- 11B frame single 与 A1 基本一致，约 **640K**；
- 11B 100/500 conns 客户端 CPU 100%，客户端受限；
- 16K 10 conns 有效，100 conns 客户端 CPU 93%–96% 受限，500 conns 有效；
- 64K 10/100/500 conns 均有效，QPS 约 **87K / 84K / 55K**；
- B1 async 64K 服务端 CPU 最高约 **644%**，是本次最高服务端 CPU 点；
- frame single 相比 raw A1 的协议增量主要体现在高 payload 的服务端 CPU 和吞吐下降。

## 7. B2：Frame Pipeline

修正 pipeline backpressure 判定后，B2：

```text
114 / 120 有效
```

只有 6 个真正无效：

- async 11B depth=1 @500K：客户端 CPU 0.903（2 次重复）；
- 64K depth=16 @60K：sync/async 两种模型共 4 次，qps_ratio 0.65–0.74，P99 约 1 秒，RSS 157–192 MB。

结论：

- 11B/16K 在 depth 1/4/16/64 下都能维持 offered rate；
- 64K depth 1/4 可以到 60K；
- 64K depth 16 在 60K 过载；
- depth 1 的 backpressure 是指令窗口满，不是客户端容量问题；
- pipeline 的主要风险是 **高 payload + 高 depth + 高 rate**，不是单纯客户端 CPU。

## 8. 主要结论

1. **A3 全部有效**，三种 payload 在 5 ms SLO 内都还有余量。
2. **16K 的饱和点最清楚**：250K 有效，300K 过载。
3. **11B 是客户端上限**：约 650K，服务端没有饱和；不能把 650K 写成服务端容量。
4. **64K raw 到 70K 仍未饱和**，需要补 80K/90K/100K 才能找到 plateau。
5. **B2 depth 1 的 backpressure 是正常窗口行为**，旧汇总把它误判成了客户端受限。
6. 本次所有有效/无效点都没有错误、超时；最大 RSS 192 MB，没有异常内存增长。

## 9. 建议补充点

如果要把正式报告补完整，建议只补少量点：

```text
A2 11B: 650K, 700K
A2 64K: 80K, 90K, 100K
A3 11B: 550K, 600K
A3 64K: 55K, 60K
```

这些点用于确认 11B 客户端上限、64K 服务端 plateau 和 SLO 边界；现有 A1/A2/A3/B1/B2 主矩阵已经完整可复现。