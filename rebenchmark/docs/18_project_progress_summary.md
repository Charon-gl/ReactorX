# ReactorX 纯 TCP 重做 Benchmark 项目推进总结

> 范围：从决定重做 `rebenchmark`，到 2026-12-13 完整 campaign、
> 4-sub 边界证明和 frame-pointer 火焰图。
>
> 记录原则：只写已执行的事实和数据；旧结果与新结果分开；
> 不把某个场景的结论外推到其他机器或拓扑。

## 0. 一句话

先把测试从旧业务/HTTP 结果中拆出来，建立纯 TCP 的 raw/frame、sync/async
矩阵；再修复客户端和锁频问题；随后完成 158 + 60 的完整 campaign，
用每 CPU 监测证明 16 KiB/64 KiB 高负载受 4 个 SubReactor 限制，
最后用火焰图定位到 11 B 的 syscall/epoll 路径和 16 KiB/64 KiB 的
`on_read` / `memmove` 热点。

## 1. 项目目标

本阶段回答的是 ReactorX 纯 TCP 数据路径问题，不评估 HTTP 或上层业务：

| 编号 | 问题 | 对应实验 |
|---|---|---|
| Q1 | Raw TCP 最大稳定处理能力 | A1 Ping-Pong、A2 Raw Saturation |
| Q2 | 延迟约束下的有效吞吐 | A3 SLO |
| Q3 | 固定帧处理增加多少成本 | A1 vs B1 |
| Q4 | Sync / Async 的成本与收益 | A2/A3、A1/B1 |
| Q5 | payload 大小如何影响性能 | 11 B / 16 KiB / 64 KiB |
| Q6 | pipeline depth 如何影响吞吐和延迟 | B2 |

## 2. 阶段推进

| 时间 | 阶段 | 完成内容 | 结果/产物 |
|---|---|---|---|
| 2026-12-12 00:30–01:22 | 环境、正确性、标定 | 修 CPU 亲和性、TCP 读缓冲；正确性、sink、C3 echo 标定 | 旧客户端 11 B 约 638K；确定正式网格 |
| 2026-12-12 01:44–02:00 | 第一次正式矩阵 | 288 case | 247 valid / 41 invalid；11 B 约 650K 被记录为旧客户端上限 |
| 2026-12-12 09:46 | 图表与报告 | 生成 9 张图 | `docs/07`、旧 run `20261212_014412` |
| 2026-12-12 10:00–12:00 | 客户端瓶颈诊断 | 64 KiB 每事件清零、P/E 平均分片 | 修复后诊断可到 1.2M；后续 5E 复测到 3M |
| 2026-12-12 12:00–12:34 | 5E / 4E 方案 | 纯 E 核诊断后，5E 单进程与 4E 多进程锁频对照 | 16 点复测推荐 5E，4E 保留备选 |
| 2026-12-12 18:59–19:21 | 连接数冒烟 | 50/2000 连接、200K 档 | 固定矩阵 4 rate × 5 conns × 3 reps |
| 2026-12-13 00:07–02:38 | 完整 campaign | 158 吞吐/延迟 + 60 连接数 | 124/34 + 60/60 |
| 2026-12-13 12:06–12:25 | 4-sub 边界证明 | 9 点 × 3 reps | 27 case，25 valid；18/18 proof 4-sub 饱和 |
| 2026-12-13 22:03–22:54 | 火焰图 | frame pointer 重采 8 case；11 B sync 补采 | 8/8 有 perf/SVG |

## 3. 关键决策

1. **测试对象改为纯 TCP。** 旧结果混入 HTTP/业务层，不能单独回答
   ReactorX 数据路径；`rebenchmark` 保留 raw 和固定帧两条路径。
2. **固定 CPU 资源，Sync/Async 公平对照。** 服务端固定 4 个 SubReactor，
   客户端最终采用 5E 单进程；服务和客户端都显式绑核，避免线程漂移。
3. **不把客户端上限写成服务端容量。** 旧 11 B 650K、后 3M 都先看客户端
   CPU 是否满核；无效点统一标注 `client_limited`。
4. **先诊断客户端，再决定正式重跑。** 发现 64 KiB 清零和 P/E 平均分片后，
   不用旧客户端结果直接下结论，而是修复后重新锁频验证。
5. **不做 5-sub / 扩展性实验。** 用户已明确本轮不做配置扩展；只补一个
   4-sub 瓶颈证明实验，避免把“当前配置边界”说成“框架绝对上限”。
6. **火焰图只在最后做归因。** 吞吐/延迟和 4-sub 证明先完成；火焰图用于
   解释 CPU 时间去向，不反过来修改测试或业务。

## 4. 交付物

```text
rebenchmark/docs/
├── 01–03   客户端、服务端、测试方案
├── 04–07   锁频、标定、第一次正式矩阵和旧报告
├── 08      重做过程记录
├── 09      5E/4E 方案
├── 10      火焰图采集方案
├── 11      执行手册
├── 12      连接数实验
├── 13      20261213 完整矩阵分析
├── 14      4-sub 瓶颈证明
├── 16      frame-pointer 火焰图基线
├── 17      性能测试与瓶颈总结
└── 18      本文件

rebenchmark/scripts/
├── run_phase1.py / run_connscale.py / run_experiments.py
├── analyze.py / plot_formal.py
├── per_cpu_monitor.py
├── run_server_boundary.py / analyze_server_boundary.py
├── collect_flamegraph.py
└── plot_summary_20261213.py
```

数据目录：

```text
rebenchmark/data/20261212_014412/formal/          第一次正式矩阵
rebenchmark/data/20261213_000750/                 完整 campaign
rebenchmark/data/20261213_120656/server_boundary/ 4-sub 边界证明
rebenchmark/analysis/flamegraph/20261213_perf_fp/ frame-pointer 火焰图
rebenchmark/docs/figures/20261213_summary/        本次总结图表
```

## 5. 最终结果

- 吞吐/延迟：158 case，124 valid / 34 invalid；
- 连接数：60/60 valid；
- 所有 case：`returncode=0`、`errors=0`、`timeouts=0`；
- 34 个无效点全部是客户端/负载边界，不是服务端错误；
- 11 B 3M 完成，但客户端 5/5，服务端 223%–369%，不是服务端容量；
- 16 KiB 250K 有效，300K 失效；
- 64 KiB sync 70K 有效，async 70K 失效，100K 两者失效；
- 16 KiB/64 KiB 高负载点服务端约 400%；18/18 proof case 为
  4/4 SubReactor ≥90%、main=0%；
- 火焰图：11 B sync 的 `__memmove=0.16%`，主要是 syscall/epoll；
  16 KiB/64 KiB sync 的 `__memmove` 分别为 11.99% / 25.53% self，
  `on_read` 分别为 72.97% / 79.01%；64 KiB 的 send 侧拷贝归因 8.21%，
  read 侧扩容/拷贝归因更大，但 `on_read` 是 inclusive，不能全部算成拷贝。

## 6. 边界与未做事项

- 不外推到其他 CPU 拓扑、其他机器、其他 ReactorX 配置或其他业务；
- 不把 400% 写成 ReactorX 的绝对上限；
- 不把 3M 小包写成服务端最大能力；
- 不用单次 P99 代替统计结论；连接数实验已显示重复间尾延迟离散；
- 不做 5-sub、扩展性或优化实现实验；
- 本轮性能分析/火焰图阶段没有修改框架 `include/` 或 `src/`；
  早期重做阶段只做过已确认的 CPU 亲和性和 TCP 读缓冲修正，见
  `docs/08_rebenchmark_process_log.md` §3。

## 7. 当前状态

本轮性能分析闭环完成：

```text
测试问题 -> 正式数据 -> 有效性判定 -> 4-sub 证明 -> 火焰图热点
```

项目周期到这里可以结束在“找到瓶颈、记录证据”这一步；后续是否针对
某个热点做代码改造，是新的实现决定，不由本文自动推出。