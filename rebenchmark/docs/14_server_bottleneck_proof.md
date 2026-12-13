# 服务端 4-sub 瓶颈补充实验

> 状态：已执行（`20261213_120656`），初测结果支持 4-sub 瓶颈推测
> 目标：证明当前 `1 main + 4 sub` 配置在 16 KiB / 64 KiB 高负载下，瓶颈在 4 个 SubReactor，而不是客户端
> 约束：不修改 ReactorX 框架；不做 5-sub；不做扩展性实验；不重跑完整 158 点

## 0. 背景

完整矩阵 `rebenchmark/data/20261213_000750/` 的有效结果中，出现了两组现象：

1. 11 B raw-open 3M 有效，P99 约 1 ms，但客户端 5/5，服务端只有 223–369%；
2. 16 KiB/64 KiB 高负载点服务端 CPU 稳定在约 400%，客户端仍有余量；64 KiB 从 100 到 500 连接时吞吐下降约 30%，P99 从约 1 ms 升到 7–10 ms。

当前架构：

```text
MainReactor: 只负责 accept 和 round_dispatch
SubReactor:  4 个，负责已建立连接的数据面
main = P0
sub  = P2, P4, P6, P8
```

因此 400% 很可能是 4 个 SubReactor 各 100% 的直接结果。  
但当前 `server_stats.jsonl` 只有进程总 CPU，没有每线程/每 CPU 数据，不能完成证明。

## 1. 假设

### H1：主线程空闲

长连接建立后，main 只处理新连接 accept；正式测量窗口内 main 的 CPU 应接近 0%。

### H2：4 个 SubReactor 各自饱和

在证明点上：

```text
sub_p2 >= 90%
sub_p4 >= 90%
sub_p6 >= 90%
sub_p8 >= 90%
server 总 CPU 约 360–420%
```

### H3：64 KiB 的退化发生在服务端饱和之后

在 64 KiB c100 和 c500 两个点：

```text
客户端 CPU < 0.85
client_limited = false
4 个 sub 仍接近 100%
c500 吞吐低于 c100
c500 P99 高于 c100
```

### H4：3M 11 B 不是服务端上限

3M 11 B 作为控制点：

```text
client CPU = 1.0
server CPU 明显低于 400%
```

它说明高 QPS 不等于服务端饱和；本轮不把 3M 写成服务端容量。

## 2. 证明点与控制点

共 9 个点，每个 3 reps，合计 27 cases。

### 2.1 证明点（6 个）

| 点 | 预期服务端 | 预期客户端 | 用途 |
|---|---:|---:|---|
| sync raw pingpong 64 KiB c100 | 约 400% | 约 0.78 | 4-sub 饱和基线 |
| sync raw pingpong 64 KiB c500 | 约 400% | 约 0.63 | 同饱和、吞吐下降 |
| sync frame single 64 KiB c100 | 约 400% | 约 0.63 | 协议路径对照 |
| sync frame single 64 KiB c500 | 约 400% | 约 0.55 | 协议路径退化 |
| sync raw pingpong 16 KiB c500 | 约 400% | 约 0.85 | 16 KiB 饱和 |
| sync frame single 16 KiB c500 | 约 400% | 约 0.75 | 16 KiB 协议路径 |

### 2.2 控制点（3 个）

| 点 | 预期服务端 | 预期客户端 | 用途 |
|---|---:|---:|---|
| sync raw-open 11 B 3M | 约 223% | 1.00 | 小包未到 4-sub 上限 |
| sync raw-open 16 KiB 250K | 约 294% | 0.68 | 低于 4-sub 上限 |
| sync raw-open 64 KiB 70K | 约 299% | 0.53 | 低于 4-sub 上限 |

控制点用于避免把“高 QPS”或“客户端上限”误写成服务端 4-sub 上限。

## 3. 每 CPU / 每线程监测

### 3.1 采样内容

`rebenchmark/scripts/per_cpu_monitor.py` 只读 `/proc`，不修改框架：

- `/proc/stat`：每个逻辑 CPU 的总 tick、idle、user、system；
- `/proc/<pid>/task/<tid>/stat`：每个线程的 utime/stime；
- `/proc/<pid>/task/<tid>/status`：`Cpus_allowed_list`；
- `/proc/<pid>/status`：RSS。

线程角色按绑定 CPU 识别：

```text
Cpus_allowed_list = 0        -> main
Cpus_allowed_list = 2        -> sub_p2
Cpus_allowed_list = 4        -> sub_p4
Cpus_allowed_list = 6        -> sub_p6
Cpus_allowed_list = 8        -> sub_p8
Cpus_allowed_list = 11       -> worker_p11
Cpus_allowed_list = 13/14/15 -> async worker
```

本轮全部是 sync，不需要 async worker 结论。

### 3.2 采样周期与窗口

```text
采样周期 = 1 s
```

runner 在 client 启动后启动监测线程，client 结束后停止。  
分析时使用 `client_result.json` 的：

```text
measure_start_ns
measure_end_ns
```

过滤 warmup，只统计正式 30 s 窗口。

客户端和 server 的 `now_ns()` 都是 `CLOCK_MONOTONIC`，监测时间戳使用
Python `time.monotonic_ns()`，可以直接对齐。

### 3.3 监测器绑核

默认：

```text
--monitor-cpu 10
```

P10 在 sync 服务端和 5E 客户端方案中空闲，因此监测 Python 线程不会抢占
服务端 SubReactor。  
本轮不做 async，避免 P10/P11 的 HT 干扰。

### 3.4 输出字段

```text
cpu_samples.jsonl
cpu_results.csv
cpu_summary.md
cpu_summary.json
```

`cpu_results.csv` 中每个 case 包含：

```text
server_cpu_pct
server_main_cpu_pct
server_sub_p2_cpu_pct
server_sub_p4_cpu_pct
server_sub_p6_cpu_pct
server_sub_p8_cpu_pct
server_sub_avg_cpu_pct
server_sub_min_cpu_pct
server_sub_max_cpu_pct
server_sub_saturated_count
server_sub_all_saturated
server_cpu_imbalance
cpu0_pct / cpu2_pct / cpu4_pct / cpu6_pct / cpu8_pct / cpu10_pct
```

## 4. 通过标准

### 4.1 单点通过

证明点同时满足：

```text
valid = true
4 个 sub CPU 都 >= 90%
main CPU <= 5%
client_cpu_util < 0.85
client_limited = false
errors = 0
timeouts = 0
```

### 4.2 重复通过

9 个点 × 3 reps：

- 每个证明点至少 2/3 reps 满足单点通过；
- c500 的 goodput 低于 c100；
- c500 的 P99 高于 c100；
- 客户端 CPU 没有随 c100 → c500 明显升高。

### 4.3 控制点

```text
11 B 3M:       server 明显低于 400%，client 约 1.0
16 KiB 250K:   server 约 294%
64 KiB 70K:    server 约 299%
```

控制点不要求 `sub_all_saturated`。

## 5. 运行命令

### 5.1 构建

```bash
cd /home/charon/Code/ReactorX

cmake --build build -j
cmake --build rebenchmark/build -j
```

### 5.2 dry-run

不需要 root：

```bash
python3 rebenchmark/scripts/run_server_boundary.py --dry-run
```

应输出：

```text
planned 27 cases
```

### 5.3 正式运行

```bash
sudo python3 rebenchmark/scripts/run_server_boundary.py \
  --reps 3 \
  --warmup 10 \
  --duration 30 \
  --monitor-interval 1 \
  --monitor-cpu 10 \
  --port 18000
```

默认输出：

```text
rebenchmark/data/<timestamp>/server_boundary/
```

### 5.4 单独重跑分析

```bash
python3 rebenchmark/scripts/analyze_server_boundary.py \
  --run-dir rebenchmark/data/<timestamp>/server_boundary
```

### 5.5 只监测单个已有进程

```bash
python3 rebenchmark/scripts/per_cpu_monitor.py \
  --server-pid <server_pid> \
  --client-pid <client_pid> \
  --out /tmp/rx_cpu_monitor \
  --duration 30
```

## 6. 结果解释

### 6.1 证明成立

如果证明点满足：

```text
4 个 sub 都 >= 90%
main <= 5%
client < 0.85
c500 吞吐更低、P99 更高
```

则可以把结论写成：

> 当前 `1 main + 4 sub` 配置在 16 KiB/64 KiB 下已经达到 4 个 SubReactor
> 的数据面容量上限；64 KiB c100 → c500 的退化发生在服务端饱和之后，
> 不是客户端 CPU 先饱和。

### 6.2 只有部分 sub 满载

如果总 CPU 约 400%，但只有 2–3 个 sub 接近 100%，其余明显偏低：

- 先检查 `round_dispatch` 是否连接分布不均；
- 结论只能写成“部分 SubReactor 先饱和”，不能写成“4 个全部饱和”；
- 需要补连接分发/连接数分布的分析。

### 6.3 客户端仍然过高

如果证明点 `client_cpu_util >= 0.85` 或 `client_limited=true`：

- 该点不能用于证明服务端；
- 降低连接数或改用更小的 payload/rate；
- 不要通过改服务端配置来掩盖客户端上限。

### 6.4 与 16-sub 历史结果的关系

历史上 16-sub + 上层业务达到百万吞吐，但机器、业务和配置不同。  
本轮补充实验只回答：

```text
当前 4-sub 配置是否已经饱和
```

不回答：

```text
ReactorX 框架的绝对扩展上限
```

## 7. 风险与限制

- 仅单机 loopback，不代表真实网卡；
- 只测 sync，不测 async Worker 组合；
- 只测 4-sub，不做 5-sub 或 16-sub；
- 监测器每秒读取 `/proc`，会占用少量 P10 CPU；本轮不使用 P10 做数据面；
- 线程角色依赖 `Cpus_allowed_list`；如果绑定配置变化，需要同步更新映射；
- `server_stats.jsonl` 原有进程 CPU 与监测器线程 CPU 的口径不同，报告以
  `cpu_results.csv` 的测量窗口值为准；
- 正式矩阵是单次，补充实验 3 reps 只用于验证瓶颈现象，不重新定义全部 158 点。

## 8. 实际结果（20261213_120656）

数据源：

```text
rebenchmark/data/20261213_120656/server_boundary/
```

总体：

```text
27 cases, 25 valid, 2 invalid
18 proof cases, 18 valid
strict proof pass (client < 0.85) = 15/18
all 18 proof cases: 4/4 SubReactors >= 90%, main = 0%
client CPU range: 0.548–0.864
```

### 8.1 证明点

| 点 | 3 reps goodput | P99 | client CPU | SubReactors |
|---|---|---:|---:|---|
| raw pingpong 64 KiB c100 | 100.7–102.6K | 1.056–1.088 ms | 0.778–0.781 | 4/4 100% |
| raw pingpong 64 KiB c500 | 69.3–69.5K | 7.360–7.424 ms | 0.630–0.636 | 4/4 100% |
| frame single 64 KiB c100 | 85.4–85.8K | 1.248 ms | 0.642–0.649 | 4/4 100% |
| frame single 64 KiB c500 | 59.2–59.6K | 8.448–8.576 ms | 0.548–0.553 | 4/4 100% |
| raw pingpong 16 KiB c500 | 276.1–277.5K | 1.872–1.888 ms | 0.858–0.864 | 4/4 100% |
| frame single 16 KiB c500 | 230.9–231.7K | 2.240–2.272 ms | 0.747–0.749 | 4/4 100% |

所有证明点的：

```text
server_main_cpu_pct = 0.0
server 总 CPU ≈ 400.3–400.5%
```

`strict proof pass = 15/18` 的原因是 raw pingpong 16 KiB c500 的客户端 CPU
为 0.858–0.864，略高于预设的 0.85；它不是 SubReactor 未饱和。  
18 个证明点全部满足“4 个 sub ≥ 90% + main = 0%”；3 个 strict no 只是
客户端阈值边缘。

### 8.2 64 KiB 退化

```text
raw pingpong 64 KiB
  c100: 100.7–102.6K qps, P99 1.056–1.088 ms, client 0.778–0.781
  c500:  69.3–69.5K qps, P99 7.360–7.424 ms, client 0.630–0.636

frame single 64 KiB
  c100:  85.4–85.8K qps, P99 1.248 ms, client 0.642–0.649
  c500:  59.2–59.6K qps, P99 8.448–8.576 ms, client 0.548–0.553
```

客户端 CPU 在 c500 反而下降，4 个 sub 仍然全部 100%。  
因此 c100 → c500 的吞吐下降和 P99 上升发生在服务端 4-sub 饱和之后，
不是客户端 CPU 升高导致的。

### 8.3 控制点

| 点 | 结果 |
|---|---|
| raw-open 11 B 3M | 3/3 valid；server 227–245%，client 1.0，0/4 saturated |
| raw-open 16 KiB 250K | 2/3 valid；valid reps server 276–303%，client 0.698–0.745，0/4 |
| raw-open 64 KiB 70K | 2/3 valid；valid reps server 299–301%，client 0.530–0.531，0/4 |

16 KiB 250K 和 64 KiB 70K 各有 1 次 rep 进入 server 400% / client 1.0，
说明这两个控制点本身离边界很近，不能当作稳定的“低负载”基线。  
11 B 3M 的 3 次则稳定在 server 227–245%，说明 3M 小包并不是 4-sub 上限。

### 8.4 结论

本次补充实验支持：

1. **H1**：main 在测量窗口内为 0%，不参与稳态数据面；
2. **H2**：证明点 4 个 SubReactor 全部约 100%，总 CPU 约 400%；
3. **H3**：64 KiB c100 → c500 的吞吐/P99 退化发生在 4-sub 饱和之后，
   客户端 CPU 反而下降；
4. **H4**：11 B 3M 时 server 只有 227–245%，客户端 1.0，不能把 3M
   写成服务端 4-sub 上限。

因此可以把当前结论写成：

> 当前 `1 main + 4 sub` 配置在 16 KiB/64 KiB 高负载下，瓶颈是 4 个
> SubReactor；这是该配置的容量边界，不是 ReactorX 框架的绝对上限。

严格来说，3 个 raw 16 KiB c500 点因 client CPU 0.858–0.864 超过 0.85
未计入 strict pass；但它们的 4 个 sub 仍然全部饱和，且 main 为 0，支持
同一物理结论。报告时应同时给出 `15/18 strict` 和 `18/18 4-sub saturated`，
不要只引用其中一个数字。

## 9. 预期输出结构

```text
rebenchmark/data/<timestamp>/server_boundary/
├── plan.json
├── env.json
├── results.csv
├── summary.json
├── cpu_results.csv
├── cpu_summary.md
├── cpu_summary.json
└── <case-name>/
    ├── cmd.txt
    ├── server.log
    ├── server_stats.jsonl
    ├── client_stdout.log
    ├── cpu_samples.jsonl
    ├── client/
    │   └── client_result.json
    └── run.json
```

`cpu_summary.md` 的 proof pass 计数：

```text
proof cases: 18
strict proof pass: 15/18
all 18 proof cases: 4/4 SubReactors >= 90% + main = 0%
```

3 个 strict no 是 raw 16 KiB c500 的客户端 CPU 0.858–0.864 略高于 0.85，
不是 SubReactor 未饱和。报告时同时给出 `15/18 strict` 和 `18/18 4-sub
saturated`，不要只引用其中一个数字。