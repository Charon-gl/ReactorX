# C3 Echo 标定结果与正式 rate 建议

数据目录：`data/20261212_012207/calibration_echo`

## 1. 环境

```text
governor          = performance
no_turbo          = 0
scaling_max_freq  = 4700000
cpuinfo_max_freq  = 4700000
```

本轮使用修复后的客户端二进制，`client_limited` 已按 `backpressure/sent > 1%` 判定。

## 2. 全部结果

| Payload | Offered | Goodput | Ratio | Client CPU | Server CPU | P99 planned | Backpressure | Limited |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| 11 B | 200K | 200.0K | 1.000 | 41.2% | - | 1.456 ms | 0 | false |
| 11 B | 300K | 300.0K | 1.000 | 46.6% | - | 2.240 ms | 0 | false |
| 11 B | 400K | 400.0K | 1.000 | 79.1% | - | 1.584 ms | 0 | false |
| 11 B | 500K | 500.0K | 1.000 | 86.8% | 204% | 1.168 ms | 0 | false |
| 16 KiB | 100K | 100.0K | 1.000 | 34.9% | - | 1.360 ms | 0 | false |
| 16 KiB | 150K | 150.0K | 1.000 | 49.3% | - | 2.368 ms | 0 | false |
| 16 KiB | 200K | 200.0K | 1.000 | 65.7% | 234% | 2.560 ms | 0 | false |
| 16 KiB | 250K | 250.0K | 1.000 | 83.1% | 291% | 2.752 ms | 0 | false |
| 64 KiB | 20K | 20.0K | 1.000 | 19.2% | - | 1.440 ms | 0 | false |
| 64 KiB | 30K | 30.0K | 1.000 | 24.6% | - | 1.472 ms | 0 | false |
| 64 KiB | 40K | 40.0K | 1.000 | 34.9% | 183% | 1.552 ms | 0 | false |
| 64 KiB | 50K | 50.0K | 1.000 | 42.2% | 224% | 1.616 ms | 0 | false |

补充：

- 所有 case `errors=0`、`timeouts=0`、`backpressure=0`；
- 服务端 RSS 稳定：11B 约 16 MB，16K 22–41 MB，64K 约 30 MB；
- 16K/64K 没有出现 sink 标定中的 RSS 暴涨；
- 11B pingpong 闭环上限约 638K，raw-open echo 500K 时客户端 CPU 86.8%。

## 3. 判断

### 11 B

500K 仍然有效，但客户端 CPU 已到 86.8%。  
正式 A2/A3 建议最高 400K，500K 只作为接近客户端上限的补充点。

### 16 KiB

250K 仍然有效，但客户端 CPU 83.1%，服务端 CPU 291%。  
正式 A2/A3 建议最高 200K，250K 作为接近上限点。

### 64 KiB

50K 只用了 42.2% 客户端 CPU，服务端 CPU 224%，还不是上限。  
正式可直接用 20K/30K/40K/50K；如果需要找完整平台，再补 60K/70K/80K。

## 4. 建议正式网格

| 阶段 | Payload | Rate |
|---|---|---|
| A2/A3 | 11 B | 100K, 200K, 300K, 400K |
| A2/A3 | 16 KiB | 50K, 100K, 150K, 200K |
| A2/A3 | 64 KiB | 10K, 20K, 30K, 40K, 50K |
| A1 | 11 B | 1, 100, 500, 800 conns |
| A1 | 16 KiB | 1, 100, 500 conns |
| A1 | 64 KiB | 1, 100, 500 conns |

11B 500K、16K 250K、64K 60K+ 只作为补充/饱和点，不作为 SLO 主网格；正式重复如果 CPU 超过 90% 或 `client_limited=true`，该点标记无效。

## 5. 下一步

1. 实现 `run_phase1.py`：按 A1 -> A2 -> A3 -> B1 -> B2 -> P 顺序执行，每个点保留 2 次重复。
2. 实现 `analyze.py`：汇总 CSV、median、valid 判定、SLO 表、饱和平台图。
3. 先跑 A1，确认 11B 在 500/800 连接下是否还能超过 638K；如果客户端仍先饱和，A1 只作为客户端上限基线，不能写服务端容量。
4. A2/A3 使用上面的新网格，不再使用 11B 1.5M/2M、16K 500K+、64K 100K+。