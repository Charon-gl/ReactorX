# 第二轮：锁频修复与标定复核

数据目录：

- 冒烟：`data/20261212_010116/smoke`
- 标定：`data/20261212_010429/calibration`

## 1. 锁频已修正

第二轮 `env.json`：

```text
governor          = performance
no_turbo          = 0
scaling_max_freq  = 4700000
cpuinfo_max_freq  = 4700000
```

第一轮是 `no_turbo=1`，属于关闭 turbo/锁基频；第二轮才是真正的最高频。

## 2. 冒烟对比

| 场景 | 第一轮 QPS | 第二轮 QPS | 第二轮客户端 CPU | 结论 |
|---|---:|---:|---:|---|
| sync raw pingpong 11B | 345.4K | 637.8K | 5.00 / 5 | 客户端受限 |
| async raw pingpong 11B | 344.8K | 637.6K | 5.00 / 5 | 客户端受限 |
| sync raw open 11B @200K | 199.99K | 199.99K | 1.48 / 5 | 有效 |
| async frame pipeline 11B @100K | 99.99K | 99.99K | 1.32 / 5 | 有效 |

关键变化：

- 11B pingpong 恢复约 1.85 倍，和旧数据同一量级；
- 11B raw-open 客户端 CPU 从 75.6% 降到 29.7%；
- frame pipeline 客户端 CPU 从 40.8% 降到 26.3%；
- 11B pingpong 仍然客户端受限，不能当作服务端容量。

本轮 raw-open 200K 的 P99 planned 为 2.14 ms，仍在 5 ms SLO 内；正式 A3 仍需重复测量。

## 3. 标定结果

### 11 B sink

| Workers | Offered | Actual | CPU | 判定 |
|---:|---:|---:|---:|---|
| 1 | 400K | 400K | 1.00 | 客户端受限 |
| 2 | 800K | 800K | 1.00 | 客户端受限 |
| 4 | 1.6M | 1.6M | 0.93 | 客户端受限 |
| 5 | 2.0M | 2.0M | 0.93 | 客户端受限 |

这是发送能力上限，不是 echo 能力。11B pingpong echo 实测约 638K。

### 16 KiB sink

| Workers | Offered | Actual | Ratio | CPU | 服务端 CPU | 服务端 RSS | 判定 |
|---:|---:|---:|---:|---:|---:|---:|---|
| 2 | 200K | 200K | 1.000 | 0.618 | - | - | 有效 |
| 4 | 400K | 396.8K | 0.992 | 0.832 | 356% | 74 MB | 接近上限 |
| 5 | 500K | 139.1K | 0.278 | 0.990 | 387% | 921 MB | overload |

16K/4w 的 `backpressure/sent ≈ 5.7%`，仍应视为客户端/组合上限；16K/5w 出现明显接收积压和内存上涨，不能作为稳定点。

### 64 KiB sink

| Workers | Offered | Actual | Ratio | CPU | 服务端 CPU | 服务端 RSS | 判定 |
|---:|---:|---:|---:|---:|---:|---:|---|
| 2 | 40K | 40K | 1.000 | 0.371 | - | - | 有效 |
| 4 | 80K | 79.8K | 0.997 | 0.514 | 198% | 50 MB | 接近上限 |
| 5 | 100K | 26.3K | 0.263 | 0.816 | 300% | 8.6 GB | overload |

64K/4w 的 `backpressure/sent ≈ 0.43%`，按 1% 阈值不应判为客户端受限；旧二进制的 `client_limited=true` 是阈值过严造成的。64K/5w 出现约 8.6 GB RSS，属于严重过载，不可用于正式测试。

## 4. 当前结论

- 锁频问题已修复，第二轮数据可用于同一锁频条件下的比较。
- 16K 的稳定上限大约在 400K 附近，但 4w 已接近组合上限。
- 64K 的稳定上限大约在 80K 附近，4w 仍有约 50% CPU 余量。
- 5w 在 16K/64K 高 rate 下会导致服务端接收积压和 RSS 暴涨，正式网格不能使用这些点。
- C1 sink 标定不能代替 C3 echo；A2/A3 的正式 rate 必须等 C3 后再定。

## 5. 下一步：C3 echo 标定

已给 `run_calibration.py` 增加 `--mode echo`：

```bash
sudo python3 rebenchmark/scripts/run_calibration.py \
  --mode echo --workers 5 --conns 200 \
  --warmup 10 --duration 30
```

默认网格：

| Payload | Offered Rate |
|---|---|
| 11 B | 200k, 300k, 400k, 500k |
| 16 KiB | 100k, 150k, 200k, 250k |
| 64 KiB | 20k, 30k, 40k, 50k |

完成后再按 `0.7 ~ 0.8 × echo 上限` 生成 A2/A3 正式网格。