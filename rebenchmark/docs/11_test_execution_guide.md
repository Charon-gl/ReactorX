# ReactorX 纯 TCP rebenchmark 测试执行手册

> 范围：纯 TCP raw / fixed-frame，不做上层业务
> 内容：冒烟测试、完整正式矩阵、火焰图采集
> 适用脚本：`rebenchmark/scripts/`
> 当前正式客户端：5E 单进程，`E12,E16,E17,E18,E19`
> 当前正式矩阵：158 cases（不是旧的 288 cases）

## 0. 执行顺序

```text
构建
  -> 可选：正确性验证
  -> 冒烟测试
  -> 完整正式矩阵
  -> 检查结果
  -> 火焰图采集
  -> 框架优化（用户执行）
```

原则：

1. 冒烟不通过，不跑正式矩阵；
2. 正式矩阵不通过，不跑火焰图；
3. 正式矩阵和火焰图不要同时运行；
4. 同一时间只允许一个测试持有 CPU 锁；
5. 所有测试必须在前台直接运行并保持终端，不使用定时任务或后台调度。

## 1. 前置条件

### 1.1 构建

在仓库根目录执行：

```bash
cd /home/charon/Code/ReactorX

cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j

cmake -S rebenchmark -B rebenchmark/build \
  -DREACTORX_BUILD_DIR="$PWD/build" \
  -DCMAKE_BUILD_TYPE=Release
cmake --build rebenchmark/build -j
```

检查二进制和框架库：

```bash
test -f build/libReactorX.a
test -x rebenchmark/build/rx_bench_server
test -x rebenchmark/build/rx_bench_client

file rebenchmark/build/rx_bench_server
file rebenchmark/build/rx_bench_client
```

`preflight.py` 会检查：

```text
build/libReactorX.a
rebenchmark/build/rx_bench_server
rebenchmark/build/rx_bench_client
```

缺少任何一个，测试脚本会直接失败。

### 1.2 root 与锁频

当前机器锁频需要 root，`preflight.py` 会强制检查：

```bash
id -u
# 0 才是 root
```

所有正式运行都用 `sudo python3 ...`：

- `run_smoke.py`
- `run_smoke_suite.py`
- `run_phase1.py`
- `collect_flamegraph.py`
- `run_correctness.py`
- `verify.py`

脚本内部会启动 `preflight.py --hold`：

- governor -> `performance`
- `no_turbo` -> `0`
- `boost` -> `1`
- `scaling_min_freq = scaling_max_freq`
- 结束后恢复原状态
- `env.json` 记录锁频时的环境快照

不要在脚本外再启动第二个 `preflight.py --hold`。
开始前检查是否已有测试进程：

```bash
pgrep -af 'rx_bench_|preflight.py|perf record' || true
```

如果输出里有上一次遗留的进程，先确认 PID 再停止；不要在有测试运行时重复启动。

### 1.3 端口

默认端口：

| 脚本 | 默认起始端口 | 说明 |
|---|---:|---|
| `run_smoke.py` | 17000 | 单 case |
| `run_smoke_suite.py` | 17300 | 每个 case 自动 +1 |
| `run_phase1.py` | 17600 | 每个 case 自动 +1 |
| `collect_flamegraph.py` | 19000 | 每个 case 自动 +1 |

端口被占用时用 `--port` 改起始端口。不要同时运行两个测试脚本。

### 1.4 可选：正确性验证

正式测试前可以跑一遍完整正确性矩阵：

```bash
sudo python3 rebenchmark/scripts/run_correctness.py
```

覆盖：

```text
sync / async × raw / frame × 11 B / 16 KiB / 64 KiB
```

也可以只验证单点：

```bash
sudo python3 rebenchmark/scripts/verify.py --model sync --payload 16384
```

正确性失败时不要继续做性能测试。

## 2. 冒烟测试

冒烟测试用于确认：

- server/client 能启动；
- 绑核参数可用；
- 协议和模式能跑通；
- 客户端能正常退出；
- `errors=0`、`timeouts=0`；
- 锁频和恢复流程正常。

### 2.1 单 case 冒烟

`run_smoke.py` 一次启动一对 server/client，输出到：

```text
rebenchmark/data/<timestamp>/smoke/
```

#### Sync raw ping-pong 11 B

```bash
sudo python3 rebenchmark/scripts/run_smoke.py \
  --model sync \
  --protocol raw \
  --mode pingpong \
  --payload 11 \
  --conns 100 \
  --workers 5 \
  --warmup 10 \
  --duration 30
```

#### Async frame pipeline 11 B

```bash
sudo python3 rebenchmark/scripts/run_smoke.py \
  --model async \
  --protocol frame \
  --mode frame-pipeline \
  --payload 11 \
  --conns 100 \
  --workers 5 \
  --depth 16 \
  --rate 100000 \
  --warmup 10 \
  --duration 30
```

参数含义：

| 参数 | 含义 |
|---|---|
| `--model` | `sync` / `async` |
| `--protocol` | `raw` / `frame` |
| `--mode` | `pingpong` / `raw-open` / `frame-single` / `frame-pipeline` |
| `--payload` | 11 / 16384 / 65536 |
| `--conns` | 连接数 |
| `--workers` | 客户端 worker 数，正式为 5 |
| `--depth` | pipeline 深度 |
| `--rate` | 总目标速率；`0` 表示不做 open-loop 限速 |
| `--warmup` | 预热秒数，正式不低于 10 |
| `--duration` | 测量秒数 |
| `--out` | 输出根目录；最终仍在下面追加 `<timestamp>/smoke/` |

指定输出根目录：

```bash
sudo python3 rebenchmark/scripts/run_smoke.py \
  --model sync --protocol raw --mode pingpong \
  --payload 11 --conns 100 --workers 5 \
  --warmup 10 --duration 30 \
  --out rebenchmark/data/smoke_single
```

输出：

```text
rebenchmark/data/smoke_single/<timestamp>/smoke/
├── cmd.txt
├── env.json
├── run.json
├── server.log
├── server_stats.jsonl
├── client_stdout.log
└── client/
    └── client_result.json
```

检查 `run.json`：

```bash
python3 -m json.tool \
  rebenchmark/data/smoke_single/<timestamp>/smoke/run.json
```

必须满足：

```text
client_returncode = 0
result.errors     = 0
result.timeouts   = 0
```

### 2.2 冒烟套件

一次跑 4 个代表性 case：

```bash
sudo python3 rebenchmark/scripts/run_smoke_suite.py
```

默认 case：

```text
sync_raw_pingpong_11b
sync_raw_open_11b
async_raw_pingpong_11b
async_frame_pipeline_11b
```

指定输出根目录：

```bash
sudo python3 rebenchmark/scripts/run_smoke_suite.py \
  --base rebenchmark/data/smoke_suite
```

可调参数：

```bash
sudo python3 rebenchmark/scripts/run_smoke_suite.py \
  --base rebenchmark/data/smoke_suite \
  --warmup 10 \
  --duration 30 \
  --conns 100 \
  --workers 5 \
  --rate 200000
```

输出：

```text
rebenchmark/data/smoke_suite/<timestamp>/smoke/
├── env.json
├── summary.json
├── sync_raw_pingpong_11b/
├── sync_raw_open_11b/
├── async_raw_pingpong_11b/
└── async_frame_pipeline_11b/
```

每个 case 目录包含：

```text
cmd.txt
run.json
server.log
server_stats.jsonl
client_stdout.log
client/client_result.json
```

检查：

```bash
python3 -m json.tool \
  rebenchmark/data/smoke_suite/<timestamp>/smoke/summary.json
```

通过条件：

- 每个 case `returncode = 0`；
- 每个 `result.errors = 0`；
- 每个 `result.timeouts = 0`；
- 脚本最终退出码为 0，并打印 `all smoke cases passed`。

冒烟套件默认 `10 s warmup + 30 s duration`，4 个 case 约 3 分钟。

## 3. 完整正式矩阵

### 3.1 当前矩阵

正式矩阵固定为 **5E 单进程客户端**，共 **158 cases**：

| Phase | 内容 | case 数 |
|---|---|---:|
| A1 | raw ping-pong，按 conns 扫描 | 20 |
| A2 | raw open-loop 饱和，按 offered rate 扫描 | 42 |
| A3 | raw SLO 代表点 | 18 |
| B1 | fixed-frame single-flight，按 conns 扫描 | 18 |
| B2 | fixed-frame pipeline，按 depth / rate 扫描 | 60 |
| **合计** |  | **158** |

当前默认参数：

```text
client workers  = 5
client cpus     = 12,16,17,18,19
client main cpu = 12
server sync     = 0,2,4,6,8
server async    = 0,2,4,6,8 + workers 11,13,14,15
warmup          = 10 s
duration        = 30 s
reps            = 1
A2 reps         = 1
A3 reps         = 1
payloads        = 11 B / 16 KiB / 64 KiB
```

旧的 288 cases 是旧客户端上限和旧速率范围下的历史矩阵，不再作为当前正式矩阵。

### 3.2 先做 dry-run

dry-run 不启动 server/client，只生成 `plan.json`：

```bash
cd /home/charon/Code/ReactorX
python3 rebenchmark/scripts/run_phase1.py --dry-run
```

默认输出：

```text
rebenchmark/data/<timestamp>/formal/plan.json
```

确认 `plan.json` 里的 `cases` 长度为 158：

```bash
python3 -c '
import json, glob
p = sorted(glob.glob("rebenchmark/data/*/formal/plan.json"))[-1]
plan = json.load(open(p))
print(p)
print("cases:", len(plan["cases"]))
'
```

如果 dry-run 写出的目录不希望保留，可以删除该次目录；不要删除已有正式结果。

### 3.3 正式运行命令

直接在前台运行，不需要定时器或后台调度：

```bash
cd /home/charon/Code/ReactorX

sudo python3 rebenchmark/scripts/run_phase1.py \
  --reps 1 \
  --a2-reps 1 \
  --a3-reps 1
```

默认输出：

```text
rebenchmark/data/<timestamp>/formal/
```

`--base` 只改变父目录，仍会追加 `<timestamp>/formal`；`--out` 则直接指定
formal 目录。

如果希望使用固定目录名：

```bash
sudo python3 rebenchmark/scripts/run_phase1.py \
  --out rebenchmark/data/20261213_formal \
  --reps 1 --a2-reps 1 --a3-reps 1
```

`--out` 是**精确的 formal 目录**，不是父目录。
如果该目录已经存在，不要直接覆盖；使用新目录，或者只对未完成目录使用 `--resume`。

只跑部分阶段时：

```bash
sudo python3 rebenchmark/scripts/run_phase1.py \
  --phases A1,A2 \
  --reps 1 --a2-reps 1
```

正式矩阵预计 **2–3 小时**，取决于机器状态和每个 case 的启动开销。
运行期间不要同时启动火焰图、冒烟或另一个正式矩阵。

### 3.4 中断与恢复

中断后用同一个 `--out` 继续：

```bash
sudo python3 rebenchmark/scripts/run_phase1.py \
  --out rebenchmark/data/<timestamp>/formal \
  --resume \
  --reps 1 --a2-reps 1 --a3-reps 1
```

`--resume` 的判定是：

```text
case 目录下存在 run.json -> 跳过该 case
```

注意：`run.json` 在 client 返回后就会写入，即使 client 返回非 0，也可能存在。
因此**失败的 case 不会因为 `--resume` 自动重跑**。如果需要重跑某个失败 case：

1. 找到该 case 目录；
2. 删除该 case 目录；
3. 再执行 `--resume`。

不要删除整个 `formal/` 目录，否则已完成的有效 case 也会丢失。

### 3.5 输出结构

```text
rebenchmark/data/<timestamp>/formal/
├── plan.json
├── env.json
├── results.csv
├── summary.json
├── summary_median.json
├── summary.md
└── <case-name>/
    ├── cmd.txt
    ├── run.json
    ├── server.log
    ├── server_stats.jsonl
    ├── client_stdout.log
    └── client/
        └── client_result.json
```

关键文件：

| 文件 | 用途 |
|---|---|
| `plan.json` | 本次实际计划的 case、参数、速率 |
| `env.json` | 锁频/boost/perf 权限/二进制路径快照 |
| `results.csv` | 每个 case 一行，正式判定的主数据 |
| `summary.json` | 总数、有效数、无效数、按 phase 统计 |
| `summary_median.json` | 按参数组合聚合的中位数 |
| `summary.md` | 可读的 Markdown 汇总表 |
| `run.json` | 单 case 的原始命令、返回码、client 结果 |
| `server_stats.jsonl` | 服务端周期统计的原始 JSONL |
| `client_result.json` | 客户端原始统计和延迟直方图 |

## 4. 正式结果检查

### 4.1 先看总数

```bash
python3 - <<'PY'
import csv
from pathlib import Path

run = Path("rebenchmark/data/<timestamp>/formal")
rows = list(csv.DictReader(open(run / "results.csv", newline="")))
print("rows:", len(rows))
print("valid:", sum(str(r.get("valid", "")).lower() == "true" for r in rows))
print("invalid:", sum(str(r.get("valid", "")).lower() != "true" for r in rows))
PY
```

完整矩阵应满足：

```text
rows = 158
```

如果行数不是 158：

- 先检查是否只跑了部分 phase；
- 检查 `plan.json` 的 `cases` 数；
- 检查是否有 case 在启动阶段异常退出；
- 不要用不完整结果写正式结论。

### 4.2 逐项有效性

每个 case 应满足：

```text
returncode      = 0
errors          = 0
timeouts        = 0
qps_ratio       >= 0.98（offered_rate > 0 时）
server_rss_mb   <= 4096
worker_queue_max <= 100000
```

`client_limited` 的正式含义：

- 客户端自己报告发送能力不足，数据点不能用来证明服务端上限；
- 可能是预期的负载边缘点，不一定是测试脚本故障；
- 不能把它简单当成“重跑就能变有效”。

`notes` 中常见标记：

| notes | 含义 | 处理 |
|---|---|---|
| `client_returncode` | 客户端退出码非 0 | 看 `client_stdout.log` / `server.log` |
| `errors` | 客户端统计到错误 | 看协议和连接日志，先修正确性 |
| `timeouts` | 请求超时 | 检查服务端是否过载或连接是否卡住 |
| `client_limited` | 客户端发送受限 | 保留并标记，不要拿来外推服务端上限 |
| `qps_ratio<0.98` | 目标速率未达到 | 看客户端饱和、背压、服务端过载 |
| `server_rss_high` | 服务端 RSS 超阈值 | 检查泄漏或队列堆积 |
| `worker_queue_high` | worker 队列积压 | 检查是否过载，必要时补测 |

### 4.3 检查汇总文件

```bash
python3 -m json.tool \
  rebenchmark/data/<timestamp>/formal/summary.json

python3 -m json.tool \
  rebenchmark/data/<timestamp>/formal/summary_median.json | head -80
```

确认 `env.json` 存在并记录锁频状态：

```bash
python3 -m json.tool \
  rebenchmark/data/<timestamp>/formal/env.json | head -60
```

至少检查：

```text
governor
no_turbo
boost
scaling_max_freq
cpuinfo_max_freq
perf_event_paranoid
```

如果 `env.json` 缺失，或 governor 不是 `performance`，这轮不适合直接作为正式结论。

### 4.4 重新生成分析

正式运行结束会自动执行一次分析。也可以单独重跑：

```bash
python3 rebenchmark/scripts/analyze.py \
  --run-dir rebenchmark/data/<timestamp>/formal
```

图表：

```bash
python3 rebenchmark/scripts/plot_formal.py \
  --run-dir rebenchmark/data/<timestamp>/formal \
  --out rebenchmark/analysis/<timestamp>/charts
```

注意：`analyze.py` 目前仍包含旧的 `client_cpu_util >= 0.90` 判定逻辑。
正式判定应以 `results.csv` 中的 `valid` / `notes` 为准；如果 `summary.json`
与 `results.csv` 不一致，先核对 `notes`，不要直接改原始结果。

## 5. 火焰图采集

### 5.1 目的与边界

火焰图回答“CPU 花在哪里”，不回答延迟分布，也不替代正式矩阵。

只在正式矩阵通过后采集，且：

- 不在正式矩阵运行期间采集；
- 不把 perf 采样后的吞吐当成正式吞吐；
- 不在正式矩阵未通过时开始改框架；
- 不做上层业务。

### 5.2 前置检查

采集需要：

```text
root
perf
FlameGraph 的 stackcollapse-perf.pl / flamegraph.pl
Release 构建（带 -g 和 frame pointer）
空闲的 perf wrapper CPU
```

检查：

```bash
perf --version
test -f /home/charon/FlameGraph/stackcollapse-perf.pl
test -f /home/charon/FlameGraph/flamegraph.pl
```

当前机器：

```text
perf_event_paranoid = 4
```

普通用户不能采样，实际采集必须：

```bash
sudo python3 rebenchmark/scripts/collect_flamegraph.py ...
```

不需要永久修改 `perf_event_paranoid`。

### 5.3 默认 case

默认 8 个代表性稳态点：

| Case | Model | Protocol | Payload | Conns | Depth | Rate |
|---|---|---|---|---:|---:|---:|
| `raw_11b_sync_2m` | sync | raw | 11 B | 200 | 64 | 2M |
| `raw_11b_async_2m` | async | raw | 11 B | 200 | 64 | 2M |
| `raw_16k_sync_250k` | sync | raw | 16 KiB | 200 | 32 | 250K |
| `raw_16k_async_250k` | async | raw | 16 KiB | 200 | 32 | 250K |
| `raw_64k_sync_70k` | sync | raw | 64 KiB | 200 | 8 | 70K |
| `raw_64k_async_70k` | async | raw | 64 KiB | 200 | 8 | 70K |
| `frame_64k_sync_d4_50k` | sync | frame | 64 KiB | 50 | 4 | 50K |
| `frame_64k_async_d4_60k` | async | frame | 64 KiB | 50 | 4 | 60K |

列出 case：

```bash
python3 rebenchmark/scripts/collect_flamegraph.py --list-cases
```

这一步不需要 root，也不会启动进程。

### 5.4 dry-run

```bash
python3 rebenchmark/scripts/collect_flamegraph.py --dry-run
```

检查输出中的：

```text
out
flamegraph_dir
cases
sample_duration
freq
call_graph
server_only
client_only
```

默认：

```text
warmup          = 10 s
duration        = 30 s
sample_duration = 20 s（实际 clamp 为 18 s）
freq            = 199 Hz
call_graph      = fp
perf server cpu = 10
perf client cpu = 10
```

### 5.5 正式采集

默认输出到：

```text
rebenchmark/analysis/flamegraph/<timestamp>/
```

命令：

```bash
cd /home/charon/Code/ReactorX

sudo python3 rebenchmark/scripts/collect_flamegraph.py
```

指定输出目录：

```bash
sudo python3 rebenchmark/scripts/collect_flamegraph.py \
  --out rebenchmark/analysis/flamegraph/20261213_formal
```

只采指定 case：

```bash
sudo python3 rebenchmark/scripts/collect_flamegraph.py \
  --cases raw_11b_sync_2m,raw_11b_async_2m
```

只采服务端：

```bash
sudo python3 rebenchmark/scripts/collect_flamegraph.py --server-only
```

只采客户端：

```bash
sudo python3 rebenchmark/scripts/collect_flamegraph.py --client-only
```

`--server-only` 和 `--client-only` 互斥。
默认采集约 **6–10 分钟**，但不应和正式矩阵或其他测试同时执行。

### 5.6 输出结构

```text
rebenchmark/analysis/flamegraph/<timestamp>/
├── summary.json
├── env.json
└── <case>/
    ├── cmd.txt
    ├── server.log
    ├── client_stdout.log
    ├── server_stats.jsonl
    ├── server.perf.cmd.txt
    ├── server.perf.data
    ├── server.perf.script
    ├── server.perf.log
    ├── server.folded
    ├── server.svg
    ├── server.convert.log
    ├── client/
    │   └── client_result.json
    ├── client.perf.cmd.txt
    ├── client.perf.data
    ├── client.perf.script
    ├── client.perf.log
    ├── client.folded
    ├── client.svg
    └── client.convert.log
```

只采一端时，另一端文件不会生成。

关键文件：

| 文件 | 用途 |
|---|---|
| `server.svg` / `client.svg` | 最终火焰图 |
| `*.perf.data` | 原始 perf 样本，可重新转换 |
| `*.perf.script` | `perf script` 文本 |
| `*.folded` | FlameGraph 折叠栈 |
| `*.perf.log` | perf record 日志 |
| `*.convert.log` | perf script / collapse / flamegraph 转换日志 |
| `summary.json` | 每个 case 的返回码、qps_ratio、CPU、SVG 路径 |

### 5.7 有效性检查

每个 case 必须满足：

```text
client_returncode = 0
qps_ratio         >= 0.98
errors            = 0
timeouts          = 0
server.perf.data 非空（采服务端时）
client.perf.data 非空（采客户端时）
server.svg / client.svg 存在且非空
perf.log 没有 Permission denied
perf.log 没有大量 lost samples
```

快速检查：

```bash
python3 -m json.tool \
  rebenchmark/analysis/flamegraph/<timestamp>/summary.json

find rebenchmark/analysis/flamegraph/<timestamp> \
  -name '*.perf.data' -size 0 -print
```

如果 `summary.json` 中 `qps_ratio < 0.98`：

1. 看 `client_limited`、`send_queue_max`；
2. 降低 `--freq`（例如 99）；
3. 缩短 `--sample-duration`；
4. 不要把 perf 扰动后的火焰图解释成原速率下的瓶颈。

如果 `perf.log` 大量 `lost samples`：

```bash
sudo python3 rebenchmark/scripts/collect_flamegraph.py --freq 99
```

并确认 perf wrapper 没有和数据核抢 CPU。当前默认把两个 perf wrapper 都放在
P10；P11 在 Async 下是服务端 worker，不能占用。

如果 `*.perf.data` 为空或 SVG 转换失败：

- 检查 `*.perf.log`；
- 检查 `*.convert.log`；
- 确认 `perf_event_paranoid=4` 下确实用了 root；
- 确认 FlameGraph 路径正确：

```bash
sudo python3 rebenchmark/scripts/collect_flamegraph.py \
  --flamegraph-dir /home/charon/FlameGraph
```

### 5.8 查看火焰图

```bash
perf report -i rebenchmark/analysis/flamegraph/<timestamp>/raw_16k_sync_250k/server.perf.data \
  --stdio --no-children --sort comm,dso,symbol | head -40
```

inclusive 成本：

```bash
perf report -i ... --stdio --children --sort comm,dso,symbol | head -40
```

比较顺序：

```text
raw_11b_sync_2m       vs raw_11b_async_2m
raw_16k_sync_250k     vs raw_16k_async_250k
raw_64k_sync_70k      vs raw_64k_async_70k
raw_64k_sync_70k      vs frame_64k_sync_d4_50k
```

火焰图只用于定位热点；优化由用户执行，每次优化后重新跑相同正式点和
相同火焰图 case。

## 6. 常见问题

### 6.1 `CPU lock failed; run with sudo`

原因：

- 不是 root；
- cpufreq sysfs 不存在；
- 上一次 `preflight.py --hold` 还没退出。

处理：

```bash
sudo python3 rebenchmark/scripts/preflight.py --hold
```

只用于确认锁频是否可用；确认后按 `Ctrl-C`，让它恢复原状态。
不要在一个测试正在运行时再启动第二个 `preflight --hold`。

### 6.2 端口被占用

```bash
ss -ltnp | grep -E '17000|17300|17600|19000'
```

换起始端口：

```bash
--port 18000
```

不要靠杀掉不认识的进程解决端口冲突。

### 6.3 缺少二进制或框架库

```bash
ls -l build/libReactorX.a
ls -l rebenchmark/build/rx_bench_server
ls -l rebenchmark/build/rx_bench_client
```

按 1.1 重新构建。
如果只重建了 rebenchmark，没有重建根目录，`libReactorX.a` 可能仍是旧的。

### 6.4 `qps_ratio < 0.98`

先区分：

- `client_limited = true`：客户端发不出去，不能证明服务端上限；
- `client_limited = false` 但 ratio 低：可能是服务端过载、背压、超时或测试环境问题；
- 只有正式矩阵有效点才能作为服务端容量结论。

检查：

```bash
grep -n 'qps_ratio<0.98\|client_limited\|errors\|timeouts' \
  rebenchmark/data/<timestamp>/formal/results.csv | head
```

### 6.5 正式运行被中断

先检查输出目录：

```bash
ls rebenchmark/data/<timestamp>/formal | head
```

如果只是缺少部分 case：

```bash
sudo python3 rebenchmark/scripts/run_phase1.py \
  --out rebenchmark/data/<timestamp>/formal \
  --resume \
  --reps 1 --a2-reps 1 --a3-reps 1
```

记住：已经有 `run.json` 的失败 case 也会被跳过，需要删除该 case 目录才会重跑。

### 6.6 火焰图没有样本

按顺序检查：

1. 是否用了 `sudo`；
2. `perf --version` 是否可用；
3. `server.perf.data` / `client.perf.data` 是否非空；
4. `*.perf.log` 是否有 `Permission denied` / `lost samples`；
5. `--freq` 是否过高；
6. FlameGraph 路径是否正确。

### 6.7 不要同时跑两类测试

正式矩阵和火焰图都使用同一套 5E/服务端 CPU，且都会锁频。
同时运行会互相污染吞吐和 P99，也会让 `env.json` 和 CPU 锁状态难以解释。
## 7. 最短执行清单

```bash
cd /home/charon/Code/ReactorX

# 1. 构建
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
cmake -S rebenchmark -B rebenchmark/build \
  -DREACTORX_BUILD_DIR="$PWD/build" \
  -DCMAKE_BUILD_TYPE=Release
cmake --build rebenchmark/build -j

# 2. 冒烟
sudo python3 rebenchmark/scripts/run_smoke_suite.py \
  --base rebenchmark/data/smoke_suite

# 3. 正式矩阵 dry-run
python3 rebenchmark/scripts/run_phase1.py --dry-run

# 4. 完整正式矩阵（158 cases，约 2–3 小时）
sudo python3 rebenchmark/scripts/run_phase1.py \
  --reps 1 --a2-reps 1 --a3-reps 1

# 5. 检查正式结果
python3 rebenchmark/scripts/analyze.py \
  --run-dir rebenchmark/data/<timestamp>/formal

# 6. 火焰图（正式矩阵通过后）
sudo python3 rebenchmark/scripts/collect_flamegraph.py \
  --out rebenchmark/analysis/flamegraph/20261213_formal
```

最终判定顺序：

```text
冒烟通过
  -> 正式 158 行齐全
  -> 有效点和无效点都有明确 notes
  -> env.json 记录锁频
  -> 火焰图每个 case 有数据且 SVG 可打开
```

## 8. 两个实验的统一目录

吞吐/延迟（158 点）和连接数（60 点）是两个独立实验，但可以由一个 campaign
脚本按顺序驱动。数据按时间戳分目录：

```text
rebenchmark/data/<timestamp>/
├── campaign.json
├── throughput_latency/
└── connscale/
```

只检查两个 plan：

```bash
python3 rebenchmark/scripts/run_experiments.py --dry-run
```

正式执行：

```bash
sudo python3 rebenchmark/scripts/run_experiments.py \
  --reps 1 --a2-reps 1 --a3-reps 1 \
  --conn-reps 3
```

两个子 runner 各自启动/停止 CPU 锁，不嵌套、不并行。

连接数实验单独说明见：

```text
rebenchmark/docs/12_connection_scaling.md
```