# 火焰图采集与瓶颈定位方案

> 状态：重新采集完成（`20261213_perf_fp`）；8/8 case 有 perf/SVG；分析见 `docs/16_flamegraph_baseline.md`
> 注意：`raw_11b_sync_2m` 首次因 `Bind failed` 失败，22:53 在 19100 端口补采成功；
> 其客户端 5.0 核满核，只能作路径观察，不能外推服务端容量。
> 脚本：`rebenchmark/scripts/collect_flamegraph.py`
> 范围：纯 TCP raw / fixed-frame；不做上层业务
> 目标：定位客户端/服务端 CPU 热点，为后续框架优化提供函数级证据

## 1. 目标

正式矩阵回答“多快、何时过载、SLO 边界”；火焰图回答“CPU 花在哪里”。  
本阶段只做**采集、转换、初步归因**，优化由用户自己完成。

要回答的问题：

1. 服务端 Sync 的 CPU 热点在事件循环、协议解析、拷贝还是 TCP 栈？
2. Async 的 Worker 调度、队列、跨线程唤醒占多少 CPU？
3. 客户端在 3M 时卡在发送、`epoll`、`memcpy`、分配器还是 syscall？
4. 16KiB/64KiB 的成本主要来自哪里？
5. fixed-frame 的粘包/半包处理相对 raw 增加多少成本？

不在本阶段做：

- 不把火焰图当成延迟分布；
- 不用一张火焰图证明某个函数是唯一瓶颈；
- 不做上层业务（HTTP/delay/compute）；
- 不在正式矩阵未通过前开始改框架代码。

## 2. 前置条件

### 2.1 构建

根目录和 rebenchmark 都必须使用带调试符号和 frame pointer 的构建。
只给 `rx_bench_server` 加 `-g -fno-omit-frame-pointer` 不够，因为
`libReactorX.a` 是单独编译的静态库；上一轮火焰图就是因为框架库缺少这些
flags，导致 `TCPConnection` 调用链断裂。

```bash
cmake -S . -B build \
  -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_CXX_FLAGS_RELEASE="-O2 -DNDEBUG -g -fno-omit-frame-pointer"
cmake --build build -j

cmake -S rebenchmark -B rebenchmark/build \
  -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_CXX_FLAGS_RELEASE="-O2 -DNDEBUG -g -fno-omit-frame-pointer"
cmake --build rebenchmark/build -j
```

两边最终的编译 flags 都应包含：

```text
-O2 -DNDEBUG -g -fno-omit-frame-pointer
```

因此：

- 有调试符号，火焰图能显示函数名；
- 保留 frame pointer，默认可用 `--call-graph fp`；
- 框架静态库和 benchmark 链接后的可执行文件都具备可解析的栈。

检查：

```bash
file rebenchmark/build/rx_bench_server
nm -C rebenchmark/build/rx_bench_server | grep -m3 'MainReactor'
```

### 2.2 权限

当前机器：

```text
perf_event_paranoid = 4
kptr_restrict = 1
```

普通用户不能采样。采集脚本必须用 root：

```bash
sudo python3 rebenchmark/scripts/collect_flamegraph.py ...
```

root 下 `perf` 可以采样；不需要永久修改 `perf_event_paranoid`。  
如果改用非 root + `CAP_PERFMON`，需要自行确认 perf 与内核符号权限；本方案按 root 设计。

### 2.3 FlameGraph 工具

脚本默认使用：

```text
/home/charon/FlameGraph/stackcollapse-perf.pl
/home/charon/FlameGraph/flamegraph.pl
```

也支持：

```bash
--flamegraph-dir /path/to/FlameGraph
```

前置检查：

```bash
test -x /home/charon/FlameGraph/stackcollapse-perf.pl
test -x /home/charon/FlameGraph/flamegraph.pl
perf --version
```

### 2.4 锁频

脚本内部调用 `bench_common.CpuLock`，会启动 `preflight.py --hold`：

- governor -> performance；
- no_turbo -> 0；
- `scaling_min_freq = scaling_max_freq`；
- 采集结束后恢复原状态。

因此**不要**在脚本外再跑一个 `preflight.py --hold`，否则会出现两个锁定进程。

## 3. 采集场景

默认 8 个 case，覆盖 5E 的 Sync/Async、raw/frame、11B/16KiB/64KiB：

| Case | Model | Protocol | Payload | Conns/Depth | Offered | 目的 |
|---|---|---|---:|---:|---:|---|
| raw_11b_sync_2m | sync | raw | 11B | 200/64 | 2M | 高包率服务端/客户端 |
| raw_11b_async_2m | async | raw | 11B | 200/64 | 2M | Async 调度成本 |
| raw_16k_sync_250k | sync | raw | 16KiB | 200/32 | 250K | 中等包服务端 |
| raw_16k_async_250k | async | raw | 16KiB | 200/32 | 250K | Worker 与拷贝 |
| raw_64k_sync_70k | sync | raw | 64KiB | 200/8 | 70K | 大包拷贝/TCP |
| raw_64k_async_70k | async | raw | 64KiB | 200/8 | 70K | 大包 + Worker |
| frame_64k_sync_d4_50k | sync | frame | 64KiB | 50/4 | 50K | 固定帧解析增量 |
| frame_64k_async_d4_60k | async | frame | 64KiB | 50/4 | 60K | 帧解析 + Worker |

说明：

- 默认只采 5E，不采 4E；4E 已退出正式主方案；
- 2M/250K/70K 是代表性稳态点，不追 3M 客户端边缘；
- 3M 客户端已经满核，适合单独用 `--client-only` 采客户端；
- 每个 case 同时采 server 和 client，除非传 `--server-only` 或 `--client-only`。

列出 case：

```bash
sudo python3 rebenchmark/scripts/collect_flamegraph.py --list-cases
```

只采指定 case：

```bash
sudo python3 rebenchmark/scripts/collect_flamegraph.py \
  --cases raw_11b_sync_2m,raw_11b_async_2m
```

## 4. 采样方法

每个 case：

```text
启动 server -> 等待就绪 -> 启动 5E client
-> client warmup
-> 同时 perf record -p server_pid
-> 同时 perf record -p client_pid
-> 采样窗口 18 s
-> client 结束 -> 停止 perf/server
-> perf script -> stackcollapse-perf.pl -> flamegraph.pl
```

默认参数：

```text
warmup          = 10 s
client duration = 30 s
sample window   = 18 s（clamp 到 duration - warmup - 2）
perf frequency  = 199 Hz
call graph      = fp
perf server cpu = 10（空闲）
perf client cpu = 10（P10 是 Sync/Async 都空闲的唯一核；P11 在 Async 是服务端 Worker）
```

选择 199 Hz 的原因：

- 30 s 内约 3.5k–6k 个样本，足够看主路径；
- 比 999 Hz 对被测进程的扰动小；
- 火焰图不需要事件级精度，过高频率会让采样开销进入结果。

`--call-graph fp` 依赖 `-fno-omit-frame-pointer`，当前 Release 构建已满足。
如果某些库函数缺少 frame pointer，可改用：

```bash
--call-graph dwarf
```

DWARF 更完整，但开销和转换时间更高；默认先用 fp。

## 5. 运行命令

先 dry-run：

```bash
sudo python3 rebenchmark/scripts/collect_flamegraph.py --dry-run
```

默认输出：

```text
rebenchmark/analysis/flamegraph/<timestamp>/
```

指定输出：

```bash
sudo python3 rebenchmark/scripts/collect_flamegraph.py \
  --out rebenchmark/analysis/flamegraph/20261213_night
```

只采服务端：

```bash
sudo python3 rebenchmark/scripts/collect_flamegraph.py --server-only
```

只采客户端：

```bash
sudo python3 rebenchmark/scripts/collect_flamegraph.py --client-only
```

建议在正式矩阵通过后的**夜间**执行；采集本身约 5–8 分钟，但会锁频并占用
客户端/服务端全部实验核，不应和正式矩阵同时跑。

## 6. 输出结构

```text
rebenchmark/analysis/flamegraph/<timestamp>/
├── summary.json
├── env.json                  # 由 CpuLock/preflight 写入
└── <case>/
    ├── cmd.txt
    ├── server.log
    ├── client_stdout.log
    ├── server_stats.jsonl
    ├── server.perf.data
    ├── server.perf.script
    ├── server.perf.log
    ├── server.folded
    ├── server.svg
    ├── client/
    │   └── client_result.json
    ├── client.perf.data
    ├── client.perf.script
    ├── client.perf.log
    ├── client.folded
    └── client.svg
```

`server.svg` / `client.svg` 是最终火焰图；  
`*.perf.data` 保留原始样本，后续可以重新转换；  
`*.perf.script` 是 `perf script` 文本；  
`*.folded` 是 FlameGraph 的折叠栈格式；  
`summary.json` 记录每个 case 的返回码、`qps_ratio`、客户端 CPU、
`client_limited`、错误和输出路径。

## 7. 有效性检查

每个 case 必须同时满足：

- `client_returncode=0`；
- `qps_ratio >= 0.98`（否则说明 perf 扰动或客户端受限）；
- `errors=0`、`timeouts=0`；
- `server.perf.data` 和 `client.perf.data` 非空；
- `perf script` 有样本、`*.svg` 能生成；
- `server.perf.log` / `client.perf.log` 没有 `Permission denied` /
  `lost samples` 大量出现。

如果 `qps_ratio` 低于 0.98：

- 先看 `client_limited` 和 `send_queue_max`；
- 把 `--freq` 降到 99 或缩短采样窗口；
- 不要用降速后的火焰图解释原速率下的瓶颈。

如果 `perf` 报告大量 lost samples：

- 降低 `--freq`；
- 确认 perf 采样进程没有和 server/client 抢数据核；
- 当前脚本把两个 perf 都放在 P10；P11 在 Async 是服务端 Worker，不能放
  perf wrapper。

## 8. 初步分析流程

先看单张图：

```bash
perf report -i rebenchmark/analysis/flamegraph/<ts>/raw_16k_sync_250k/server.perf.data \
  --stdio --no-children --sort comm,dso,symbol | head -40
```

再看 inclusive 成本：

```bash
perf report -i ... --stdio --children --sort comm,dso,symbol | head -40
```

分析顺序：

1. **自顶向下**：用户态/内核态各占多少；
2. **服务端**：MainReactor、SubReactor、Worker、TCP 栈、`memcpy`、allocator；
3. **客户端**：发送路径、`epoll`、`send`/`sendmsg`、`memcpy`、队列/分配器；
4. **Sync vs Async**：同样 payload/rate 下新增了哪些帧；
5. **raw vs frame**：协议解析/缓冲/粘包处理增量；
6. **11B vs 16KiB vs 64KiB**：包率、拷贝、系统调用、TCP 栈的变化。

只看单张图容易误判。至少比较：

```text
raw_11b_sync_2m       vs raw_11b_async_2m
raw_16k_sync_250k     vs raw_16k_async_250k
raw_64k_sync_70k      vs raw_64k_async_70k
raw_64k_sync_70k      vs frame_64k_sync_d4_50k
```

需要函数级定位时，再用：

```bash
addr2line -Cfipe rebenchmark/build/rx_bench_server <addr>
objdump -d --demangle rebenchmark/build/rx_bench_server | less
```

## 9. 优化闭环（用户自己改代码）

建议按以下顺序：

1. 用正式矩阵选 1–2 个代表点，确认瓶颈方向和 SLO 余量；
2. 用本脚本采同一组 case 的 server/client 火焰图；
3. 只列 3–5 个可验证热点，不直接大改架构；
4. 每次只改一个方向（拷贝、缓冲、系统调用、队列、分配器、锁/唤醒）；
5. 重新编译并重跑相同的正式点 + 相同的火焰图 case；
6. 比较 `goodput`、`P99`、`client_cpu_cores`、`server_cpu_pct` 和火焰图；
7. 如果指标变差，回滚；不要只凭火焰图变“好看”判断有效。

**不要在正式矩阵未通过前开始优化**；也不要把火焰图采样窗口的扰动当成
性能回归。

## 10. 可能的热点假设（待验证，不是结论）

这些只是采集后的检查清单：

- `epoll_wait` / `epoll_ctl` 的调用频率；
- `read` / `recv` / `send` / `write` 系统调用次数；
- `memcpy` / `memmove` 在协议缓冲、回显和队列中的占比；
- `std::string` / `std::vector` 扩容与 allocator；
- Async 的 `mutex` / `condition_variable` / 跨线程唤醒；
- `Channel`/`ConnectionToken` 哈希、查找、回调分发；
- TCP 栈的 `tcp_sendmsg`、`tcp_recvmsg`、`__dev_queue_xmit` 等内核路径；
- 客户端在 2M/3M 的发送队列和 busy-poll 成本。

## 11. 风险与限制

- 单机 loopback：客户端和服务端共享 CPU/内存带宽，不能直接外推到多机；
- perf 采样会带来开销，2M/250K/70K 是折中点；
- 火焰图是 CPU 采样，不直接反映内存延迟、锁等待、网络排队；
- 一次采集只代表当前构建、当前锁频、当前系统负载；
- 函数内联/尾调用可能让部分栈缺失；
- 4E 不在本阶段采集，避免和正式 5E 方案混用；
- 不做上层业务，因此本阶段结论只适用于 raw/frame 数据路径。

## 12. 与正式矩阵的关系

```text
锁频复测
  -> 完整正式矩阵（夜间，5E，158 点）
  -> 检查 summary/valid
  -> 火焰图采集（本方案）
  -> 用户做框架优化
  -> 重跑相同正式点 + 火焰图
```

火焰图脚本不是 formal runner 的一部分，也不会自动修改
`run_phase1.py` 或 `run_single_round.py`。正式矩阵和火焰图必须分开执行，
避免 perf 采样影响正式吞吐/P99 数据。