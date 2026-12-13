# 火焰图分析（20261213_perf_fp）

> 数据目录：`rebenchmark/analysis/flamegraph/20261213_perf_fp/`
> 采集时间：2026-12-13 22:03–22:09；`raw_11b_sync_2m` 于 22:53–22:54 补采
> 构建：`-O2 -DNDEBUG -g -fno-omit-frame-pointer`（框架和 benchmark 都带 frame pointer）
> 采样：`perf record -F 199 -g --call-graph fp -p <pid>`，约 18 s/进程
> 本文件只做热点归因；不修改框架代码，不把采样窗口 QPS 当作正式吞吐数据。
> 上一轮 `20261213_perf_baseline` 的框架静态库没有 `-g` /
> `-fno-omit-frame-pointer`，调用链不可用，已作废。

## 1. 采集有效性

| Case | 状态 | Goodput | qps_ratio | Client CPU | Server CPU 中位数 | P99 |
|---|---|---:|---:|---:|---:|---:|
| `raw_11b_sync_2m` | 有效（客户端满核） | 1,999,937 | 1.000 | 5.000 | 281.1% | 616 µs |
| `raw_11b_async_2m` | 采样有效，但客户端满核 | 1,999,890 | 1.000 | 4.997 | 393.2% | 792 µs |
| `raw_16k_sync_250k` | **有效** | 249,978 | 0.9999 | 3.781 | 278.7% | 2,368 µs |
| `raw_16k_async_250k` | 客户端受限，不能算服务端容量点 | 198,842 | 0.795 | 4.994 | 507.2% | 40,448 µs |
| `raw_64k_sync_70k` | **有效** | 69,997 | 1.000 | 2.715 | 299.1% | 460 µs |
| `raw_64k_async_70k` | 客户端受限，不能算服务端容量点 | 49,108 | 0.702 | 4.994 | 508.7% | 39,936 µs |
| `frame_64k_sync_d4_50k` | **有效** | 49,996.7 | 1.000 | 1.795 | 226.8% | 1,088 µs |
| `frame_64k_async_d4_60k` | **有效** | 59,997.8 | 1.000 | 2.116 | 345.5% | 392 µs |

说明：

- 8 个 case 现有完整 perf/SVG。`raw_11b_sync_2m` 首次在 19000 端口因
  残留监听/`TIME_WAIT` 报 `Bind failed`，22:53–22:54 在 19100 端口补采成功；
  补采 `qps_ratio=1.000`、`errors=0`、`timeouts=0`，实际 P99 616 µs。
- `raw_11b_sync_2m` 和 `raw_11b_async_2m` 的客户端都已满核
  （`cpu_saturated=1`，5.0 / 4.997 核）；两组只用于观察 11B 路径，
  不能据此推断服务端容量。`raw_11b_sync_2m` 虽然 `client_limited=0`，
  但客户端已无余量，不能把 2M 当作服务端容量点。
- `raw_16k_async_250k`、`raw_64k_async_70k` 的 `client_limited=1`，
  qps_ratio 分别只有 0.795 / 0.702；其服务端火焰图可用于观察 async 路径，
  但不能当作“70K/250K 下的服务端容量热点”。
- `raw_16k_sync_250k`、`raw_64k_sync_70k`、两个 frame case 的客户端没有受限，
  是本次最可信的服务端数据。
- 服务端 CPU 是 `server_stats.jsonl` 中 `process_cpu_pct` 的中位数；
  采集期间约 40 个 1 s 统计点。

## 2. 栈质量与统计口径

本轮框架库和 benchmark 都使用：

```text
CXX_FLAGS = -O2 -DNDEBUG -g -fno-omit-frame-pointer -std=gnu++20
```

因此 `--call-graph fp` 能看到 `TCPConnection`、`SubReactor`、`Dispatcher`、
`BenchmarkServer` 等符号，`__memmove` 也不再全部落在 root / `[unknown]`。

统计口径：

- 百分比按 `perf` 的 period（cycles）加权，不是简单样本计数；sync/frame 的
  folded 总权重与 `perf.script` 的 period 总和完全一致。
- async case 的 folded 总权重只有 `perf.script` period 的 75%–85%
  （`raw_11b_async=75.4%`、`raw_16k_async=85.0%`、`raw_64k_async=85.0%`、
  `frame_async=81.2%`）。说明一部分 async 样本没有可用栈；async 数值只能
  作方向性参考，不能和 sync/frame 的百分比直接比。
- 深层内联仍有噪声：例如 `__memmove` 的部分栈落在
  `~ByteStream -> ~basic_string` 上，而析构函数本身不调用 `memmove`；
  这类栈只能说明“在 ByteStream 生命周期附近”，不能当作精确调用点。

## 3. 线程分布

按 `perf.script` 的 TID 分组统计样本数和 period。sync 的 TID 结构是
`1 main + 4 sub`；async 的 TID 结构是 `1 main + 4 sub + 4 worker`（按 TID
创建顺序推断）。

| Case | main | 4 个 Sub | 4 个 Worker |
|---|---:|---:|---:|
| `raw_16k_sync_250k` | 0.1% | 24.7%–25.5% | — |
| `raw_64k_sync_70k` | 0.1% | 24.4%–25.6% | — |
| `frame_64k_sync_d4_50k` | 0.1% | 21.9%–28.5% | — |
| `raw_11b_sync_2m` | 0.1% | 23.9%–27.7% | — |
| `raw_11b_async_2m` | 0.2% | 6.9%–10.5% | 15.0%–16.2% |
| `raw_16k_async_250k` | 0.1% | 3.4%–6.4% | 19.2%–19.5% |
| `raw_64k_async_70k` | 0.1% | 3.3%–6.4% | 19.3%–19.4% |
| `frame_64k_async_d4_60k` | 0.1% | 2.2%–9.2% | 14.7%–20.2% |

观察：

- 长连接稳态下 main 只有约 0.1% 的样本，基本不参与数据面；
- sync 的 CPU 几乎平均落在 4 个 SubReactor；
- async 的 CPU 主要在 4 个 worker，SubReactor 承担事件/分发；
- 本轮没有 connect-churn 负载，因此**没有 MainReactor 批量分发的证据**；
  这不代表它不会在短连接场景成为热点。

## 4. 服务端热点

百分比默认是 inclusive；标 `self` 的是叶子函数自身占比。inclusive 会重叠，
不能把同一列的多个函数相加。

### 4.1 Sync / frame 有效点

| 符号 | 11B sync | 16K sync | 64K sync | frame 64K sync | frame 64K async |
|---|---:|---:|---:|---:|---:|
| `on_read` | 28.72% | 72.97% | **79.01%** | **79.64%** | 60.72% |
| `on_send` | **56.21%** | 21.81% | 18.60% | 18.61% | 17.85% |
| `__libc_read` | 14.99% | 41.25% | 42.74% | 40.70% | 41.87% |
| `__libc_send` | **50.56%** | 20.00% | 18.07% | 17.92% | 17.30% |
| `__memmove_avx_unaligned_erms` | 0.16% self | 11.99% self | **25.53% self** | **27.46% self** | 23.83% self |
| `_copy_to_iter` | 2.28% self | 7.98% self | 7.95% self | 7.35% self | 7.02% self |
| `_copy_from_iter` | 0.46% self | 2.28% self | 3.25% self | 3.77% self | 2.70% self |
| `publish_stream` | 8.92% | 15.61% | 18.15% | 21.08% | 1.49% |
| `send_operation` | 5.75% | 7.20% | 9.37% | 4.79% | 4.28% |
| `handle_operation` | 6.02% | 10.64% | 12.51% | 8.04% | 9.74% |
| `std::__cxx11::basic_string` | 9.23% | 18.88% | 19.63% | 22.07% | 4.77% |
| `epoll_ctl` | **10.93%** | 5.23% | 1.60% | 1.27% | 1.08% |
| `entry_SYSCALL_64` | **85.92%** | 67.26% | 62.10% | 58.77% | 62.35% |

关键变化：

- 64 KiB sync 的 `on_read` inclusive 从上一轮误读的 51.7% 修正为 **79.0%**；
  这不是函数变重，而是上一轮无 frame pointer 时调用链丢失，导致
  `on_read` 的业务/分发子路径没有被计入。
- 64 KiB sync 的 `__memmove` 仍然是最突出的用户态叶子：**25.53% self**；
  `_copy_to_iter` + `_copy_from_iter` 合计约 **11.2% self**。
- 16 KiB sync 的 `__memmove` 为 **11.99% self**，明显低于 64 KiB；
  `_copy_to_iter` + `_copy_from_iter` 约 **10.3% self**。
- 11B sync 是另一种形状：`on_send=56.21%` 高于 `on_read=28.72%`，
  `__memmove` 仅 **0.16% self**，`_copy_to_iter + _copy_from_iter` 约
  **2.74% self**；主要成本在发送/接收 syscall、`epoll_ctl=10.93%` 和内核
  网络栈，不是用户态拷贝。
- 11B sync 的 `entry_SYSCALL_64=85.92%`、`syscall=82.24%`；按叶子帧粗略
  分类，内核相关约 72%，用户态约 28%。内核 self 中较明显的是
  `nft_do_chain=3.37%`、`do_epoll_ctl=3.00%`、`skb_release_data=1.73%`，
  其中包含本机 loopback、netfilter/AppArmor 和 socket/epoll 管理成本。
- 64 KiB sync 的 `publish_stream=18.15%`、`send_operation=9.37%` 都嵌套在
  `on_read=79.01%` 内，不能与 `on_read` 相加。
- `to_send` 在表中几乎看不到（约 0.02%），因为它被内联进 `send_operation`；
  `send_buf.append` 的实际成本落在 `__memmove` 里。
- frame sync 的结构与 raw 64K sync 接近；`publish_stream` 更高（21.08%），
  说明固定帧路径在 ByteStream 发布/回调附近有额外成本。
- frame async 的 `publish_stream` 只有 1.49%，因为 async 的业务回调主要在
  worker 上执行，sub 线程不再同步承载完整的 `publish_stream` 路径。

### 4.2 raw async（客户端受限，仅方向性）

| 符号 | 16K async | 64K async | 11B async |
|---|---:|---:|---:|
| `on_read` | 54.77% | 54.88% | 29.69% |
| `on_send` | 20.85% | 21.20% | 22.63% |
| `__libc_read` | 35.04% | 35.74% | 16.98% |
| `__libc_send` | 20.67% | 21.06% | 17.90% |
| `__memmove` | 28.70% self | 28.96% self | 1.01% self |
| `_copy_to_iter` | 15.72% self | 16.33% self | 1.45% self |
| `_copy_from_iter` | 10.88% self | 11.21% self | 0.30% self |
| `send_operation` | 5.84% | 5.29% | 5.55% |
| `handle_operation` | 15.60% | 15.52% | 6.69% |
| `epoll_ctl` | 0.95% | 0.94% | 9.64% |

说明：

- 16K/64K async 的 server CPU 中位数约 507%–509%，但客户端只有约 199K/49K
  qps（qps_ratio 0.795/0.702）；这些百分比描述的是“客户端受限时服务端仍在做
  什么”，不是服务端容量上限。
- 11B async 的客户端 CPU 4.997 核，服务端 393%，同样不能外推服务端上限；
  它的特点是 `epoll_ctl=9.64%`、`__memmove=1.01%`，与 11B 小包路径一致。
- async 的 folded 权重不完整（见 §2），因此 async 百分比只用于判断路径形状，
  不用于和 sync/frame 做精确数值比较。

## 5. `__memmove` 归因

这一轮终于能给 `__memmove` 找到上层调用点，但仍不能做到逐字节精确。

### 5.1 64 KiB sync

`__memmove_avx_unaligned_erms` 合计 **25.53% self**，按最长数据路径归到三类：

| 数据路径 | 占比 | 证据 |
|---|---:|---|
| `send_operation` | **8.21%** | 栈为 `__memmove -> send_operation`；位于同步发送分支 |
| `publish_stream` | **7.92%** | 栈落在 `publish_stream` 和 ByteStream 回调/生命周期附近 |
| `on_read` | **9.40%** | 其中 `resize -> append -> _M_replace_aux` 为 **4.12%** |
| 其中：`on_read -> ~ByteStream` | 5.28% | 栈在 `~ByteStream -> ~basic_string`，但析构不应调用 memmove |

解释：

- **4.12% 是明确的 `recv_buf` 扩容拷贝**。栈是
  `on_read -> resize -> resize -> append -> _M_replace_aux -> _M_data -> __memmove`。
- **8.21% 在 `send_operation` 内**，但 `to_send` 被内联，无法仅凭栈区分
  “按值参数复制” 和 “`send_buf.append` 复制”。
- `publish_stream` 的 7.92% 与 `ByteStream` 按值传递/回调生命周期吻合，
  但深层栈里出现 `_M_valid`、`operator()`、variant 析构等帧，不能当作
  精确的复制字节数。
- 5.28% 落在 `~ByteStream -> ~basic_string` 上。析构函数本身不调用
  `memmove`，这部分应视为**内联/回栈误归因**，不能直接说成“析构拷贝”。

### 5.2 16 KiB sync

`__memmove` 合计 **11.99% self**：

| 数据路径 | 占比 | 证据 |
|---|---:|---|
| `publish_stream` | 4.69% | ByteStream 发布/回调 |
| `on_read` | 4.48% | 其中 `resize -> append` 为 **2.25%** |
| `send_operation` | 2.81% | 同步发送分支 |

16K 与 64K 的结构相同，只是 `recv_buf` 扩容和发送/发布复制的字节数更小。
64K 的 `__memmove` 是 16K 的约 2.1 倍，而 payload 是 4 倍，说明大包下
单次拷贝的 cache/内存带宽成本更高，同时 64K 每请求的扩容次数也更多。

## 6. 内核 <-> 用户拷贝

| Case | `_copy_to_iter` self | `_copy_from_iter` self | 合计 |
|---|---:|---:|---:|
| 16K sync | 7.98% | 2.28% | **10.26%** |
| 64K sync | 7.95% | 3.25% | **11.20%** |
| frame 64K sync | 7.35% | 3.77% | **11.12%** |
| frame 64K async | 7.02% | 2.70% | **9.72%** |
| 16K async | 15.72% | 10.88% | **26.60%** |
| 64K async | 16.33% | 11.21% | **27.54%** |

在有效的 16K/64K sync 点：

```text
__memmove          10.5%–25.5% self
_copy_to/from_iter 10.3%–11.2% self
```

也就是说，**用户态 `memmove/memcpy` 仍然是更大的一项**；内核/用户拷贝
合计约一成左右。async 的 `_copy_to_iter` 更高，但 async case 的客户端受限，
且 folded 权重不完整，不能直接外推到 sync 的服务端容量结论。

## 7. 客户端侧

客户端的关键符号（inclusive，除标注外）：

| Case | 主要成本 | Client CPU |
|---|---|---:|
| `raw_11b_sync_2m` | `__libc_send=64.45%`, `epoll_ctl=15.90%`, `entry_SYSCALL_64=84.63%` | 5.000（满核） |
| `raw_11b_async_2m` | `__libc_send=70.50%`, `epoll_ctl=14.44%`, `entry_SYSCALL_64=86.63%` | 4.997（满核） |
| `raw_16k_sync_250k` | `__libc_send=67.47%`, `_copy_to_iter=13.30%`, `_copy_from_iter=7.48%`, `__memset=6.26%` | 3.781 |
| `raw_64k_sync_70k` | `__libc_send=46.75%`, `__memset=16.26%`, `_copy_to_iter=12.86%`, `_copy_from_iter=10.67%` | 2.715 |
| `frame_64k_sync_d4_50k` | `__libc_send=50.18%`, `_copy_to_iter=15.58%`, `_copy_from_iter=12.14%`, `__memset=10.71%` | 1.795 |
| `frame_64k_async_d4_60k` | `__libc_send=45.56%`, `_copy_to_iter=14.72%`, `_copy_from_iter=12.29%`, `epoll_wait=7.95%` | 2.116 |

说明：

- 11B 客户端已经跑满 5 核，`epoll_ctl` 和 syscall 占主导；它的服务端火焰图
  不能用来判断服务端上限。
- 16K/64K raw async 客户端均 `client_limited=1`，其 qps 低于目标；
  这两个 async 点的服务端百分比只能说明路径，不是容量结论。
- 64K sync 客户端的 `__memset` 主要来自 benchmark payload 生成/清零，
  是测试工具成本，不是服务端热点。

## 8. 结论

1. **新的 profiling 基线可用**：框架和 benchmark 都带
   `-g -fno-omit-frame-pointer`；sync/frame 的 folded period 与 perf period
   完全对齐，`on_read`、`publish_stream`、`send_operation` 等调用链可见。
2. **上一轮 `on_read=51.7%` 是低估值**。64K sync 在完整栈下为 **79.01%**；
   它包含接收、业务回调和同步发送分支，不能把 `publish_stream` /
   `send_operation` 再加一次。
3. **64K sync 的最大用户态叶子仍是 `__memmove`（25.53% self）**。
   可直接确认的部分包括：
   - `send_operation` 8.21%；
   - `on_read` 内的 `recv_buf.resize` 4.12%；
   - `publish_stream` / ByteStream 生命周期附近 7.92%，但深层栈仍有噪声。
4. **16K sync 的形状相同但更轻**：`__memmove=11.99%`，
   内核/用户拷贝约 10.3%；64K 的绝对拷贝压力和 cache 成本明显更高。
5. **长连接稳态下 main 线程约 0.1%**；4 个 Sub（sync）或 4 个 worker +
   4 个 Sub（async）承担数据面。当前数据没有 connect-churn，不能据此评价
   MainReactor 批量分发。
6. **11B 小包路径不同**：sync 的 `__memmove=0.16%`、`on_send=56.21%`、
   `on_read=28.72%`、`epoll_ctl=10.93%`、`entry_SYSCALL_64=85.92%`，
   主要成本在发送/接收 syscall、epoll 和网络栈；async 的 `__memmove=1.01%`。
   两组 11B 客户端都满核，不能外推服务端容量。
7. **raw async 两个点不能作为容量点**：客户端受限、qps_ratio 0.70–0.80；
   async 的 folded 权重也只有 75%–85%。frame async 本轮有效。

## 9. 数据限制

- 本轮 8 个 case 均有数据。`raw_11b_sync_2m` 首次在 19000 端口
  `Bind failed`，22:53 在 19100 补采成功；其 `server.folded` /
  `client.folded` 总权重与 perf period 完全一致。
- `raw_11b_sync_2m`、`raw_11b_async_2m` 客户端满核；`raw_16k_async_250k`、
  `raw_64k_async_70k` 客户端受限；这四组不能用于服务端容量结论。
- async 的 folded 总权重低于 perf period，部分样本没有可用栈；
  async 百分比只作路径观察。
- `__memmove` 的深层内联/`~ByteStream` 回栈仍不可靠；只有顶层调用点
  （`send_operation`、`resize/append`、`publish_stream`）可以直接引用。
- 单机 loopback：客户端和服务端共享内存带宽；火焰图是 CPU 采样，
  不反映内存延迟、锁等待和网络排队。
- 本轮只做分析，不包含任何框架优化或优化方案。