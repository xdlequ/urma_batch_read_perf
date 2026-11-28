# URMA 批量读（33 × 2KB value）两节点性能压测

基于本地代码库 `D:\code\coding_is_art\umdk`（URMA API 0.9）实现。client 节点每次调用一次
`urma_post_jetty_send_wr()` 提交一条含 **33 个 `URMA_OPC_READ` WR 的链表**（即一次 urma batch read），
从 target 节点预分配并注册的 **200 段 × 1 GiB = 200 GiB** value 池中随机读取 33 个 2 KB value。
统计 QPS、批量时延（avg / min / p50 / p90 / p95 / p99 / p99.9 / max）、带宽，并输出 CSV 与逐秒序列。

---

## 1. 接口分析结论（来自 umdk 源码）

| 项 | 结论 | 依据 |
|---|---|---|
| 批量读 API | **没有专用的"批量读"接口**。批量读 = 一次 `urma_post_jetty_send_wr()`（或 `urma_post_jfs_wr()`）提交 `urma_jfs_wr_t` 链表（`->next` 串联），每个 WR 为 `URMA_OPC_READ`。`urma_read()` 只是单 WR 封装（src/dst `num_sge=1`，`next=NULL`） | `urma_dp_api.c:162-188`，`URMA API Guide` 2.4.1.1 / 2.4.3.2 |
| READ 的 SGE 约束 | `rw.src.num_sge` **必须为 1**（UB 协议限制，`max_rsge=1`）；`rw.dst.num_sge ≤ UDMA_JFS_MAX_SGE_READ(6)` 且 ≤ jetty 的 `jfs_cfg.max_sge`；本方案 dst 也取 1（一个 value 一个本地 SGE） | `udma_u_jfs.c:436-438`，`udma_u_jfs.h` |
| WR 链长度上限 | udma provider 无显式上限；bond provider `BONDP_MAX_WR_LIST_NUM=256`、`BONDP_BATCH_POST_MAX_NUM=256`，整条链一次调度到同一路径。**33 在安全范围内** | `bondp_types.h`、`bondp_datapath.c` |
| JFS 深度计量 | 单 SGE READ 占 1 个 WQEBB，深度按 **WR 条数**计：33 个 value/批 ⇒ JFS depth = 在途批数 × 33 | `udma_u_common.h`（`UDMA_JFS_WQEBB 64`、`UDMA_SGE_SIZE 16`） |
| 完成语义 | `flag.bs.complete_enable=1` 的 WR 才生成 CR（perftest 的 `cq_mod` 模式：`complete_enable = ((idx+1) % cq_mod == 0)`）；默认 **保序完成**，不能依赖 `outorder_comp` | `perftest_run_test.c`，`urma_jfs_wr_flag_t` |
| 完成轮询 | `urma_poll_jfc()` 每次最多返回 **16** 个 CR；`urma_post_jfs_wr` 支持多线程重入；读完成前不得改写本地 buffer | `URMA API Guide` |
| 建链方式（与官方 `urma_sample.c` 一致） | `urma_init → get_device_by_name → query_device → get_eid_list → create_context → create_jfce → create_jfc → create_jfr(share_jfr=1) → create_jetty(jfs_cfg, priority) → register_seg`；TCP 交换 seg / jetty 信息；对端 `import_seg(NOMAP，沿用远端 ubva.va) → import_jetty(type=URMA_JETTY, tp_type) → bind_jetty(RC，两端各绑一次)` | `src/urma/examples/urma_sample.c` |
| 依赖 | 头文件 `/usr/include/ub/umdk/urma/urma_*.h`，运行时 `liburma.so`（dlopen provider `liburma-udma.so` / `liburma_ubagg.so`），链接 `-lurma -lpthread`；驱动 ubcore/uburma 已加载 | `umdk.spec`，`core/CMakeLists.txt` |

---

## 2. 方案设计

```
client 节点                                               target 节点
┌────────────────────────────────┐   TCP 18515 (带外)   ┌──────────────────────────────────────┐
│ urma_br_client                 │ ──────────────────▶ │ urma_br_target                       │
│  每线程: N jetty(共享1个JFC)   │  ① req/hello/seg表  │  200 GiB 池 = 200 段×1 GiB(THP+mlock) │
│   JFS depth=q×33/每jetty       │  ② 交换 jetty id    │   每段 urma_register_seg(access=READ)│
│   + 本地注册 buffer / NUMA绑核 │  ③ 两端 bind_jetty  │   value = xoshiro256**(seed, vidx)   │
│  热循环:                       │                     │   jetty × TARGET_JETTYS               │
│   post 33×READ 链 ─────────────┼── URMA RC READ ───▶ │   target jfc 可按组共享              │
│   poll_jfc(≤16 CR)             │ ◀── 数据 33×2 KiB ──│                                      │
│   批时延 = CR 时刻 - post 时刻  │  ④ R/B/E 命令       │                                      │
└────────────────────────────────└────────────────────└──────────────────────────────────────┘
```

- **数据集**：value 内容 = `xoshiro256**` 以 `(seed, vidx)` 确定性生成，256 个 64 位随机字 → 无连续/递增/重复模式；
  两端可独立重算，client 读回后逐 value 比对（precheck 16 个/线程 + 测后 `--verify N` 个）。
- **读取位置**：Lemire 无偏均匀抽样 `vidx ∈ [0, hot_values)`，`seg = vidx / vps`，`addr = seg.va + (vidx % vps) × 2048`。
- **内存**：`br_alloc_aligned` 一次 mmap 200 GiB（按 1 GiB 对齐），`MADV_HUGEPAGE`（默认 THP；可选 2M/1G hugetlb 或 4K），
  分块多线程填充，每块 `mlock`；启动前检查 `MemAvailable ≥ 池 + 5%`。
- **在途控制**：每线程 `inflight + 33 ≤ depth` 才 post（闭环保序，SQ 永不溢出）；`cq_mod=33` ⇒ 每批 1 个 CR；
  `inflight -= cq_mod` 精确核算。开环可选 `--target-qps`。
- **时延样本**：每线程独立缓冲，满了折半压缩（stride 翻倍），avg 用全量 `__int128` 累加（精确），分位数 nearest-rank。
- **完成队列（默认）**：brpc 式「共享 JFC + 专职 poller」：所有 jetty 轮转分摊到 `POLLER_THREADS` 个
  进程级共享 jfce/jfc/jfr，每个 JFC 由一条专职 poller 线程 `urma_poll_jfc` 收割，按 `user_ctx` 中的全局
  jetty id 把 CR 投递给对应 worker 的无锁 SPSC 环形队列；worker 只负责 post 和消费完成事件。
  `POLLER_THREADS=0` 回退为 worker 自己轮询（旧的每线程共享 JFC 模式）。

## 3. 目录

```
urma_batch_read_perf/
├── SERVER_SETUP.md       可直接粘贴到服务器的配置块 + 参数速查 + 一键运行说明
├── Makefile              make | make mock | make selftest | make clean
├── perf.env              所有可调参数（target / client / sweep / 路径，默认值）
├── perf.server.env       可选：由 SERVER_SETUP.md 的配置块生成，覆盖 perf.env 默认值
├── auto_perf.sh          一键编排：target/client/local/all × serve/smoke/quick/full/sweep/stop
├── run_target.sh         target 节点：check / build / start / status / log / stop
├── run_client.sh         client 节点：check / build / smoke / run / sweep / report
├── src/
│   ├── br_util.h/.c      PRNG、value 生成/校验、时延缓冲、分位数、TCP、线格式、内存/NUMA
│   ├── br_urma.h/.c      urma 封装：设备、jetty(JFCE/JFC/JFR/JFS)、bind/advise、seg 注册/导入
│   ├── urma_br_target.c  target 端
│   ├── urma_br_client.c  client 端
│   └── br_selftest.c     辅助代码单元测试（make selftest）
├── tools/
│   ├── mock_urma.c       liburma 替身（无硬件时做功能冒烟，数字无性能含义）
│   └── mock_smoke_test.sh
└── build/                产物：urma_br_target、urma_br_client、selftest、mock/
```

## 4. 执行计划

| 步骤 | 节点 | 操作 | 说明 |
|---|---|---|---|
| 0 准备 | 两端 | 安装 umdk（liburma.so、头文件、驱动）；关闭 swap 或确保 mlock；THP 设为 `always`/`madvise`；root 或 `limits.conf` 放开 `memlock` | target 内存 ≥ 210 GiB 可用 |
| 1 分发 | 两端 | 把 `urma_batch_read_perf/` 目录拷到两端同一路径 | 不需要 umdk 源码（头文件已随包安装时） |
| 2 编译 | 两端 | `./run_target.sh build` / `./run_client.sh build` | 头文件不在默认路径时 `URMA_INC=<含 urma_api.h 的目录>`；库不在默认路径时 `LD_LIBRARY_PATH=` |
| 3 配置 | 两端 | 编辑 `perf.env`，或按 `SERVER_SETUP.md` 把配置块贴到服务器生成 `perf.server.env` | 优先级：命令行 > `perf.server.env` > `perf.env` |
| 3.5 一键 | 两端/单端 | `./auto_perf.sh --mode target --action serve` / `--mode client --action full` / `--mode all --action full` | 自动串起第 4~10 步，退出时清理 target |
| 4 检查 | 两端 | `./run_target.sh check`、`./run_client.sh check` | 库/设备/内存/THP/端口可达 |
| 5 初始化+启动读服务 | target | `./run_target.sh start` | 分配→填充（多线程，打印进度/GiB/s）→mlock→注册 200 段→建 jetty→监听；出现 `TARGET_READY` 即可 |
| 6 冒烟 | client | `./run_client.sh smoke` | 1 线程 1 在途 5 s，precheck 通过才继续 |
| 7 单点压测 | client | `THREADS=8 QP_DEPTH=8 DURATION=60 ./run_client.sh run` | 屏幕打印 summary，CSV 追加一行，逐秒序列落盘 |
| 8 扫描 | client | `./run_client.sh sweep`（线程 × 深度矩阵）→ `./run_client.sh report` | 每点一行 CSV；找 QPS 饱和点与时延拐点 |
| 9 开环（可选） | client | `TARGET_QPS=< batches/s > ./run_client.sh run` | 验证给定速率下的时延；日志中 `rate slot missed` 表示未达到目标速率 |
| 10 清理 | target | `./run_target.sh stop` | 释放 200 GiB 与注册资源 |

## 5. 运行方式

```bash
# ---- target 节点 ----
cd urma_batch_read_perf && vi perf.env          # DEV_NAME / TRANS_MODE / TP_TYPE / SEGS / HUGEPAGE ...
./run_target.sh check
./run_target.sh start                           # 后台运行，日志 logs/target.log；等待 TARGET_READY
./run_target.sh status ; ./run_target.sh log    # 观察；可连续服务多次 client 运行
./run_target.sh stop

# ---- client 节点 ----
cd urma_batch_read_perf && vi perf.env          # TARGET_IP / PORT / DEV_NAME ...
./run_client.sh check
./run_client.sh smoke
./run_client.sh run                             # 默认 8 线程 × 8 在途，预热 10 s，测量 60 s
THREADS=16 QP_DEPTH=16 DURATION=120 HOT_SEGS=16 CPUS="0-15" ./run_client.sh run
TARGET_QPS=400000 ./run_client.sh run           # 开环
./run_client.sh sweep && ./run_client.sh report
```

直接使用二进制（不经脚本）：

```bash
# target
ulimit -l unlimited; ./build/urma_br_target -d udma2 -m rc -t rtp -n 200 -g 1G -s 2048 --hugepage thp -j 16 -p 18515
# client
./build/urma_br_client -S <target_ip> -p 18515 -d udma2 -T 8 -q 8 -Q 33 -H 200 -w 10 -D 60 --verify 64 \
    --csv results/summary.csv --ts-file results/run1_ts.csv
```

一键模式（完整配置块与参数说明见 `SERVER_SETUP.md`，可整段复制粘贴到服务器）：

```bash
# target 节点：初始化 200 GiB 数据池并持续提供读服务
./auto_perf.sh --mode target --action serve

# client 节点：检查 → 冒烟 → 压测 → 报表
./auto_perf.sh --mode client --action full

# 只在一台机器操作：SSH 拉起 target → 本地压测 → 自动停 target
./auto_perf.sh --mode all --action full --dry-run   # 先核对命令
./auto_perf.sh --mode all --action full
```

`--action` 还支持 `smoke`（5 s 功能检查）、`quick`(10 s)、`sweep`（矩阵扫描）、`stop`（停 target）。

无 urma 硬件环境做功能验证：`make mock && tools/mock_smoke_test.sh`（或 `make selftest`、
`SERVER_SETUP.md` 第 3 节的 `auto_perf.sh --mode local --action quick --skip-check`）。

## 6. 关键配置参数

| 参数 | 位置 | 默认 | 说明 |
|---|---|---|---|
| `SEGS` / `SEG_SIZE` / `VALUE_SIZE` | perf.env(target) | 200 / 1G / 2048 | 池 = 200 段 × 1 GiB，每段 `register_seg` 一次，value 固定 2 KB |
| `POOL_SIZE` | perf.env(target) | 空 | 直接指定池总长度（K/M/G），按 `SEGS` 均分；空 = `SEGS` × `SEG_SIZE` |
| `FILL_MODE` | perf.env(target) | full | `full` 全量随机（可校验）/ `touch` 每页写 1 字节（快，内容非随机）/ `none` 不触碰（最快） |
| `HUGEPAGE` | perf.env(target) | thp | none(4K) / thp / 2m / 1g；2m/1g 需预留 hugetlb |
| `NUMA_POLICY` | perf.env(target) | default | `default` / `interleave` / `node:N` / `local`；`local` 按节点绑核+本地分配，填充后打印页分布 |
| `FILL_THREADS` | perf.env(target) | 32 | 填充线程数；填充吞吐打印在日志 |
| `FILL_CPUS` | perf.env(target) | 空 | 显式指定填充线程 CPU 列表，如 `"0-15,32-47"`；自动绑核（不依赖拓扑是否可见） |
| `TARGET_SEED` | perf.env(target) | 0(随机) | 固定值可复现数据集；seed 随 hello 下发给 client |
| `LOCK_MEM` / `NON_PIN` | perf.env(target) | 1 / 0 | mlock 驻留；non_pin 需设备 `feature.non_pin` |
| `TARGET_JETTYS` | perf.env(target) | 16 | 必须 ≥ client `THREADS × JETTYS_PER_THREAD` |
| `TARGET_JETTYS_PER_JFC` | perf.env(target) | 0 | 每 N 个 jetty 共享一组 jfce/jfc/jfr；0 = 全部共享一个 JFC，1 = 每个 jetty 独立 |
| `THREADS` (`-T`) | perf.env(client) | 8 | poll worker 数；总 jetty 数 = `THREADS × JETTYS_PER_THREAD` |
| `JETTYS_PER_THREAD` | perf.env(client) | 1 | 每线程 jetty 数；每 jetty 独立在途预算与保序完成核算 |
| `SHARE_JFC` | perf.env(client) | 1 | 1 = 同线程 jetty 共享一个 JFC；0 = 每 jetty 独立 JFC |
| `POLLER_THREADS` | perf.env(client) | 1 | brpc 式「共享 JFC + 专职 poller」：所有 jetty 轮转分摊到 N 个进程级共享 JFC，每个 JFC 由一个专职线程 `urma_poll_jfc` 收割并把 CR 投递给对应 worker；worker 只负责 post。0 = 回退到原「worker 自己轮询」；`SHARE_JFC=0` 时自动关闭 poller |
| `POLLER_CPUS` | perf.env(client) | 空 | poller 线程绑核，`"8-15"` / `"0-3,32-35"`；空 = 不绑核 |
| `CLIENT_NUMA` | perf.env(client) | off | `off` / `interleave` / `auto`；`auto` 需配 `CPUS`，绑核后按 CPU 所属节点绑内存，再创建 jetty/注册 buffer |
| `QP_DEPTH` (`-q`) | perf.env(client) | 8 | 每线程**且每 jetty**在途批数；**JFS depth = QP_DEPTH × 33** |
| `CQ_MOD` (`-Q`) | perf.env(client) | 33 | 每 N 个 WR 一个 CR，须整除 33（33/11/3/1）；33 = 每批 1 个 CR，最低开销 |
| `WARMUP` / `DURATION` | perf.env(client) | 10 / 60 | 预热不计入；测量窗口内的完成才计入统计 |
| `TARGET_QPS` (`-R`) | perf.env(client) | 0 | 0 = 闭环（尽力）；>0 = 开环按总速率定速 |
| `HOT_SEGS` (`-H`) | perf.env(client) | 200 | 只在前 N 段随机读：控制工作集 N GiB（缓存/TLB 影响） |
| `CPUS` (`--cpus`) | perf.env(client) | 空 | 线程绑核，`"0-7"` / `"0-3,32-35"` |
| `VERIFY` / precheck | perf.env(client) | 64 / 开 | 测后比对 N 个 value；每线程测前比对 16 个；`--no-precheck` 关闭 |
| `MAX_SAMPLES` | perf.env(client) | 2e7 | 分位数样本上限（总量，按线程均分），超出后自动抽样压缩 |
| `TRANS_MODE` / `TP_TYPE` / `PRIORITY` / `EID_INDEX` | perf.env | rc / rtp / -1 / -1 | client 未显式指定时沿用 target hello 中的模式 |

## 7. 统计口径

- **QPS**：测量窗口内完成的批数 / 窗口秒数；`value_reads = QPS × 33`；带宽 = QPS × 33 × 2048 B。
- **时延**：一批 33 个 value 的端到端时延 = 最后一个 CR 被 poll 到的时刻 − post 时刻（含本地 post 开销与 poll 粒度）。
  输出 avg（全量精确）、min、p50、p90、p95、p99、p99.9、max（nearest-rank）。
- **输出**：屏幕 summary；`results/summary.csv`（每运行一行：配置 + QPS + 各分位）；`results/<时间>_<tag>_ts.csv`（逐秒 QPS/avg）；完整日志。
- `errors` 非 0 表示有 worker 失败、CR 错误或数据比对失败，该点结果不可用。

## 8. 约束与注意事项

1. **保序完成**：方案依赖 udma 默认保序完成；不要设置 `outorder_comp`，也不要用 `--lock-free` 除非确认仍保序。
2. **RC 建链**：client 与 target 各自 `bind_jetty`；client 异常退出（kill -9、崩溃）后 target 侧 TP 可能进入错误态，
   建议 `./run_target.sh stop && start` 再继续；正常结束（进程退出关闭 TCP）时 target 自动 unbind 并可服务下一个 client。
3. **`THREADS × JETTYS_PER_THREAD` ≤ `TARGET_JETTYS`**；JFS depth ≤ 设备 `max_jfs_depth`（启动时检查并报错）。共享 JFC 时其深度按组内 jetty 数放大，驱动会对超过 `max_jfc_depth` 的情况告警并截断。
4. **target 内存**：200 GiB 全部驻留（mlock + 填充触碰），需 `MemAvailable ≥ 210 GiB`；若 mlock 失败会告警，
   务必确保无 swap 或 mlock 成功，否则 value 可能被换出影响时延。
5. **bond 设备**（`bonding_dev_x`）：一条 WR 链走同一路径，33 ≤ 256 上限；可用多线程哈希到不同路径。
6. **时延测量误差**：poll 粒度（每轮 ≤16 CR）与 `cq_mod` 有关；`cq_mod<33` 时批时延按该批最后一个 CR 的 poll 时刻计。
7. 本工程在无硬件环境中以 umdk 头文件 `-Wall -Wextra -Werror` 编译通过，并用 mock provider 完成端到端冒烟；
   **尚未在真实 urma 硬件上验证**，首次上机请先 `smoke`，再跑短时长（`DURATION=10`）。
8. **初始化太慢时**：用 `POOL_SIZE=16G` 直接缩小池长度（仍 200 段），并用 `FILL_MODE=touch` 或 `none`
   跳过全量随机数据生成；此时 value 内容不再是随机的，client 会自动跳过内容校验。
   两种快速模式都要设 `LOCK_MEM=0`，否则 `mlock` 会重新触碰全部页、抵消加速。
   完整示例见 `SERVER_SETUP.md` 第 3.5 节；需要数据正确性时切回 `FILL_MODE=full`。

## 9. 故障排查

| 现象 | 处理 |
|---|---|
| `urma_init failed` / `get_device_by_name failed` | 驱动未加载或 `DEV_NAME` 错：`urma_admin show`；检查 perf.env |
| `MemAvailable ... < required` | 内存不足：释放内存或 `FORCE=1`（不推荐）；或减小 `SEGS` |
| `mlock() failed with errno=1` | 非 root 且 memlock 受限：root 运行或 `/etc/security/limits.conf` 放开 |
| `cannot connect to target` | target 未到 `TARGET_READY`、`TARGET_IP/PORT` 错或防火墙 |
| `DATA MISMATCH` | 数据面或寻址错误：核对 seed/地址；不要继续压测 |
| `completion record with error status` | 多为 RC 断链/对端重启：重启 target 后重跑；`urma_admin` 看 TP 状态 |
| `urma_post_jetty_send_wr failed` | 理论上不应发生（在途已受控）；若出现请连同日志反馈 |
| `SQ overflow`（仅 mock） | 在途核算错误，属测试程序缺陷 |
