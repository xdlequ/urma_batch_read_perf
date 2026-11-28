# 服务器一键配置与运行（可直接复制粘贴）

本文件中的 **每个 bash 代码块都可以整段复制、粘贴到对应服务器的 shell 执行**：代码块先写入
`perf.server.env`（只写需要修改的参数，其余沿用 `perf.env` 默认），再调用 `auto_perf.sh`
自动完成「编译 → 检查 → 初始化数据池 → 启动读服务 → 冒烟 → 压测 → 汇总 → 清理」。

> 自动脚本是 `auto_perf.sh`；它依次调用已有的 `run_target.sh` / `run_client.sh`。
> 配置优先级：**命令行选项 > `perf.server.env` > `perf.env` 默认值**。

### 最省事：用 `quickstart.sh`

不想自己拼配置块时，把这个脚本拷到两端同一目录，**只改脚本顶部的 `DEV_NAME` 和 `TARGET_IP`**，然后：

```bash
# target 节点
./quickstart.sh target        # 写快速初始化配置 + 常驻读服务（停止用 ./quickstart.sh stop）

# client 节点
./quickstart.sh client        # 冒烟 + 正式压测（CLIENT_ACTION=sweep 可改成矩阵）

# 只在一台机器上操作
./quickstart.sh all           # SSH 拉起 target，本地压测，退出自动停

# 无 URMA 硬件时先验收流程
./quickstart.sh mock
```

它会自动写入 `perf.server.env` 并调用 `auto_perf.sh`。下面各节是手写配置块的完整版，参数含义相同。

## 0. 前置条件（只需做一次）

```bash
# 把工程拷到两台机器的同一路径（在装有工程的机器上运行；<target> 换成 target 节点地址）
scp -r urma_batch_read_perf root@<target>:~/

# 两端安装 umdk（提供 liburma.so 和 /usr/include/ub/umdk/urma/urma_api.h），确认驱动已加载
urma_admin show

# target 节点：约 210 GiB 可用内存、尽量关闭 swap、放开 memlock
swapoff -a
ulimit -l unlimited
```

---

## 1. 两节点执行（推荐）

### 1.1 target 节点：整段粘贴

```bash
cd ~/urma_batch_read_perf
cat > perf.server.env <<'EOF'
# ---- 传输：DEV_NAME 必改，以 urma_admin show 的输出为准 ----
DEV_NAME=udma2
EID_INDEX=-1
TRANS_MODE=rc
TP_TYPE=rtp
PRIORITY=-1
PORT=18515

# ---- 200 GiB value 池：200 段 x 1 GiB，每段一个 register_seg ----
SEGS=200
SEG_SIZE=1G
VALUE_SIZE=2048
HUGEPAGE=thp                  # none | thp | 2m | 1g
NUMA_POLICY=interleave        # default | interleave | node:N | local（按节点绑核并本地填充）
FILL_THREADS=32
FILL_CPUS=                    # 例如 "0-15,32-47"；显式绑核，等价于开启 NUMA-aware 填充
TARGET_SEED=0                 # 0 = 随机（日志会打印）；固定值可复现
TARGET_JETTYS=16              # >= client 的 THREADS x JETTYS_PER_THREAD
TARGET_JETTYS_PER_JFC=0       # 0 = 所有 jetty 共享一个 JFC；1 = 每个 jetty 独立；N = 每 N 个一组
TARGET_JFS_DEPTH=264
LOCK_MEM=1
NON_PIN=0
FORCE=0
LOG_DIR=./logs
EOF
chmod +x auto_perf.sh run_target.sh run_client.sh
./auto_perf.sh --mode target --action serve
```

`serve` 会一直服务，日志出现 `TARGET_READY` 后即可在 client 节点执行下面任一段。
停止服务：`./auto_perf.sh --mode target --action stop`。

### 1.2 client 节点：整段粘贴

```bash
cd ~/urma_batch_read_perf
cat > perf.server.env <<'EOF'
# ---- 传输：DEV_NAME、TARGET_IP 必改 ----
DEV_NAME=udma2
EID_INDEX=-1
TRANS_MODE=rc
TP_TYPE=rtp
PRIORITY=-1
PORT=18515
TARGET_IP=192.168.1.10        # target 节点的带外 IPv4
TARGET_JETTYS=16              # 与实际 target 保持一致

# ---- 负载 ----
THREADS=8                     # poll worker 数
JETTYS_PER_THREAD=1           # 每线程 jetty 数；总 jetty = THREADS x JETTYS_PER_THREAD
SHARE_JFC=1                   # 1 = 同线程 jetty 共享 JFC；0 = 每 jetty 独立 JFC
POLLER_THREADS=1              # 共享 JFC + 专职 poller 线程（brpc 模式，默认 1）：所有 jetty 分摊到 N 个
                              # 进程级共享 JFC，每个由一条 poller 线程收割，worker 只 post
                              # 0 = 回退到 worker 自己轮询；SHARE_JFC=0 时自动关闭 poller
POLLER_CPUS=""                # poller 线程绑核，如 "8-15"；空 = 不绑核
CLIENT_NUMA=off               # off | interleave | auto；auto 需同时设置 CPUS
QP_DEPTH=8                    # 每线程且每 jetty 在途批数；JFS depth = QP_DEPTH x 33
CQ_MOD=33                     # 33 | 11 | 3 | 1，必须整除 33
WARMUP=10
DURATION=60
TARGET_QPS=0                  # 0 = 闭环；>0 = 开环定速（batches/s）
HOT_SEGS=200                  # 工作集 = HOT_SEGS x SEG_SIZE
CPUS=                         # 例如 "0-7" 或 "0-3,32-35"；配合 CLIENT_NUMA=auto 实现绑核+绑内存
VERIFY=64
MAX_SAMPLES=20000000
SWEEP_JETTYS_PER_THREAD="1"
SWEEP_THREADS="1 2 4 8 16"
SWEEP_QP_DEPTH="1 2 4 8"
SWEEP_DURATION=30
SWEEP_WARMUP=5
RESULT_DIR=./results
LOG_DIR=./logs
EOF
chmod +x auto_perf.sh run_target.sh run_client.sh

# 一次完整测试：检查 → 冒烟 → 单点压测 → 打印报表
./auto_perf.sh --mode client --action full

# 或者跑线程数 x 深度矩阵（每点一行 CSV，最后自动打印报表）
# ./auto_perf.sh --mode client --action sweep

# 或者只做 5 秒功能性冒烟
# ./auto_perf.sh --mode client --action smoke

# 或者只跑 10 秒短测
# ./auto_perf.sh --mode client --action quick
```

---

## 2. 只在一台机器操作：通过 SSH 自动拉起 target

从 client 节点运行；脚本会 SSH 到 target 执行 check/build/start，本地跑 client，退出时自动停 target。
需要预先配好 SSH 免密（或用 `--ssh-opts` 指定私钥）。

```bash
cd ~/urma_batch_read_perf
cat > perf.server.env <<'EOF'
# ---- SSH 与路径 ----
TARGET_HOST=192.168.1.10      # 必改：SSH 可达的 target 地址
TARGET_IP=192.168.1.10        # 必改：URMA 带外地址，未填时自动等于 TARGET_HOST
TARGET_USER=root
REMOTE_DIR=/root/urma_batch_read_perf

# ---- 两端共用 ----
DEV_NAME=udma2
TRANS_MODE=rc
TP_TYPE=rtp
PORT=18515
SEGS=200
SEG_SIZE=1G
TARGET_JETTYS=16
TARGET_JETTYS_PER_JFC=0
FILL_THREADS=32
NUMA_POLICY=interleave

# ---- client ----
THREADS=8
JETTYS_PER_THREAD=1
SHARE_JFC=1
CLIENT_NUMA=off
QP_DEPTH=8
CQ_MOD=33
WARMUP=10
DURATION=60
HOT_SEGS=200
VERIFY=64
EOF
chmod +x auto_perf.sh run_target.sh run_client.sh

# 一键：远程起服务 → 本地冒烟+压测+报表 → 自动停服务
./auto_perf.sh --mode all --action full --ssh-opts "-i /root/.ssh/id_rsa"
```

如果远程机器还没有工程目录，可加 `--sync` 用 `rsync` 自动同步（会排除 `build/ results/ logs/`）。

---

## 3. 单机验收（无 URMA 硬件，用 liburma 替身）

只用于验证流程与统计口径，**产生的 QPS / 时延没有性能含义**。

```bash
cd ~/urma_batch_read_perf
make mock
cp build/mock/urma_br_target build/mock/urma_br_client build/
cat > perf.server.env <<'EOF'
TARGET_IP=127.0.0.1
DEV_NAME=
EID_INDEX=-1
TRANS_MODE=rc
TP_TYPE=rtp
PORT=18515
SEGS=4
SEG_SIZE=2M
TARGET_JETTYS=4
TARGET_JETTYS_PER_JFC=0
FILL_THREADS=4
HUGEPAGE=none
THREADS=2
JETTYS_PER_THREAD=2
SHARE_JFC=1
CLIENT_NUMA=off
QP_DEPTH=4
CQ_MOD=33
WARMUP=1
DURATION=3
HOT_SEGS=4
VERIFY=64
EOF
export BR_MOCK_MODE=synthetic BR_MOCK_LATENCY_US=2
chmod +x auto_perf.sh run_target.sh run_client.sh
./auto_perf.sh --mode local --action quick --skip-check
```

---

## 3.5 快速启动：指定池长度 + 跳过随机填充（可选）

完整的 200 GiB 随机数据初始化很慢，有两项**相互独立**的加速手段：

1. **`POOL_SIZE`**：直接指定池的总长度，按 `SEGS` 均分到各段（仍保持 200 段）。
   例如 `POOL_SIZE=16G` + `SEGS=200` → 每段约 80 MiB。也可以直接把 `SEG_SIZE` 改小，效果相同。
2. **`FILL_MODE`**：
   - `full`（默认）：逐 value 用 xoshiro 生成随机内容，client 做内容校验；
   - `touch`：只在每页写一个字节让物理页落地，**内容不再是随机数据**，client 会自动跳过测前/测后校验；
   - `none`：完全不触碰内存，启动最快，但页可能仍是共享零页，缓存行为不够真实。

> `LOCK_MEM=1`（默认）时 `mlock` 会遍历并锁定全部页，会抵消 `touch`/`none` 的加速。
> 快速模式务必同时设 `LOCK_MEM=0`。快速模式只适合纯吞吐/时延压测；
> 需要验证数据正确性时切回 `FILL_MODE=full`。

```bash
cd ~/urma_batch_read_perf
cat > perf.server.env <<'EOF'
DEV_NAME=udma2
POOL_SIZE=16G                # 总池 16 GiB，仍分 200 段（每段约 80 MiB）
SEGS=200
FILL_MODE=touch              # full | touch | none
LOCK_MEM=0                   # 关键：否则 mlock 会重新触碰全部页
HUGEPAGE=thp
NUMA_POLICY=interleave
TARGET_JETTYS=16
TARGET_JETTYS_PER_JFC=0
THREADS=8
JETTYS_PER_THREAD=1
SHARE_JFC=1
CLIENT_NUMA=off
QP_DEPTH=8
HOT_SEGS=200
WARMUP=5
DURATION=30
EOF
chmod +x auto_perf.sh run_target.sh run_client.sh
./auto_perf.sh --mode all --action full
```

日志里出现 `fast init: touching one byte per ...` 即表示走了快速路径；client 会打印
`target fast-init mode 1: ... skipping precheck/verification`。

---

## 4. 参数速查表

### 4.1 自动脚本选项（`auto_perf.sh`）

| 选项 / 变量 | 默认 | 说明 |
|---|---|---|
| `--mode` / `MODE` | client | `target`（只起服务）、`client`（只压测）、`local`（本机两端）、`all`（SSH 拉起 target） |
| `--action` / `ACTION` | full | `serve`、`smoke`、`quick`(10 s)、`full`、`sweep`、`stop`；`--mode target` 时默认 `serve` |
| `--host` / `TARGET_HOST` | `TARGET_IP` | `all` 模式下 SSH 目标地址 |
| `--user` / `TARGET_USER` | root | SSH 用户名 |
| `--remote-dir` / `REMOTE_DIR` | 本目录 | target 上工程目录 |
| `--ssh-opts` / `SSH_OPTS` | 空 | 附加 ssh 参数，如 `"-i /path/key -p 2222"` |
| `--skip-check` / `SKIP_CHECK` | 0 | 跳过 check（mock 验收或 `urma_admin` 不可用时使用） |
| `--no-stop` / `NO_STOP` | 0 | 脚本退出时不停 target；`--mode target` 自动为 1 |
| `--sync` / `SYNC` | 0 | `all` 模式下先 rsync 工程到 target |
| `--dry-run` / `DRY_RUN` | 0 | 只打印每一步将执行的命令，不执行 |
| `CONFIG_FILE` | `./perf.server.env` | 指定另一份配置文件（环境变量形式） |

### 4.2 两端共用

| 参数 | 默认 | 说明 |
|---|---|---|
| `DEV_NAME` | udma2 | `urma_admin show` 中的设备名；bonding 设备如 `bonding_dev_0` |
| `EID_INDEX` | -1 | -1 = 设备第一个 EID |
| `TRANS_MODE` | rc | rc \| rm |
| `TP_TYPE` | rtp | rtp \| ctp \| utp |
| `PRIORITY` | -1 | JFS 优先级 0..15，-1 = 自动选支持 `TP_TYPE` 的优先级 |
| `PORT` | 18515 | 带外 TCP 交换端口 |
| `LOG_DIR` / `RESULT_DIR` | ./logs / ./results | 日志与结果目录 |

### 4.3 target 节点（数据池）

| 参数 | 默认 | 说明 |
|---|---|---|
| `SEGS` / `SEG_SIZE` / `VALUE_SIZE` | 200 / 1G / 2048 | 池 = 200 段 × 1 GiB；每段注册一次；value 固定 2 KiB |
| `POOL_SIZE` | 空 | 池总长度 K/M/G，按 `SEGS` 均分每段；空 = `SEGS` × `SEG_SIZE`。设 `16G` 即 16 GiB 总池 |
| `FILL_MODE` | full | `full` 全量随机（可校验）/ `touch` 每页写一个字节（快，内容非随机）/ `none` 完全不触碰（最快） |
| `HUGEPAGE` | thp | `none`(4K) / `thp` / `2m` / `1g`；后两者需预留 hugetlb |
| `NUMA_POLICY` | default | `default` / `interleave` / `node:N` / `local`；`local` = 填充线程按节点绑核、各节点本地分配，并打印页分布 |
| `FILL_THREADS` | 32 | 并行填充线程数 |
| `FILL_CPUS` | 空 | 填充线程 CPU 列表，如 `"0-15,32-47"`；显式绑核，拓扑不可见时仍生效 |
| `TARGET_SEED` | 0 | 0 = 随机并在日志打印；固定值可复现数据集 |
| `TARGET_JETTYS` / `TARGET_JFS_DEPTH` | 16 / 264 | 预建 jetty 数量（≥ client `THREADS × JETTYS_PER_THREAD`）与响应侧深度 |
| `TARGET_JETTYS_PER_JFC` | 0 | 每 N 个 jetty 共享一组 JFC；0 = 全部共享一个，1 = 每 jetty 独立 |
| `LOCK_MEM` / `NON_PIN` / `FORCE` | 1 / 0 / 0 | 是否 mlock / 非 pin 注册 / 内存不足时仍启动 |

### 4.4 client 节点（负载）

| 参数 | 默认 | 说明 |
|---|---|---|
| `TARGET_IP` | 192.168.1.10 | target 带外 IPv4，必改 |
| `THREADS` | 8 | poll worker 数 |
| `JETTYS_PER_THREAD` | 1 | 每线程 jetty 数；总 jetty = `THREADS × JETTYS_PER_THREAD`，不能超过 `TARGET_JETTYS` |
| `SHARE_JFC` | 1 | 1 = 同线程 jetty 共享一个 JFC；0 = 每 jetty 独立 JFC |
| `POLLER_THREADS` | 1 | 共享 JFC + 专职 poller（brpc 模式）：所有 jetty 轮转分摊到 N 个进程级共享 JFC，各由一条专用线程收割 CR 并投递给 worker；worker 只 post。0 = worker 自己轮询；`SHARE_JFC=0` 时自动关闭 |
| `POLLER_CPUS` | 空 | poller 线程绑核，如 `"8-15"`；空 = 不绑核 |
| `CLIENT_NUMA` | off | `off` / `interleave` / `auto`；`auto` 按 `CPUS` 所属节点绑内存，并在 worker 线程内建 jetty/注册 buffer |
| `QP_DEPTH` | 8 | 每线程且每 jetty 在途批数；JFS depth = `QP_DEPTH` × 33 |
| `CQ_MOD` | 33 | 每 N 个 WR 一个完成记录，必须整除 33；33 = 每批 1 个 CR |
| `WARMUP` / `DURATION` | 10 / 60 | 预热与测量秒数 |
| `TARGET_QPS` | 0 | 0 = 闭环尽力；>0 = 开环定速 batches/s |
| `HOT_SEGS` | 200 | 只在前 N 段抽样，控制工作集为 N GiB |
| `CPUS` | 空 | 绑核，如 `"0-7"` / `"0-3,32-35"` |
| `VERIFY` | 64 | 测后回读比对 value 个数，0 = 跳过；测前每线程另比对 16 个 |
| `MAX_SAMPLES` | 20000000 | 分位数样本上限，超出自动抽样压缩 |
| `SWEEP_JETTYS_PER_THREAD` / `SWEEP_THREADS` / `SWEEP_QP_DEPTH` | 1 / 8 / 1 2 4 8 16 32 | `sweep` 的三维矩阵 |
| `SWEEP_WARMUP` / `SWEEP_DURATION` | 5 / 30 | 每个矩阵点的预热/测量秒数 |

---

## 5. 输出文件

| 文件 | 内容 |
|---|---|
| `logs/auto_<时间>.log` | 本次自动运行的完整步骤日志（含每条实际命令） |
| `logs/target.log` | target 初始化进度、seed、`TARGET_READY`、绑定与断链信息 |
| `results/summary.csv` | 每次运行一行：配置（含 jettys_per_thread/share_jfc/numa）+ QPS + 带宽 + avg/p50/p95/p99/p99.9/max 时延 + errors |
| `results/<时间>_<tag>.log` | 单次 client 运行的完整输出 |
| `results/<时间>_<tag>_ts.csv` | 逐秒 QPS / 平均时延 |

`QPS` 单位是**批/秒**；1 批 = 33 × 2048 B = 6912 B；时延是一批的完成时延。`errors` 非 0 则该点结果不可用。

## 6. 排错提示

- 先看 `logs/auto_<时间>.log` 找到失败步骤，再看对应 `logs/target.log` 或 `results/<时间>_*.log`。
- `urma_init failed` / 设备找不到：改 `DEV_NAME`，确认 `urma_admin show` 与驱动。
- `MemAvailable` 不足：释放内存或调小 `SEGS`；不建议 `FORCE=1`。
- `mlock() failed`：root 运行或放开 `/etc/security/limits.conf` 的 memlock。
- `cannot connect to target`：target 未到 `TARGET_READY`，或 `TARGET_IP/PORT` 错误、防火墙拦截。
- `DATA MISMATCH`：数据面/寻址错误，立即停止压测并核对 seed 与地址。
- RC 下 client 异常退出后 target 可能进入错误态：执行 `./auto_perf.sh --mode target --action stop` 再重新 `serve`。
- 打印命令而不执行以核对流程：`./auto_perf.sh --mode all --action full --dry-run`。
