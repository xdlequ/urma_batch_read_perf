#!/usr/bin/env bash
# run_target.sh - value pool initialisation + read service on the TARGET node.
#
#   ./run_target.sh check    environment pre-flight (liburma, limits, memory, THP, swap)
#   ./run_target.sh build    make (URMA_INC=... to point at the urma headers)
#   ./run_target.sh start    allocate + fill + register 200 x 1 GiB, then serve reads (background)
#   ./run_target.sh status   is the target alive, what did it log
#   ./run_target.sh log      tail -f the log
#   ./run_target.sh stop     SIGTERM the target
#
# All parameters come from perf.env and can be overridden: SEGS=4 SEG_SIZE=1G ./run_target.sh start
set -u
DIR=$(cd "$(dirname "$0")" && pwd)
cd "$DIR" || exit 1
# shellcheck source=perf.env
. ./perf.env
mkdir -p "$LOG_DIR"

common_args=()
add() { common_args+=("$1"); }
[ -n "$DEV_NAME" ] && add "-d" && add "$DEV_NAME"
[ -n "$EID_INDEX" ] && add "-i" && add "$EID_INDEX"
[ -n "$TRANS_MODE" ] && add "-m" && add "$TRANS_MODE"
[ -n "$TP_TYPE" ] && add "-t" && add "$TP_TYPE"
[ -n "$PRIORITY" ] && add "-O" && add "$PRIORITY"
[ -n "$PORT" ] && add "-p" && add "$PORT"

target_args=("${common_args[@]}" -n "$SEGS" -g "$SEG_SIZE" -s "$VALUE_SIZE" --seed "$TARGET_SEED" --hugepage "$HUGEPAGE"
    --numa "$NUMA_POLICY" --fill-mode "$FILL_MODE" --fill-threads "$FILL_THREADS"
    -j "$TARGET_JETTYS" --jettys-per-jfc "$TARGET_JETTYS_PER_JFC" -T "$TARGET_JFS_DEPTH")
[ -n "$POOL_SIZE" ] && target_args+=(--pool-size "$POOL_SIZE")
[ -n "$FILL_CPUS" ] && target_args+=(--fill-cpus "$FILL_CPUS")
[ "$LOCK_MEM" = "1" ] || target_args+=(--no-mlock)
[ "$NON_PIN" = "1" ] && target_args+=(--non-pin)
[ "$FORCE" = "1" ] && target_args+=(--force)

alive()
{
    [ -f "$PID_FILE" ] && kill -0 "$(cat "$PID_FILE")" 2>/dev/null
}

cmd_check()
{
    local rc=0
    echo "== binaries"
    for b in build/urma_br_target; do
        if [ -x "$b" ]; then echo "  ok   $b"; else echo "  MISSING $b (run: ./run_target.sh build)"; rc=1; fi
    done
    echo "== liburma"
    if ldconfig -p 2>/dev/null | grep -q 'liburma\.so'; then
        echo "  ok   $(ldconfig -p | grep -m1 'liburma\.so' | awk '{print $NF}')"
    else
        echo "  MISSING liburma.so (install the umdk rpm/deb or add its lib dir to LD_LIBRARY_PATH)"; rc=1
    fi
    echo "== urma device"
    if command -v urma_admin >/dev/null 2>&1; then
        urma_admin show 2>/dev/null | sed 's/^/  /' | head -n 20
        if urma_admin show 2>/dev/null | grep -qw -- "$DEV_NAME"; then
            echo "  ok   device $DEV_NAME present"
        else
            echo "  WARN device '$DEV_NAME' not listed by urma_admin show (check DEV_NAME in perf.env)"; rc=1
        fi
    else
        echo "  urma_admin not found in PATH, skip the device list"
    fi
    echo "== memory"
    local total_gb avail_gb need_gb
    total_gb=$(awk '/MemTotal/ {printf "%.0f", $2/1048576}' /proc/meminfo)
    avail_gb=$(awk '/MemAvailable/ {printf "%.0f", $2/1048576}' /proc/meminfo)
    need_gb=$(awk -v s="$SEGS" -v g="$SEG_SIZE" -v p="${POOL_SIZE:-}" 'BEGIN {
        function bytes(x,   m) { m = (x ~ /[Gg]/) ? 1073741824 : (x ~ /[Mm]/) ? 1048576 : (x ~ /[Kk]/) ? 1024 : 1; return (x+0) * m }
        printf "%.0f", ((p != "") ? bytes(p) : s * bytes(g)) / 1073741824 * 1.05 }')
    echo "  MemTotal ${total_gb} GiB, MemAvailable ${avail_gb} GiB, pool needs ~${need_gb} GiB (pool + 5%)"
    [ "$avail_gb" -ge "$need_gb" ] || { echo "  WARN not enough available memory (FORCE=1 overrides)"; rc=1; }
    if [ "$LOCK_MEM" = "1" ]; then
        local lim
        lim=$(ulimit -l)
        echo "  RLIMIT_MEMLOCK=$lim KiB (start raises it with 'ulimit -l unlimited', needs root or limits.conf)"
        [ "$lim" = "unlimited" ] || [ "$(id -u)" = "0" ] || echo "  WARN not root and memlock limited: mlock may fail -> pool not pinned"
    fi
    if awk '/SwapTotal/ {exit !($2 > 0)}' /proc/meminfo; then
        echo "  WARN swap is enabled: prefer 'swapoff -a' during the test"
    else
        echo "  ok   no swap"
    fi
    echo "== transparent huge pages (HUGEPAGE=$HUGEPAGE)"
    case "$HUGEPAGE" in
        thp)
            local thp
            thp=$(cat /sys/kernel/mm/transparent_hugepage/enabled 2>/dev/null | grep -o '\[.*\]' | tr -d '[]')
            echo "  /sys/kernel/mm/transparent_hugepage/enabled = $thp (want always or madvise)"
            [ "$thp" = "never" ] && { echo "  WARN THP is 'never': 200 GiB of 4K pages -> TLB misses on the target"; rc=1; }
            ;;
        2m | 1g)
            echo "  reserved huge pages: $(cat /proc/sys/vm/nr_hugepages 2>/dev/null) x 2M, $(cat /proc/sys/vm/nr_overcommit_hugepages 2>/dev/null) overcommit, 1G: $(grep HugePages_Total /proc/meminfo 2>/dev/null | awk '{print $2}')"
            echo "  make sure the pool size is reserved before 'start' (kernel cmdline default_hugepagesz=1G hugepagesz=1G hugepages=<N>)"
            ;;
        *) echo "  4K pages (none)" ;;
    esac
    echo "== cpus: $(nproc), numa nodes: $(ls -d /sys/devices/system/node/node* 2>/dev/null | wc -l) (NUMA_POLICY=$NUMA_POLICY)"
    return $rc
}

cmd_build()
{
    local inc=()
    [ -n "${URMA_INC:-}" ] && inc=("URMA_INC=$URMA_INC")
    make "${inc[@]}" build/urma_br_target build/urma_br_client
}

cmd_start()
{
    if alive; then
        echo "target already running (pid $(cat "$PID_FILE")), stop it first: ./run_target.sh stop"; exit 1
    fi
    if [ ! -x build/urma_br_target ]; then
        cmd_build || exit 1
    fi
    # the pool is mlocked: needs a large RLIMIT_MEMLOCK (root, or /etc/security/limits.conf)
    ulimit -l unlimited 2>/dev/null || echo "WARN: cannot raise RLIMIT_MEMLOCK (mlock may fail; run as root)"
    : > "$TARGET_LOG"
    echo "starting target: ${target_args[*]}"
    # nohup: survives the logout; $! is the target pid (no extra setsid, it would fork under job control)
    nohup ./build/urma_br_target "${target_args[@]}" >>"$TARGET_LOG" 2>&1 &
    echo $! >"$PID_FILE"
    echo "pid $(cat "$PID_FILE"), log $TARGET_LOG"
    echo "waiting for TARGET_READY (allocating + filling $SEGS x $SEG_SIZE can take minutes) ..."
    local i
    for i in $(seq 1 3600); do
        if grep -q "TARGET_READY" "$TARGET_LOG"; then
            grep -E "value pool|fill done|AnonHugePages|segments registered|cap:|TARGET_READY" "$TARGET_LOG" | tail -n 8
            echo "target ready: $(grep TARGET_READY "$TARGET_LOG")"
            exit 0
        fi
        if ! alive; then
            echo "target exited during start-up:"; tail -n 20 "$TARGET_LOG"; rm -f "$PID_FILE"; exit 1
        fi
        sleep 1
    done
    echo "timeout waiting for TARGET_READY"; exit 1
}

cmd_status()
{
    if alive; then
        echo "target running, pid $(cat "$PID_FILE")"
        grep -E "TARGET_READY|seed" "$TARGET_LOG" | head -n 3
        tail -n 5 "$TARGET_LOG"
    else
        echo "target not running"
    fi
}

case "${1:-}" in
    check) cmd_check; exit $? ;;
    build) cmd_build ;;
    start) cmd_start ;;
    status) cmd_status ;;
    log) tail -f "$TARGET_LOG" ;;
    stop)
        if alive; then
            kill -TERM "$(cat "$PID_FILE")"
            for i in $(seq 1 60); do alive || break; sleep 0.5; done
            alive && { echo "still alive, sending SIGKILL"; kill -KILL "$(cat "$PID_FILE")"; }
            rm -f "$PID_FILE"
            tail -n 3 "$TARGET_LOG"
            echo "target stopped"
        else
            rm -f "$PID_FILE"; echo "target not running"
        fi
        ;;
    *)
        sed -n '2,12p' "$0"
        exit 1
        ;;
esac
