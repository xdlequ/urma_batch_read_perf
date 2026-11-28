#!/usr/bin/env bash
# run_client.sh - drive the batch-read workload from the CLIENT node.
#
#   ./run_client.sh check    environment pre-flight + reachability of the target
#   ./run_client.sh build    make (URMA_INC=... to point at the urma headers)
#   ./run_client.sh run      one run with the parameters of perf.env (or overrides)
#   ./run_client.sh sweep    JETTYS_PER_THREAD x THREADS x QP_DEPTH matrix (SWEEP_* in perf.env), one CSV row per point
#   ./run_client.sh report   pretty-print results/summary.csv
#   ./run_client.sh smoke    5-second functional check (1 thread, 1 in-flight batch) before real runs
#
# Examples:
#   THREADS=16 QP_DEPTH=16 DURATION=120 ./run_client.sh run
#   TARGET_QPS=500000 ./run_client.sh run                 # open loop
#   HOT_SEGS=4 ./run_client.sh run                        # 4 GiB working set
set -u
DIR=$(cd "$(dirname "$0")" && pwd)
cd "$DIR" || exit 1
# shellcheck source=perf.env
. ./perf.env
mkdir -p "$RESULT_DIR"
CSV=$RESULT_DIR/summary.csv

client_args=()

# compose the urma_br_client command line from the current THREADS/QP_DEPTH/... variables
make_args()
{
    client_args=(-S "$TARGET_IP" -p "$PORT" -T "$THREADS" --jettys-per-thread "$JETTYS_PER_THREAD"
        -q "$QP_DEPTH" -Q "$CQ_MOD" -H "$HOT_SEGS" -w "$WARMUP"
        -D "$DURATION" --verify "$VERIFY" --max-samples "$MAX_SAMPLES" --numa "$CLIENT_NUMA")
    [ -n "$DEV_NAME" ] && client_args+=(-d "$DEV_NAME")
    [ -n "$EID_INDEX" ] && client_args+=(-i "$EID_INDEX")
    [ -n "$TRANS_MODE" ] && client_args+=(-m "$TRANS_MODE")
    [ -n "$TP_TYPE" ] && client_args+=(-t "$TP_TYPE")
    [ -n "$PRIORITY" ] && client_args+=(-O "$PRIORITY")
    [ "$TARGET_QPS" != "0" ] && client_args+=(-R "$TARGET_QPS")
    [ -n "$CPUS" ] && client_args+=(--cpus "$CPUS")
    [ "$SHARE_JFC" = "0" ] && client_args+=(--no-share-jfc)
    [ "${POLLER_THREADS:-0}" -gt 0 ] && client_args+=(--poller-threads "$POLLER_THREADS")
    [ -n "${POLLER_CPUS:-}" ] && client_args+=(--poller-cpus "$POLLER_CPUS")
    # shellcheck disable=SC2206
    [ -n "$EXTRA_ARGS" ] && client_args+=($EXTRA_ARGS)
}

cmd_check()
{
    local rc=0
    if [ -x build/urma_br_client ]; then echo "ok   build/urma_br_client"; else echo "MISSING build/urma_br_client (run: ./run_client.sh build)"; rc=1; fi
    if ldconfig -p 2>/dev/null | grep -q 'liburma\.so'; then
        echo "ok   liburma.so"
    else
        echo "MISSING liburma.so"; rc=1
    fi
    if command -v urma_admin >/dev/null 2>&1; then
        if urma_admin show 2>/dev/null | grep -qw -- "$DEV_NAME"; then echo "ok   device $DEV_NAME"; else echo "WARN device $DEV_NAME not listed by urma_admin show"; rc=1; fi
    fi
    echo "cpus on the client: $(nproc)"
    local need_jettys=$((THREADS * JETTYS_PER_THREAD))
    if [ "$need_jettys" -gt "$TARGET_JETTYS" ]; then
        echo "FAIL THREADS x JETTYS_PER_THREAD=$need_jettys > TARGET_JETTYS=$TARGET_JETTYS: restart the target with more jettys"; rc=1
    fi
    if (exec 3<>"/dev/tcp/$TARGET_IP/$PORT") 2>/dev/null; then
        exec 3>&- 3<&-
        echo "ok   target $TARGET_IP:$PORT reachable (the empty probe is logged there as 'client went away')"
    else
        echo "FAIL cannot connect to $TARGET_IP:$PORT - is the target running? (./run_target.sh status on the target)"; rc=1
    fi
    return $rc
}

cmd_build()
{
    local inc=()
    [ -n "${URMA_INC:-}" ] && inc=("URMA_INC=$URMA_INC")
    make "${inc[@]}" build/urma_br_target build/urma_br_client
}

# one run of build/urma_br_client with $client_args; $1 = tag for the output files
one_run()
{
    local tag=$1 stamp log ts rc
    stamp=$(date +%Y%m%d-%H%M%S)
    log="$RESULT_DIR/${stamp}_${tag}.log"
    ts="$RESULT_DIR/${stamp}_${tag}_ts.csv"
    echo "---- $tag  $(date '+%F %T')"
    echo "args: ${client_args[*]}"
    ./build/urma_br_client "${client_args[@]}" --csv "$CSV" --ts-file "$ts" 2>&1 | tee "$log"
    rc=${PIPESTATUS[0]}
    if [ "$rc" -eq 0 ]; then
        echo "---- done: row appended to $CSV, per-second series in $ts, full log $log"
    else
        echo "---- FAILED (rc=$rc), see $log"
    fi
    return $rc
}

cmd_sweep()
{
    local fails=0 j t q
    for j in $SWEEP_JETTYS_PER_THREAD; do
        for t in $SWEEP_THREADS; do
            for q in $SWEEP_QP_DEPTH; do
                JETTYS_PER_THREAD=$j THREADS=$t QP_DEPTH=$q WARMUP=$SWEEP_WARMUP DURATION=$SWEEP_DURATION
                make_args
                one_run "sweep_j${j}_T${t}_q${q}_Q${CQ_MOD}" || fails=$((fails + 1))
            done
        done
    done
    echo "sweep finished, $fails failed point(s); report: ./run_client.sh report"
    [ "$fails" -eq 0 ]
}

cmd_report()
{
    [ -f "$CSV" ] || { echo "no $CSV yet"; exit 1; }
    echo "QPS = batches/s, 1 batch = 33 values x $VALUE_SIZE B = $((33 * VALUE_SIZE)) B; latency per batch"
    awk -F, 'NR == 1 { for (i = 1; i <= NF; i++) col[$i] = i; next }
    {
        printf "%3s thr x %2s jet, %3s qd  share_jfc %-3s pollers %-2s numa %-10s cq%-2s hot%-3s %4ss  QPS %10.0f  %7.2f Gbit/s  avg %8.2f us  p50 %8.2f  p95 %8.2f  p99 %8.2f  p99.9 %8.2f  max %9.2f us  err %s\n", \
            $col["threads"], $col["jettys_per_thread"], $col["qp_depth"], $col["share_jfc"], $col["pollers"], $col["numa"], $col["cq_mod"], $col["hot_segs"], $col["duration_s"], $col["qps"], $col["gbps"], \
            $col["avg_us"], $col["p50_us"], $col["p95_us"], $col["p99_us"], $col["p999_us"], $col["max_us"], $col["errors"]
    }' "$CSV"
}

case "${1:-}" in
    check) cmd_check ;;
    build) cmd_build ;;
    run) make_args; one_run "T${THREADS}_j${JETTYS_PER_THREAD}_q${QP_DEPTH}_Q${CQ_MOD}_H${HOT_SEGS}" ;;
    smoke)
        THREADS=1 JETTYS_PER_THREAD=1 SHARE_JFC=1 CLIENT_NUMA=off QP_DEPTH=1 CQ_MOD=33 WARMUP=0 DURATION=5 VERIFY=16
        make_args
        one_run smoke
        ;;
    sweep) cmd_sweep ;;
    report) cmd_report ;;
    *)
        sed -n '2,15p' "$0"
        exit 1
        ;;
esac
