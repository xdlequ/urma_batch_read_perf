#!/usr/bin/env bash
# auto_perf.sh - one-command orchestration of the URMA 33x2KiB batch-read test.
#
# Usage: ./auto_perf.sh [options]
#   --mode target|client|local|all  target: only start the read service on this node
#                                   client: only drive the load on this node
#                                   local:  target + client on one node (validation)
#                                   all:    start target over SSH, run client here,
#                                           stop target on exit (default: client)
#   --action serve|smoke|quick|full|sweep|stop
#                                   serve: check + build + start, keep serving
#                                   smoke: build + check + 5 s functional check
#                                   quick: smoke + short 10 s run
#                                   full:  smoke + run(DURATION/WARMUP) + report (default)
#                                   sweep: smoke + THREADS x QP_DEPTH matrix + report
#                                   stop:  stop the target only
#   --host IP        SSH host of the target (default: TARGET_HOST, else TARGET_IP)
#   --user USER      SSH user of the target (default: root)
#   --remote-dir DIR project directory on the target (default: this directory)
#   --ssh-opts OPTS  extra ssh options, e.g. "-i /path/key -p 2222"
#   --skip-check     skip run_target.sh check / run_client.sh check
#   --no-stop        do not stop the target when this script exits
#   --dry-run        print every step instead of executing it
#   --sync           rsync this directory to the target before starting (mode all)
#   -h, --help       show this help
#
# Configuration precedence: perf.server.env (plain assignments) < perf.env
# (defaults only) < CLI options. Example: CONFIG_FILE=./my.env ./auto_perf.sh ...
set -u
set -o pipefail

DIR=$(cd "$(dirname "$0")" && pwd)
cd "$DIR" || exit 1

# ---------------------------------------------------------------- defaults
MODE=${MODE:-client}
ACTION=${ACTION:-full}
ACTION_CLI=0
TARGET_HOST=${TARGET_HOST:-}
TARGET_USER=${TARGET_USER:-root}
REMOTE_DIR=${REMOTE_DIR:-$DIR}
SSH_OPTS=${SSH_OPTS:-}
SKIP_CHECK=${SKIP_CHECK:-0}
NO_STOP=${NO_STOP:-0}
DRY_RUN=${DRY_RUN:-0}
SYNC=${SYNC:-0}
CONFIG_FILE=${CONFIG_FILE:-$DIR/perf.server.env}
STAMP=$(date +%Y%m%d-%H%M%S)

if [ -f "$CONFIG_FILE" ]; then
    echo "config: $CONFIG_FILE"
    # shellcheck disable=SC1090
    . "$CONFIG_FILE"
else
    echo "config: $CONFIG_FILE not found, using perf.env defaults"
fi
# shellcheck source=perf.env
. ./perf.env
# run_target.sh / run_client.sh source perf.env again: export the resolved values
# so their ": ${VAR=default}" lines keep our configuration instead of resetting it.
export DEV_NAME EID_INDEX TRANS_MODE TP_TYPE PRIORITY PORT TARGET_IP
export SEGS SEG_SIZE POOL_SIZE FILL_MODE VALUE_SIZE HUGEPAGE NUMA_POLICY FILL_THREADS FILL_CPUS TARGET_SEED
export TARGET_JETTYS TARGET_JETTYS_PER_JFC TARGET_JFS_DEPTH LOCK_MEM NON_PIN FORCE
export THREADS JETTYS_PER_THREAD SHARE_JFC POLLER_THREADS POLLER_CPUS CLIENT_NUMA QP_DEPTH CQ_MOD WARMUP DURATION TARGET_QPS HOT_SEGS CPUS VERIFY MAX_SAMPLES EXTRA_ARGS
export SWEEP_JETTYS_PER_THREAD SWEEP_THREADS SWEEP_QP_DEPTH SWEEP_DURATION SWEEP_WARMUP
export RESULT_DIR LOG_DIR TARGET_LOG PID_FILE
mkdir -p "$LOG_DIR" "$RESULT_DIR"
AUTO_LOG="$LOG_DIR/auto_${STAMP}.log"

die() { echo "ERROR: $*" >&2; exit 1; }

usage() { sed -n '2,27p' "$0"; }

run_step()
{
    local title=$1 rc
    shift
    echo
    echo "================ $title ================"
    echo "+ $*"
    if [ "$DRY_RUN" = "1" ]; then
        # wrappers expand to the real ssh / run_target.sh command in dry-run mode
        case "$1" in
            remote_target|target_cmd) "$@" ;;
        esac
        return 0
    fi
    "$@"
    rc=$?
    [ "$rc" -eq 0 ] || die "$title failed (rc=$rc)"
}

need_cmd()
{
    command -v "$1" >/dev/null 2>&1 || die "command not found: $1"
}

# ---------------------------------------------------------------- CLI parse
while [ $# -gt 0 ]; do
    case "$1" in
        -m|--mode)
            [ $# -ge 2 ] || die "--mode needs a value"; MODE=$2; shift 2 ;;
        -a|--action)
            [ $# -ge 2 ] || die "--action needs a value"; ACTION=$2; ACTION_CLI=1; shift 2 ;;
        --host)
            [ $# -ge 2 ] || die "--host needs a value"; TARGET_HOST=$2; shift 2 ;;
        --user)
            [ $# -ge 2 ] || die "--user needs a value"; TARGET_USER=$2; shift 2 ;;
        --remote-dir)
            [ $# -ge 2 ] || die "--remote-dir needs a value"; REMOTE_DIR=$2; shift 2 ;;
        --ssh-opts)
            [ $# -ge 2 ] || die "--ssh-opts needs a value"; SSH_OPTS=$2; shift 2 ;;
        --skip-check) SKIP_CHECK=1; shift ;;
        --no-stop) NO_STOP=1; shift ;;
        --dry-run) DRY_RUN=1; shift ;;
        --sync) SYNC=1; shift ;;
        -h|--help) usage; exit 0 ;;
        *) die "unknown option '$1' (try --help)" ;;
    esac
done

case "$MODE" in
    target|client|local|all) ;;
    *) die "invalid --mode '$MODE'" ;;
esac
case "$ACTION" in
    serve|smoke|quick|full|sweep|stop) ;;
    *) die "invalid --action '$ACTION'" ;;
esac
if [ "$MODE" = "target" ] && [ "$ACTION" = "full" ] && [ "$ACTION_CLI" -eq 0 ]; then
    ACTION=serve
fi

if [ "$MODE" = "local" ]; then
    export TARGET_IP=127.0.0.1
elif [ "$MODE" = "all" ]; then
    [ -n "$TARGET_HOST" ] || TARGET_HOST=$TARGET_IP
    [ -n "$TARGET_HOST" ] || die "set TARGET_HOST / TARGET_IP (or --host)"
    # the shipped default is a placeholder; the SSH host is the real target
    if [ "$TARGET_IP" = "192.168.1.10" ]; then
        TARGET_IP=$TARGET_HOST
    fi
fi

REMOTE_VARS=(DEV_NAME EID_INDEX TRANS_MODE TP_TYPE PRIORITY PORT SEGS SEG_SIZE POOL_SIZE FILL_MODE VALUE_SIZE
             HUGEPAGE NUMA_POLICY FILL_THREADS FILL_CPUS TARGET_SEED TARGET_JETTYS TARGET_JETTYS_PER_JFC TARGET_JFS_DEPTH
             LOCK_MEM NON_PIN FORCE TARGET_IP RESULT_DIR LOG_DIR TARGET_LOG PID_FILE
             URMA_INC LD_LIBRARY_PATH)
REMOTE_ENV=()
TARGET_STARTED=0

# ---------------------------------------------------------------- helpers
remote_target()
{
    local sub=$1 v
    local -a opts=()
    REMOTE_ENV=()
    for v in "${REMOTE_VARS[@]}"; do
        [ -n "${!v+x}" ] && REMOTE_ENV+=("$v=${!v}")
    done
    if [ -n "$SSH_OPTS" ]; then
        # intentional word splitting: SSH_OPTS is a string of ssh flags
        # shellcheck disable=SC2206
        opts=($SSH_OPTS)
    fi
    local cmd="cd $(printf %q "$REMOTE_DIR") && ./run_target.sh $(printf %q "$sub")"
    local -a argv=(ssh "${opts[@]}" "${TARGET_USER}@${TARGET_HOST}" "${REMOTE_ENV[@]}" bash -lc "$cmd")
    if [ "$DRY_RUN" = "1" ]; then
        printf '+ '
        printf '%q ' "${argv[@]}"
        printf '\n'
        return 0
    fi
    "${argv[@]}"
}

target_cmd()
{
    if [ "$MODE" = "all" ]; then
        remote_target "$@"
    elif [ "$DRY_RUN" = "1" ]; then
        printf '+ ./run_target.sh'; printf ' %q' "$@"; printf '\n'
    else
        ./run_target.sh "$@"
    fi
}

maybe_check()
{
    local which=$1
    if [ "$SKIP_CHECK" = "1" ]; then
        echo "skip $which environment check (SKIP_CHECK=1)"
        return 0
    fi
    if [ "$which" = "target" ]; then
        run_step "target check" target_cmd check
    else
        run_step "client check" ./run_client.sh check
    fi
}

start_target()
{
    if [ "$MODE" = "all" ]; then
        run_step "target SSH reachability" remote_target status
    fi
    maybe_check target
    run_step "target build" target_cmd build
    run_step "target start (allocating + filling the pool)" target_cmd start
    TARGET_STARTED=1
}

cleanup()
{
    local rc=$?
    if [ "$TARGET_STARTED" = "1" ] && [ "$NO_STOP" != "1" ]; then
        echo
        echo "================ cleanup: stop target ================"
        echo "+ target_cmd stop"
        target_cmd stop || echo "WARN: target stop failed, check it manually"
    fi
    return "$rc"
}

client_full()
{
    maybe_check client
    run_step "client build" ./run_client.sh build
    run_step "client smoke (5 s)" ./run_client.sh smoke
    case "$ACTION" in
        smoke) ;;
        quick)
            run_step "client short run (10 s)" env DURATION=10 WARMUP=3 ./run_client.sh run ;;
        full)
            run_step "client run (DURATION=$DURATION s)" ./run_client.sh run ;;
        sweep)
            run_step "client sweep (${SWEEP_THREADS} x ${SWEEP_QP_DEPTH})" ./run_client.sh sweep ;;
    esac
    if [ "$ACTION" != "smoke" ]; then
        run_step "report" ./run_client.sh report
    fi
}

# ---------------------------------------------------------------- main
main()
{
    trap cleanup EXIT
    # a target started by --mode target is meant to keep serving other clients
    [ "$MODE" = "target" ] && NO_STOP=1

    echo "auto_perf: mode=$MODE action=$ACTION target_ip=$TARGET_IP"
    echo "project: $DIR    log: $AUTO_LOG"

    case "$ACTION" in
        stop)
            run_step "stop target" target_cmd stop
            return 0
            ;;
        serve)
            [ "$MODE" = "target" ] || die "--action serve requires --mode target"
            NO_STOP=1
            start_target
            echo
            echo "target is serving; clients can now run ./auto_perf.sh --mode client --action full"
            echo "stop it later with: ./auto_perf.sh --mode target --action stop"
            return 0
            ;;
    esac

    if [ "$MODE" = "all" ] || [ "$MODE" = "local" ]; then
        if [ "$SYNC" = "1" ] && [ "$MODE" = "all" ]; then
            need_cmd rsync
            run_step "rsync project to $TARGET_USER@$TARGET_HOST:$REMOTE_DIR" \
                rsync -az --exclude=build --exclude=results --exclude=logs ./ \
                "${TARGET_USER}@${TARGET_HOST}:${REMOTE_DIR}/"
        fi
        start_target
    fi

    case "$MODE" in
        target)
            start_target
            echo
            echo "target is serving; stop it with: ./auto_perf.sh --mode target --action stop"
            ;;
        client|local|all)
            client_full
            ;;
    esac

    echo
    echo "================ DONE ================"
    echo "mode=$MODE action=$ACTION target=$TARGET_HOST target_ip=$TARGET_IP"
    echo "results: $RESULT_DIR/summary.csv"
    echo "per-second series and full logs: $RESULT_DIR/"
    echo "automation log: $AUTO_LOG"
}

main "$@" 2>&1 | tee -a "$AUTO_LOG"
exit "${PIPESTATUS[0]}"
