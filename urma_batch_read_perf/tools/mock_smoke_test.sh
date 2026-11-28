#!/usr/bin/env bash
# mock_smoke_test.sh - end-to-end functional test of urma_br_target / urma_br_client
# WITHOUT urma hardware: both are linked against tools/mock_urma.c.
#
#   BR_MOCK_MODE=vm|synthetic   vm (default): READs are served from the target process memory
#                               through process_vm_readv(); synthetic: data regenerated from (seed, index)
#   BR_MOCK_LATENCY_US=2.0      artificial RDMA latency per completion record
#   PORT=28515                  out-of-band port used by the pair
#
# The numbers produced here have NO performance meaning.
set -u

DIR=$(cd "$(dirname "$0")/.." && pwd)
PORT=${PORT:-28515}
export BR_MOCK_SHM=${BR_MOCK_SHM:-/dev/shm/urma_br_mock_smoke.shm}
export BR_MOCK_MODE=${BR_MOCK_MODE:-vm}
export BR_MOCK_LATENCY_US=${BR_MOCK_LATENCY_US:-2.0}
WORK=$(mktemp -d)
TPID=""
fail=0

cleanup()
{
    [ -n "$TPID" ] && kill "$TPID" 2>/dev/null
    [ -n "$TPID" ] && wait "$TPID" 2>/dev/null
    rm -f "$BR_MOCK_SHM"
    rm -rf "$WORK"
}
trap cleanup EXIT

echo "== build (mock provider)"
make -C "$DIR" ${URMA_INC:+URMA_INC=$URMA_INC} mock >/dev/null || exit 1
TARGET="$DIR/build/mock/urma_br_target"
CLIENT="$DIR/build/mock/urma_br_client"
rm -f "$BR_MOCK_SHM"

echo "== start target: 4 segments x 2 MiB, 4 jettys, mode=$BR_MOCK_MODE"
"$TARGET" -n 4 -g 2M -j 4 --hugepage none -p "$PORT" >"$WORK/target.log" 2>&1 &
TPID=$!
for _ in $(seq 1 100); do
    grep -q "TARGET_READY" "$WORK/target.log" && break
    kill -0 "$TPID" 2>/dev/null || break
    sleep 0.1
done
if ! grep -q "TARGET_READY" "$WORK/target.log"; then
    echo "FAIL: target did not become ready"
    cat "$WORK/target.log"
    exit 1
fi

run_case()
{
    local name=$1
    shift
    local log="$WORK/$name.log"
    "$CLIENT" -S 127.0.0.1 -p "$PORT" "$@" >"$log" 2>&1
    local rc=$?
    local qps
    qps=$(sed -n 's/^throughput: QPS=\([0-9.]*\).*/\1/p' "$log")
    if [ "$rc" -eq 0 ] && [ -n "$qps" ]; then
        printf 'PASS  %-22s rc=%s  QPS=%-12s %s\n' "$name" "$rc" "$qps" "$(grep '^latency per batch' "$log" | sed 's/latency per batch //')"
    else
        printf 'FAIL  %-22s rc=%s\n' "$name" "$rc"
        tail -n 15 "$log"
        fail=1
    fi
}

run_case closed_loop        -T 2 -q 4 -D 2 -w 1 --verify 8 --csv "$WORK/r.csv" --ts-file "$WORK/r.ts"
run_case cq_mod_11          -T 2 -q 8 -Q 11 -D 2 -w 1 --verify 8
run_case cq_mod_1           -T 1 -q 16 -Q 1 -D 1 -w 0 --verify 8
run_case open_loop_50k      -T 2 -q 8 -R 50000 -D 2 -w 1 --verify 8
run_case hot_1seg_pinned    -T 2 -q 4 -H 1 -D 1 -w 0 --cpus 0-3 --verify 4
run_case no_precheck        -T 4 -q 2 -D 1 -w 0 --no-precheck --verify 0
run_case multi_jetty_shared -T 2 --jettys-per-thread 2 -q 4 -D 1 -w 0 --cpus 0-3 --numa auto --verify 8
run_case multi_jetty_private -T 2 --jettys-per-thread 2 -q 4 -D 1 -w 0 --no-share-jfc --numa interleave --verify 8

echo "== artefacts"
head -n 2 "$WORK/r.csv"
head -n 3 "$WORK/r.ts"
echo "== target log (tail)"
tail -n 12 "$WORK/target.log"

if grep -qE "\[ERROR\]|DATA MISMATCH|Segmentation|core dumped" "$WORK"/*.log; then
    echo "FAIL: error text found in logs"
    grep -hE "\[ERROR\]|DATA MISMATCH|Segmentation|core dumped" "$WORK"/*.log | sort | uniq -c | sort -rn | head -n 10
    fail=1
fi

if [ "$fail" -eq 0 ]; then
    echo "SMOKE TEST PASSED"
else
    echo "SMOKE TEST FAILED"
fi
exit $fail
