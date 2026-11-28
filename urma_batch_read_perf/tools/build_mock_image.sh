#!/usr/bin/env bash
# build_mock_image.sh - create a network-free Docker image with the mock binaries.
#
# Why: this machine has a working Docker engine but no reachable registry/base image,
# and no native gcc. Zig cross-compiles static x86_64-linux-musl binaries; the image
# is built FROM scratch, so `docker build` needs no download at all.
#
# Usage:
#   ./tools/build_mock_image.sh
#   ZIG=/path/to/zig URMA_INC=/path/to/umdk/include IMAGE=my-tag:local ./tools/build_mock_image.sh
set -euo pipefail

TOOLS=$(cd "$(dirname "$0")" && pwd)
PROJ=$(cd "$TOOLS/.." && pwd)
CTX=$(cd "$PROJ/.." && pwd)
# Git Bash mounts are /c/... but the Docker CLI expects C:/...
CTX_WIN=$(cd "$CTX" && pwd -W 2>/dev/null || echo "$CTX")
TOOLS_WIN=$(cd "$TOOLS" && pwd -W 2>/dev/null || echo "$TOOLS")
STATIC="$CTX/.tools/static"
IMAGE=${IMAGE:-urma-br-perf-mock:local}
URMA_INC=${URMA_INC:-D:/code/coding_is_art/umdk/src/urma/lib/urma/core/include}

ZIG=${ZIG:-$CTX/.tools/py/ziglang/zig.exe}
if [ ! -x "$ZIG" ]; then
    ZIG=$(command -v zig || true)
fi
[ -n "$ZIG" ] && [ -x "$ZIG" ] || { echo "ERROR: zig not found; set ZIG=/path/to/zig" >&2; exit 1; }
[ -f "$URMA_INC/urma_api.h" ] || { echo "ERROR: urma_api.h not found in URMA_INC=$URMA_INC" >&2; exit 1; }

mkdir -p "$STATIC"
CFLAGS=(-target x86_64-linux-musl -static -O2 -std=gnu11 -Wall -Wextra -Werror -D_GNU_SOURCE -pthread
        -I"$URMA_INC" -Isrc)
cd "$PROJ"

for f in br_util br_urma urma_br_client urma_br_target br_selftest; do
    echo "compile src/$f.c"
    "$ZIG" cc "${CFLAGS[@]}" -c "src/$f.c" -o "$STATIC/$f.o"
done
echo "compile tools/mock_urma.c"
"$ZIG" cc "${CFLAGS[@]}" -c tools/mock_urma.c -o "$STATIC/mock_urma.o"

echo "link mock binaries"
"$ZIG" cc -target x86_64-linux-musl -static -pthread \
    "$STATIC/br_util.o" "$STATIC/br_urma.o" "$STATIC/urma_br_client.o" "$STATIC/mock_urma.o" \
    -lm -o "$STATIC/urma_br_client"
"$ZIG" cc -target x86_64-linux-musl -static -pthread \
    "$STATIC/br_util.o" "$STATIC/br_urma.o" "$STATIC/urma_br_target.o" "$STATIC/mock_urma.o" \
    -lm -o "$STATIC/urma_br_target"
"$ZIG" cc -target x86_64-linux-musl -static -pthread \
    "$STATIC/br_selftest.o" "$STATIC/br_util.o" -lm -o "$STATIC/selftest"
chmod +x "$STATIC/urma_br_client" "$STATIC/urma_br_target" "$STATIC/selftest"

echo "build Docker image $IMAGE (FROM scratch, no network)"
MSYS_NO_PATHCONV=1 docker build -f "$TOOLS_WIN/Dockerfile.mock" -t "$IMAGE" "$CTX_WIN"
echo "image ready: $IMAGE"
