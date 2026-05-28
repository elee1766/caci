#!/usr/bin/env bash
# Perf profile the CAS block device write path.
# Run: sudo ./tests/perf-profile.sh
# Output: /tmp/caci-perf-report.txt
set -euo pipefail

CACI_BLOCK="${CACI_BLOCK:-$(dirname "$0")/../../../target/release/caci-block}"
STORE_DIR="/dev/shm/caci-block-perf-$$"
OUT="/tmp/caci-perf-report.txt"
PID=""

cleanup() {
    [ -n "$PID" ] && kill "$PID" 2>/dev/null && wait "$PID" 2>/dev/null || true
    for i in $(seq 0 15); do ublk del -n "$i" 2>/dev/null || true; done
    rm -rf "$STORE_DIR"
}
trap cleanup EXIT

[ "$(id -u)" -eq 0 ] || { echo "run as root"; exit 1; }
lsmod | grep -q ublk_drv || modprobe ublk_drv
for i in $(seq 0 15); do ublk del -n "$i" 2>/dev/null || true; done

# Start block device
"$CACI_BLOCK" "$STORE_DIR" &
PID=$!
sleep 2

DEV=$(ls /dev/ublkb* 2>/dev/null | tail -1)
[ -b "$DEV" ] || { echo "no device"; exit 1; }
echo "Device: $DEV, PID: $PID"

# Warm up
dd if=/dev/zero of="$DEV" bs=128K count=200 oflag=direct 2>/dev/null

echo "=== 2GB sequential write benchmark ===" > "$OUT"

# Profile: perf record during 2GB sequential write
echo "Recording perf profile (2GB write)..."
perf record -g -F 4999 -p "$PID" -o /tmp/caci-perf.data &
PERF_PID=$!
sleep 0.5

dd if=/dev/zero of="$DEV" bs=128K count=16384 oflag=direct 2>&1 | tee -a "$OUT"
sleep 0.5
kill -INT "$PERF_PID" 2>/dev/null
wait "$PERF_PID" 2>/dev/null || true

# Generate text report
echo "" >> "$OUT"
echo "=== perf report (top functions) ===" >> "$OUT"
perf report -i /tmp/caci-perf.data --stdio --no-children -g none 2>/dev/null | head -80 >> "$OUT"

echo "" >> "$OUT"
echo "=== perf report (call graph, top 150 lines) ===" >> "$OUT"
perf report -i /tmp/caci-perf.data --stdio --no-children 2>/dev/null | head -150 >> "$OUT"

echo "" >> "$OUT"
echo "=== perf annotate top function ===" >> "$OUT"
TOP_FUNC=$(perf report -i /tmp/caci-perf.data --stdio --no-children -g none 2>/dev/null | grep -m1 '^\s*[0-9]' | awk '{print $NF}')
if [ -n "$TOP_FUNC" ]; then
    echo "Top function: $TOP_FUNC" >> "$OUT"
    perf annotate -i /tmp/caci-perf.data -s "$TOP_FUNC" --stdio 2>/dev/null | head -80 >> "$OUT"
fi

echo ""
echo "Done. Results: $OUT"
echo "Raw data: /tmp/caci-perf.data"
