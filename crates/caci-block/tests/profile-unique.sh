#!/usr/bin/env bash
# Profile unique data write path (no dedup).
# Run: sudo ./tests/profile-unique.sh
# Output: /tmp/caci-unique-report.txt
set -uo pipefail

CACI_BLOCK="${CACI_BLOCK:-$(dirname "$0")/../../../target/release/caci-block}"
STORE_DIR="/dev/shm/caci-block-unique-$$"
OUT="/tmp/caci-unique-report.txt"
PID=""

cleanup() {
    [ -n "$PID" ] && kill "$PID" 2>/dev/null && wait "$PID" 2>/dev/null || true
    for i in $(seq 0 50); do ublk del -n "$i" 2>/dev/null || true; done
    rm -rf "$STORE_DIR"
}
trap cleanup EXIT

[ "$(id -u)" -eq 0 ] || { echo "run as root"; exit 1; }
lsmod | grep -q ublk_drv || modprobe ublk_drv
for i in $(seq 0 50); do ublk del -n "$i" 2>/dev/null || true; done

"$CACI_BLOCK" "$STORE_DIR" &
PID=$!
sleep 2

DEV=$(ls /dev/ublkb* 2>/dev/null | tail -1)
[ -b "$DEV" ] || { echo "no device"; exit 1; }

> "$OUT"
echo "=== Unique data write profile ===" | tee -a "$OUT"
echo "Device: $DEV" | tee -a "$OUT"

# Warm up
dd if=/dev/urandom of="$DEV" bs=128K count=100 oflag=direct 2>/dev/null

# Profile 1GB unique data write
echo "" | tee -a "$OUT"
echo "=== 1GB unique data write ===" | tee -a "$OUT"
perf record -g -F 9999 -p "$PID" -o /tmp/caci-perf-unique.data -- \
    dd if=/dev/urandom of="$DEV" bs=128K count=8192 oflag=direct 2>&1 | tee -a "$OUT"

echo "" >> "$OUT"
echo "--- perf report (top 40) ---" >> "$OUT"
perf report -i /tmp/caci-perf-unique.data --stdio --no-children -g none 2>/dev/null | head -50 >> "$OUT"

echo "" >> "$OUT"
echo "--- perf report (call graph, top 80) ---" >> "$OUT"
perf report -i /tmp/caci-perf-unique.data --stdio --no-children 2>/dev/null | head -80 >> "$OUT"

echo ""
echo "Done. Results: $OUT"
