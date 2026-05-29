#!/usr/bin/env bash
# Perf profile the CAS block device read and write paths.
# Run: sudo ./tests/perf-profile.sh
# Output: /tmp/caci-perf-report.txt
set -uo pipefail

CACI_BLOCK="${CACI_BLOCK:-$(dirname "$0")/../../../target/release/caci-block}"
STORE_DIR="/dev/shm/caci-block-perf-$$"
OUT="/tmp/caci-perf-report.txt"
PID=""

cleanup() {
    [ -n "$PID" ] && kill "$PID" 2>/dev/null && wait "$PID" 2>/dev/null || true
    for i in $(seq 0 20); do ublk del -n "$i" 2>/dev/null || true; done
    rm -rf "$STORE_DIR"
}
trap cleanup EXIT

[ "$(id -u)" -eq 0 ] || { echo "run as root"; exit 1; }
lsmod | grep -q ublk_drv || modprobe ublk_drv
for i in $(seq 0 20); do ublk del -n "$i" 2>/dev/null || true; done

# Start block device
"$CACI_BLOCK" "$STORE_DIR" &
PID=$!
sleep 2

DEV=$(ls /dev/ublkb* 2>/dev/null | tail -1)
[ -b "$DEV" ] || { echo "no device"; exit 1; }
echo "Device: $DEV, PID: $PID"

> "$OUT"

# --- WRITE benchmark ---
echo "=== WRITE: 2GB sequential (zeros, dedup) ===" | tee -a "$OUT"
dd if=/dev/zero of="$DEV" bs=128K count=200 oflag=direct 2>/dev/null  # warm up
echo "Recording write profile..."
perf record -F 4999 -p "$PID" -o /tmp/caci-perf-write.data -- \
    dd if=/dev/zero of="$DEV" bs=128K count=16384 oflag=direct 2>&1 | tee -a "$OUT"

echo "" >> "$OUT"
echo "--- write perf top functions ---" >> "$OUT"
perf report -i /tmp/caci-perf-write.data --stdio --no-children -g none 2>/dev/null | head -30 >> "$OUT"

# --- WRITE unique data for read test ---
echo "" | tee -a "$OUT"
echo "Writing 200MB unique data for read test..." | tee -a "$OUT"
dd if=/dev/urandom of="$DEV" bs=128K count=1600 oflag=direct 2>&1 | tee -a "$OUT"

# --- READ cold ---
echo "" | tee -a "$OUT"
echo "=== READ: 200MB sequential (cold) ===" | tee -a "$OUT"
echo 3 > /proc/sys/vm/drop_caches
echo "Recording read profile..."
perf record -F 4999 -p "$PID" -o /tmp/caci-perf-read.data -- \
    dd if="$DEV" of=/dev/null bs=128K count=1600 iflag=direct 2>&1 | tee -a "$OUT"

echo "" >> "$OUT"
echo "--- read perf top functions ---" >> "$OUT"
perf report -i /tmp/caci-perf-read.data --stdio --no-children -g none 2>/dev/null | head -30 >> "$OUT"

# --- READ warm ---
echo "" | tee -a "$OUT"
echo "=== READ: 200MB sequential (warm) ===" | tee -a "$OUT"
dd if="$DEV" of=/dev/null bs=128K count=1600 iflag=direct 2>&1 | tee -a "$OUT"

# --- Summary ---
echo "" | tee -a "$OUT"
echo "=== Summary ===" | tee -a "$OUT"
echo "Null device baseline: ~2.3 GB/s write, ~3.4 GB/s read" >> "$OUT"
echo "Hash-only baseline:   ~4.7 GB/s" >> "$OUT"

echo ""
echo "Done. Results: $OUT"
