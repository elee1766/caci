#!/usr/bin/env bash
# Profile the CAS block device write path.
# Must be run as root: sudo ./tests/profile.sh
# Outputs: /tmp/caci-block-profile-results.txt
set -euo pipefail

CACI_BLOCK="${CACI_BLOCK:-$(dirname "$0")/../../../target/release/caci-block}"
STORE_DIR="/dev/shm/caci-block-profile-$$"
RESULTS="/tmp/caci-block-profile-results.txt"
PID=""

cleanup() {
    [ -n "$PID" ] && kill "$PID" 2>/dev/null && wait "$PID" 2>/dev/null || true
    local dev
    for dev in /dev/ublkb*; do
        [ -b "$dev" ] && ublk del -n "$(echo "$dev" | grep -o '[0-9]*$')" 2>/dev/null || true
    done
    rm -rf "$STORE_DIR"
}
trap cleanup EXIT

[ "$(id -u)" -eq 0 ] || { echo "run as root"; exit 1; }
lsmod | grep -q ublk_drv || modprobe ublk_drv

# Clean up old devices
for dev in /dev/ublkb*; do
    [ -b "$dev" ] 2>/dev/null && ublk del -n "$(echo "$dev" | grep -o '[0-9]*$')" 2>/dev/null || true
done

echo "=== Profiling CAS Block Device ===" | tee "$RESULTS"
echo "" >> "$RESULTS"

# Start block device
"$CACI_BLOCK" "$STORE_DIR" &
PID=$!
sleep 2

DEVICE=$(ls /dev/ublkb* 2>/dev/null | tail -1)
[ -b "$DEVICE" ] || { echo "no device found"; exit 1; }
echo "Device: $DEVICE" | tee -a "$RESULTS"

# Format
mkfs.ext4 -q "$DEVICE"

# --- strace syscall summary ---
echo "" | tee -a "$RESULTS"
echo "=== strace: syscall summary during 50MB sequential write ===" | tee -a "$RESULTS"
strace -c -f -p "$PID" -o /tmp/caci-strace-raw.txt &
STRACE_PID=$!
sleep 1
dd if=/dev/zero of="$DEVICE" bs=1M count=50 oflag=direct 2>/dev/null || dd if=/dev/zero of="$DEVICE" bs=1M count=50 2>/dev/null
sync
sleep 1
kill -INT "$STRACE_PID" 2>/dev/null
wait "$STRACE_PID" 2>/dev/null || true
cat /tmp/caci-strace-raw.txt >> "$RESULTS"
echo "" >> "$RESULTS"

# --- perf stat ---
echo "=== perf stat: 50MB sequential write ===" | tee -a "$RESULTS"
perf stat -p "$PID" -o /tmp/caci-perf-stat.txt -- sleep 0.1 &
PERF_PID=$!
dd if=/dev/zero of="$DEVICE" bs=1M count=50 oflag=direct 2>/dev/null || dd if=/dev/zero of="$DEVICE" bs=1M count=50 2>/dev/null
sync
sleep 1
kill -INT "$PERF_PID" 2>/dev/null
wait "$PERF_PID" 2>/dev/null || true
cat /tmp/caci-perf-stat.txt >> "$RESULTS"
echo "" >> "$RESULTS"

# --- perf record + flamegraph ---
echo "=== perf record: 50MB sequential write (flamegraph) ===" | tee -a "$RESULTS"
perf record -g -F 999 -p "$PID" -o /tmp/caci-perf.data -- sleep 10 &
PERF_PID=$!
sleep 1
dd if=/dev/zero of="$DEVICE" bs=1M count=50 oflag=direct 2>/dev/null || dd if=/dev/zero of="$DEVICE" bs=1M count=50 2>/dev/null
sync
sleep 2
kill -INT "$PERF_PID" 2>/dev/null
wait "$PERF_PID" 2>/dev/null || true

# Generate flamegraph if available
if command -v flamegraph >/dev/null 2>&1; then
    perf script -i /tmp/caci-perf.data > /tmp/caci-perf-script.txt 2>/dev/null || true
fi

# Text-based perf report
perf report -i /tmp/caci-perf.data --stdio --no-children 2>/dev/null | head -60 >> "$RESULTS"
echo "" >> "$RESULTS"

# --- Summary ---
echo "=== Profile complete ===" | tee -a "$RESULTS"
echo "Results written to: $RESULTS"
echo "Perf data: /tmp/caci-perf.data"
echo "To view flamegraph: perf script -i /tmp/caci-perf.data | flamegraph > /tmp/caci-flamegraph.svg"
