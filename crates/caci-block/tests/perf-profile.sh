#!/usr/bin/env bash
# Benchmark CAS block device vs ZFS zvol vs tmpfs.
# Run: sudo ./tests/perf-profile.sh
# Output: /tmp/caci-perf-report.txt
set -uo pipefail

CACI_BLOCK="${CACI_BLOCK:-$(dirname "$0")/../../../target/release/caci-block}"
STORE_DIR="/dev/shm/caci-block-perf-$$"
OUT="/tmp/caci-perf-report.txt"
PID=""
ZFS_POOL="caci-bench-pool"
ZFS_ZVOL="$ZFS_POOL/bench"
ZFS_BACKING="/dev/shm/caci-zfs-backing-$$.img"

cleanup() {
    echo "--- cleanup ---"
    [ -n "$PID" ] && kill "$PID" 2>/dev/null && wait "$PID" 2>/dev/null || true
    for i in $(seq 0 50); do ublk del -n "$i" 2>/dev/null || true; done
    # ZFS cleanup
    zfs destroy "$ZFS_ZVOL" 2>/dev/null || true
    zpool destroy "$ZFS_POOL" 2>/dev/null || true
    rm -f "$ZFS_BACKING"
    rm -rf "$STORE_DIR"
}
trap cleanup EXIT

[ "$(id -u)" -eq 0 ] || { echo "run as root"; exit 1; }

# --- Clean up stale devices ---
for i in $(seq 0 50); do ublk del -n "$i" 2>/dev/null || true; done

lsmod | grep -q ublk_drv || modprobe ublk_drv

> "$OUT"
echo "=== CACI Block Device vs ZFS zvol Benchmark ===" | tee -a "$OUT"
echo "" | tee -a "$OUT"

# ============================================================
# CACI block device
# ============================================================
echo "--- Starting CACI block device ---"
"$CACI_BLOCK" "$STORE_DIR" &
PID=$!
sleep 2

DEV=$(ls /dev/ublkb* 2>/dev/null | tail -1)
[ -b "$DEV" ] || { echo "no ublk device"; exit 1; }
echo "CACI device: $DEV" | tee -a "$OUT"

# CACI: sequential write (zeros — dedup)
echo "" | tee -a "$OUT"
echo "=== CACI: 2GB sequential write (zeros, dedup) ===" | tee -a "$OUT"
dd if=/dev/zero of="$DEV" bs=128K count=200 oflag=direct 2>/dev/null  # warm up
perf record -F 4999 -p "$PID" -o /tmp/caci-perf-write.data -- \
    dd if=/dev/zero of="$DEV" bs=128K count=16384 oflag=direct 2>&1 | tee -a "$OUT"

echo "" >> "$OUT"
echo "--- CACI write perf ---" >> "$OUT"
perf report -i /tmp/caci-perf-write.data --stdio --no-children -g none 2>/dev/null | head -20 >> "$OUT"

# CACI: write unique data for read test
echo "" | tee -a "$OUT"
echo "=== CACI: 200MB write (unique data) ===" | tee -a "$OUT"
dd if=/dev/urandom of="$DEV" bs=128K count=1600 oflag=direct 2>&1 | tee -a "$OUT"

# CACI: sequential read cold
echo "" | tee -a "$OUT"
echo "=== CACI: 200MB sequential read (cold) ===" | tee -a "$OUT"
echo 3 > /proc/sys/vm/drop_caches
perf record -F 4999 -p "$PID" -o /tmp/caci-perf-read.data -- \
    dd if="$DEV" of=/dev/null bs=128K count=1600 iflag=direct 2>&1 | tee -a "$OUT"

echo "" >> "$OUT"
echo "--- CACI read perf ---" >> "$OUT"
perf report -i /tmp/caci-perf-read.data --stdio --no-children -g none 2>/dev/null | head -20 >> "$OUT"

# CACI: sequential read warm
echo "" | tee -a "$OUT"
echo "=== CACI: 200MB sequential read (warm) ===" | tee -a "$OUT"
dd if="$DEV" of=/dev/null bs=128K count=1600 iflag=direct 2>&1 | tee -a "$OUT"

# Stop CACI
kill "$PID" 2>/dev/null; wait "$PID" 2>/dev/null || true
PID=""

# ============================================================
# ZFS zvol
# ============================================================
echo "" | tee -a "$OUT"
echo "--- Setting up ZFS zvol ---" | tee -a "$OUT"

modprobe zfs 2>/dev/null || true

# Create a 5GB backing file on tmpfs (same medium as CACI store)
truncate -s 5G "$ZFS_BACKING"
zpool create -f -o ashift=12 "$ZFS_POOL" "$ZFS_BACKING" || { echo "zpool create failed"; exit 1; }

# Tune ZFS for max throughput on tmpfs
echo 4294967296 > /sys/module/zfs/parameters/zfs_arc_max 2>/dev/null || true  # 4GB ARC
echo 10 > /sys/module/zfs/parameters/zfs_txg_timeout 2>/dev/null || true      # faster txg commit
echo 10 > /sys/module/zfs/parameters/zfs_vdev_async_write_max_active 2>/dev/null || true
echo 3 > /sys/module/zfs/parameters/zfs_vdev_async_read_max_active 2>/dev/null || true

# Create zvol — matching CACI: 4GB, 128KB block size
# Tuned for max throughput: no checksums, no sync, no atime, prefetch on
zfs create -V 4G -b 128K \
    -o dedup=off \
    -o compression=off \
    -o checksum=off \
    -o sync=disabled \
    -o redundant_metadata=none \
    -o primarycache=all \
    -o logbias=throughput \
    "$ZFS_ZVOL"

ZVOL_DEV="/dev/zvol/$ZFS_ZVOL"
# Wait for device to appear
sleep 2
[ -b "$ZVOL_DEV" ] || { echo "zvol device not found: $ZVOL_DEV"; zfs list; exit 1; }
echo "ZFS zvol device: $ZVOL_DEV" | tee -a "$OUT"
echo "ZFS dedup: off, checksum: off, sync: disabled, compression: off (max perf)" | tee -a "$OUT"

# ZFS: sequential write (zeros — dedup)
echo "" | tee -a "$OUT"
echo "=== ZFS zvol: 2GB sequential write (zeros, dedup) ===" | tee -a "$OUT"
dd if=/dev/zero of="$ZVOL_DEV" bs=128K count=200 oflag=direct 2>/dev/null  # warm up
dd if=/dev/zero of="$ZVOL_DEV" bs=128K count=16384 oflag=direct 2>&1 | tee -a "$OUT"

# ZFS: write unique data for read test
echo "" | tee -a "$OUT"
echo "=== ZFS zvol: 200MB write (unique data) ===" | tee -a "$OUT"
dd if=/dev/urandom of="$ZVOL_DEV" bs=128K count=1600 oflag=direct 2>&1 | tee -a "$OUT"

# ZFS: sequential read cold
echo "" | tee -a "$OUT"
echo "=== ZFS zvol: 200MB sequential read (cold) ===" | tee -a "$OUT"
echo 3 > /proc/sys/vm/drop_caches
dd if="$ZVOL_DEV" of=/dev/null bs=128K count=1600 iflag=direct 2>&1 | tee -a "$OUT"

# ZFS: sequential read warm
echo "" | tee -a "$OUT"
echo "=== ZFS zvol: 200MB sequential read (warm) ===" | tee -a "$OUT"
dd if="$ZVOL_DEV" of=/dev/null bs=128K count=1600 iflag=direct 2>&1 | tee -a "$OUT"

# ============================================================
# tmpfs baseline (raw memory, no CAS/checksums)
# ============================================================
echo "" | tee -a "$OUT"
echo "=== tmpfs baseline ===" | tee -a "$OUT"
TMPFS_FILE="/dev/shm/caci-bench-tmpfs-$$.bin"

echo "" | tee -a "$OUT"
echo "=== tmpfs: 2GB sequential write ===" | tee -a "$OUT"
dd if=/dev/zero of="$TMPFS_FILE" bs=128K count=16384 conv=fdatasync 2>&1 | tee -a "$OUT"

echo "" | tee -a "$OUT"
echo "=== tmpfs: 200MB sequential read ===" | tee -a "$OUT"
dd if="$TMPFS_FILE" of=/dev/null bs=128K count=1600 2>&1 | tee -a "$OUT"

rm -f "$TMPFS_FILE"

# ============================================================
# Summary
# ============================================================
echo "" | tee -a "$OUT"
echo "============================================================" | tee -a "$OUT"
echo "=== SUMMARY ===" | tee -a "$OUT"
echo "============================================================" | tee -a "$OUT"
echo "" >> "$OUT"
echo "All tests used 128KB block size, direct I/O where applicable." >> "$OUT"
echo "CACI store: memory L1 + file L2 on tmpfs + slab arena for pinned reads" >> "$OUT"
echo "ZFS zvol: all safety off (dedup=off, checksum=off, sync=disabled), backing on tmpfs" >> "$OUT"
echo "tmpfs: raw memory baseline (no checksums, no dedup)" >> "$OUT"

echo ""
echo "Done. Results: $OUT"
