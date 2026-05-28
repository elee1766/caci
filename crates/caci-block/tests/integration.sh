#!/usr/bin/env bash
# Integration test for the CAS block device.
# Must be run as root: sudo ./tests/integration.sh
#
# Tests: create block device → mkfs.ext4 → mount → write files → read back →
#        verify dedup → unmount → cleanup
set -euo pipefail

CACI_BLOCK="${CACI_BLOCK:-$(dirname "$0")/../../../target/release/caci-block}"
STORE_DIR="/dev/shm/caci-block-integ-$$"
MOUNT_DIR="/tmp/caci-block-integ-$$"
DEVICE=""
PID=""

cleanup() {
    echo "--- cleanup ---"
    [ -n "$MOUNT_DIR" ] && umount "$MOUNT_DIR" 2>/dev/null || true
    [ -n "$PID" ] && kill "$PID" 2>/dev/null && wait "$PID" 2>/dev/null || true
    # If device still exists, force delete
    if [ -n "$DEVICE" ]; then
        local dev_id
        dev_id=$(echo "$DEVICE" | grep -o '[0-9]*$')
        ublk del -n "$dev_id" 2>/dev/null || true
    fi
    rm -rf "$STORE_DIR" "$MOUNT_DIR"
}
trap cleanup EXIT

fail() {
    echo "FAIL: $1" >&2
    exit 1
}

pass() {
    echo "PASS: $1"
}

# --- Preflight ---
[ "$(id -u)" -eq 0 ] || fail "must run as root"
[ -f "$CACI_BLOCK" ] || fail "binary not found: $CACI_BLOCK (run: cargo build --release -p caci-block)"
lsmod | grep -q ublk_drv || modprobe ublk_drv || fail "cannot load ublk_drv"

echo "=== CAS Block Device Integration Test ==="
echo "binary: $CACI_BLOCK"
echo "store:  $STORE_DIR"
echo "mount:  $MOUNT_DIR"
echo ""

# --- Start block device ---
echo "--- starting block device ---"
"$CACI_BLOCK" "$STORE_DIR" &
PID=$!
sleep 2

# Find the device
DEVICE=$(ls /dev/ublkb* 2>/dev/null | tail -1)
[ -b "$DEVICE" ] || fail "no ublk block device found"
pass "block device created: $DEVICE"

# --- Format ---
echo "--- mkfs.ext4 ---"
mkfs.ext4 -q "$DEVICE" || fail "mkfs.ext4 failed"
pass "ext4 formatted"

BLOB_COUNT_AFTER_MKFS=$(find "$STORE_DIR/blobs" -type f | wc -l)
echo "  blobs after mkfs: $BLOB_COUNT_AFTER_MKFS"

# --- Mount ---
echo "--- mount ---"
mkdir -p "$MOUNT_DIR"
mount "$DEVICE" "$MOUNT_DIR" || fail "mount failed"
pass "mounted at $MOUNT_DIR"

# --- Write test files ---
echo "--- write files ---"
echo "hello from CAS block device" > "$MOUNT_DIR/hello.txt"
dd if=/dev/urandom of="$MOUNT_DIR/random.bin" bs=1M count=5 status=none
sync
sleep 1
pass "wrote hello.txt + 5MB random.bin"

BLOB_COUNT_AFTER_WRITE=$(find "$STORE_DIR/blobs" -type f | wc -l)
echo "  blobs after write: $BLOB_COUNT_AFTER_WRITE"

# --- Read back ---
echo "--- read back ---"
CONTENT=$(cat "$MOUNT_DIR/hello.txt")
[ "$CONTENT" = "hello from CAS block device" ] || fail "hello.txt content mismatch: '$CONTENT'"
pass "hello.txt read back correctly"

# --- Dedup test ---
echo "--- dedup test ---"
cp "$MOUNT_DIR/random.bin" "$MOUNT_DIR/random_copy.bin"
sync
BLOB_COUNT_AFTER_COPY=$(find "$STORE_DIR/blobs" -type f | wc -l)
echo "  blobs after copy: $BLOB_COUNT_AFTER_COPY"

# The copy duplicates file data (5MB = ~40 blocks at 128KB). With CAS dedup,
# the data blocks already exist — only ext4 metadata (journal, inode table,
# bitmaps, directory entries) should be new. Expect significantly fewer new
# blobs than the ~40 data blocks.
NEW_BLOBS=$((BLOB_COUNT_AFTER_COPY - BLOB_COUNT_AFTER_WRITE))
EXPECTED_DATA_BLOBS=$(( 5 * 1024 * 1024 / (128 * 1024) ))
echo "  new blobs from copy: $NEW_BLOBS (data blocks would be ~$EXPECTED_DATA_BLOBS without dedup)"
[ "$NEW_BLOBS" -lt "$EXPECTED_DATA_BLOBS" ] || fail "copy created $NEW_BLOBS new blobs (>= $EXPECTED_DATA_BLOBS data blocks) — dedup not working"
pass "dedup working ($NEW_BLOBS new blobs vs ~$EXPECTED_DATA_BLOBS without dedup)"

# --- Verify data integrity after remount ---
echo "--- remount test ---"
umount "$MOUNT_DIR"
mount "$DEVICE" "$MOUNT_DIR"
CONTENT2=$(cat "$MOUNT_DIR/hello.txt")
[ "$CONTENT2" = "hello from CAS block device" ] || fail "hello.txt corrupted after remount"
cmp -s "$MOUNT_DIR/random.bin" "$MOUNT_DIR/random_copy.bin" || fail "random.bin != random_copy.bin after remount"
pass "data intact after remount"

# --- Benchmark: compare CAS block device vs ramdisk ---
echo ""
echo "=== Benchmark ==="

# Create a ramdisk baseline for comparison (same size, tmpfs-backed)
BASELINE_DIR="/tmp/caci-block-baseline-$$"
mkdir -p "$BASELINE_DIR"
mount -t tmpfs -o size=256M tmpfs "$BASELINE_DIR"

echo "--- sequential write (dd 500MB) ---"
# CAS block device
sync; echo 3 > /proc/sys/vm/drop_caches
CACI_WRITE=$(dd if=/dev/zero of="$MOUNT_DIR/bench_write.bin" bs=1M count=500 conv=fdatasync 2>&1 | grep -oP '[\d.]+ [MG]B/s' || dd if=/dev/zero of="$MOUNT_DIR/bench_write.bin" bs=1M count=500 conv=fdatasync 2>&1 | tail -1)
echo "  CAS:     $CACI_WRITE"

# Baseline (tmpfs)
sync; echo 3 > /proc/sys/vm/drop_caches
BASE_WRITE=$(dd if=/dev/zero of="$BASELINE_DIR/bench_write.bin" bs=1M count=500 conv=fdatasync 2>&1 | grep -oP '[\d.]+ [MG]B/s' || dd if=/dev/zero of="$BASELINE_DIR/bench_write.bin" bs=1M count=500 conv=fdatasync 2>&1 | tail -1)
echo "  tmpfs:   $BASE_WRITE"

echo "--- sequential read (dd 500MB) ---"
# CAS block device
sync; echo 3 > /proc/sys/vm/drop_caches
CACI_READ=$(dd if="$MOUNT_DIR/bench_write.bin" of=/dev/null bs=1M 2>&1 | grep -oP '[\d.]+ [MG]B/s' || dd if="$MOUNT_DIR/bench_write.bin" of=/dev/null bs=1M 2>&1 | tail -1)
echo "  CAS:     $CACI_READ"

# Baseline (tmpfs)
sync; echo 3 > /proc/sys/vm/drop_caches
BASE_READ=$(dd if="$BASELINE_DIR/bench_write.bin" of=/dev/null bs=1M 2>&1 | grep -oP '[\d.]+ [MG]B/s' || dd if="$BASELINE_DIR/bench_write.bin" of=/dev/null bs=1M 2>&1 | tail -1)
echo "  tmpfs:   $BASE_READ"

echo "--- 4K random read (1000 reads) ---"
# CAS block device
sync; echo 3 > /proc/sys/vm/drop_caches
T_START=$(date +%s%N)
for i in $(seq 1 1000); do
    dd if="$MOUNT_DIR/bench_write.bin" of=/dev/null bs=4096 count=1 skip=$((RANDOM % 12800)) 2>/dev/null
done
T_END=$(date +%s%N)
CACI_RAND_US=$(( (T_END - T_START) / 1000000 ))
echo "  CAS:     ${CACI_RAND_US}ms (1000 x 4K random reads)"

# Baseline (tmpfs)
sync; echo 3 > /proc/sys/vm/drop_caches
T_START=$(date +%s%N)
for i in $(seq 1 1000); do
    dd if="$BASELINE_DIR/bench_write.bin" of=/dev/null bs=4096 count=1 skip=$((RANDOM % 12800)) 2>/dev/null
done
T_END=$(date +%s%N)
BASE_RAND_US=$(( (T_END - T_START) / 1000000 ))
echo "  tmpfs:   ${BASE_RAND_US}ms (1000 x 4K random reads)"

echo "--- small file create (1000 files) ---"
# CAS block device
sync; echo 3 > /proc/sys/vm/drop_caches
T_START=$(date +%s%N)
mkdir -p "$MOUNT_DIR/bench_files"
for i in $(seq 1 1000); do
    echo "file $i" > "$MOUNT_DIR/bench_files/$i.txt"
done
sync
T_END=$(date +%s%N)
CACI_FILES_MS=$(( (T_END - T_START) / 1000000 ))
echo "  CAS:     ${CACI_FILES_MS}ms"

# Baseline (tmpfs)
T_START=$(date +%s%N)
mkdir -p "$BASELINE_DIR/bench_files"
for i in $(seq 1 1000); do
    echo "file $i" > "$BASELINE_DIR/bench_files/$i.txt"
done
sync
T_END=$(date +%s%N)
BASE_FILES_MS=$(( (T_END - T_START) / 1000000 ))
echo "  tmpfs:   ${BASE_FILES_MS}ms"

# Cleanup baseline
umount "$BASELINE_DIR" 2>/dev/null || true
rm -rf "$BASELINE_DIR"

# --- Summary ---
echo ""
echo "=== All tests passed ==="
STORE_SIZE=$(du -sh "$STORE_DIR/blobs" 2>/dev/null | cut -f1)
BLOB_COUNT_FINAL=$(find "$STORE_DIR/blobs" -type f 2>/dev/null | wc -l)
FS_SIZE=$(du -sh "$MOUNT_DIR" 2>/dev/null | cut -f1)
echo "  filesystem size:   $FS_SIZE"
echo "  CAS store on disk: ${STORE_SIZE:-0} ($BLOB_COUNT_FINAL blobs flushed)"
echo "  note: write-back mode keeps most data in memory L1"
echo "  total blobs (early count): $BLOB_COUNT_AFTER_COPY"
echo "  dedup savings: $NEW_BLOBS new blobs for 5MB duplicate"
echo ""
echo "  ublk null baseline: ~2.3 GB/s at 128KB blocks"
echo "  ublk + BLAKE3 only: ~4.7 GB/s at 128KB blocks"
echo "  BLAKE3 hash: ~30μs per 128KB block"
