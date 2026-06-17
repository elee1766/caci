#!/usr/bin/env bash
# End-to-end CI benchmark: import + read workload on CACI vs raw ext4, both on SATA.
#
# Measures total wall time a CI job would see:
#   1. Restore sources (tar extract or caci import+mount)
#   2. Read workload (find all files, hash contents, count lines)
#
# The read workload simulates what CI actually does: stat every file, read
# every byte. This is equivalent to what a compiler, linter, or test runner
# would do.
#
# Run: ./tests/ci-bench.sh
set -uo pipefail

CACI="${CACI:-$(dirname "$0")/../target/release/caci}"
TARBALL_DIR="/mnt/sata/tmp/project-tarballs"
TARBALL="$TARBALL_DIR/node-v22.0.0.tar.xz"
PROJECT="node-v22.0.0"
SATA_BASE="/mnt/sata/tmp/ci-bench"
RESULTS="/tmp/ci-bench-results.txt"
NPROC=$(nproc)

# --- helpers ---
fail() { echo "FAIL: $1" >&2; exit 1; }
timer_start() { TIMER_START=$(date +%s%N); }
timer_ms() { echo $(( ($(date +%s%N) - TIMER_START) / 1000000 )); }

cleanup() {
    fusermount3 -u "$SATA_BASE/caci-mount" 2>/dev/null || true
    sleep 0.5
}
trap cleanup EXIT

[ -f "$CACI" ] || fail "caci binary not found: $CACI (run: cargo build --release)"

# Ensure tarball
mkdir -p "$TARBALL_DIR"
if [ ! -f "$TARBALL" ]; then
    curl -L -o "$TARBALL" "https://nodejs.org/dist/v22.0.0/node-v22.0.0.tar.xz" || fail "download"
fi

> "$RESULTS"
echo "=== End-to-End CI Benchmark ===" | tee -a "$RESULTS"
echo "Tarball: $TARBALL ($(du -h "$TARBALL" | cut -f1))" | tee -a "$RESULTS"
echo "SATA root: $SATA_BASE" | tee -a "$RESULTS"
echo "CPUs: $NPROC" | tee -a "$RESULTS"
echo "" | tee -a "$RESULTS"

# Read workload: find all files, read all bytes (sha256sum), count lines
# This exercises: readdir (recursive), stat, open, read, close
# Result is written to /tmp/ci-bench-read-ms.txt
read_workload() {
    local dir="$1"
    local label="$2"

    # Phase A: find + stat all files (metadata)
    timer_start
    local file_count=$(find "$dir" -type f | wc -l)
    local dir_count=$(find "$dir" -type d | wc -l)
    local FIND_MS=$(timer_ms)

    # Phase B: read all file contents (data)
    timer_start
    find "$dir" -type f -print0 | xargs -0 -P"$NPROC" sha256sum > /dev/null 2>&1
    local HASH_MS=$(timer_ms)

    # Phase C: grep (pattern search across all source files)
    timer_start
    grep -r "function" "$dir" --include="*.js" -c 2>/dev/null | wc -l > /dev/null
    local GREP_MS=$(timer_ms)

    echo "  [$label] find: ${FIND_MS}ms ($file_count files, $dir_count dirs)" | tee -a "$RESULTS"
    echo "  [$label] sha256sum -P$NPROC: ${HASH_MS}ms" | tee -a "$RESULTS"
    echo "  [$label] grep -r: ${GREP_MS}ms" | tee -a "$RESULTS"
    local READ_TOTAL=$((FIND_MS + HASH_MS + GREP_MS))
    echo "  [$label] read total: ${READ_TOTAL}ms" | tee -a "$RESULTS"
    echo "$READ_TOTAL" > /tmp/ci-bench-read-ms.txt
}

# ============================================================
# Baseline: tar xf to SATA ext4 + read workload
# ============================================================
echo "--- Baseline: tar xf → SATA ext4 ---" | tee -a "$RESULTS"
BASELINE_DIR="$SATA_BASE/baseline"
rm -rf "$BASELINE_DIR"
mkdir -p "$BASELINE_DIR"

# Phase 1: extract
timer_start
tar xf "$TARBALL" -C "$BASELINE_DIR/"
EXTRACT_MS=$(timer_ms)
echo "  extract: ${EXTRACT_MS}ms" | tee -a "$RESULTS"

# Phase 2: read workload
read_workload "$BASELINE_DIR/$PROJECT" "read"
BASELINE_READ_MS=$(cat /tmp/ci-bench-read-ms.txt)

BASELINE_TOTAL=$((EXTRACT_MS + BASELINE_READ_MS))
echo "  TOTAL: ${BASELINE_TOTAL}ms" | tee -a "$RESULTS"

BASELINE_STORE_KB=$(du -sk "$BASELINE_DIR" | cut -f1)
echo "  disk: $((BASELINE_STORE_KB / 1024))MB" | tee -a "$RESULTS"
echo "" | tee -a "$RESULTS"

# ============================================================
# CACI: import + mount + read workload
# ============================================================
echo "--- CACI: import → mount → read ---" | tee -a "$RESULTS"
CACI_STORE="$SATA_BASE/caci-store"
CACI_MOUNT="$SATA_BASE/caci-mount"
CACI_CONFIG="$SATA_BASE/caci-pack.yaml"
fusermount3 -u "$CACI_MOUNT" 2>/dev/null || true
rm -rf "$CACI_STORE" "$CACI_MOUNT"
mkdir -p "$CACI_MOUNT"

# Use PackStore for optimal sequential I/O
cat > "$CACI_CONFIG" << 'YAML'
store:
  tiers:
    - type: pack
      path: packs
      target_size: 536870912
  write_policy: write_local
YAML

# Phase 1: init + import + flush
timer_start
$CACI -c "$CACI_CONFIG" init "$CACI_STORE" > /dev/null 2>&1
$CACI -c "$CACI_CONFIG" import "$CACI_STORE" "$TARBALL" 2>&1 | tee -a "$RESULTS"
IMPORT_MS=$(timer_ms)
echo "  init+import+flush: ${IMPORT_MS}ms" | tee -a "$RESULTS"

# Phase 2: mount
timer_start
$CACI -c "$CACI_CONFIG" mount "$CACI_STORE" "$CACI_MOUNT" &
MOUNT_PID=$!
for i in $(seq 1 30); do
    mountpoint -q "$CACI_MOUNT" 2>/dev/null && break
    sleep 0.1
done
mountpoint -q "$CACI_MOUNT" || fail "FUSE mount failed"
MOUNT_MS=$(timer_ms)
echo "  mount: ${MOUNT_MS}ms" | tee -a "$RESULTS"

# Phase 3: read workload
read_workload "$CACI_MOUNT/$PROJECT" "read"
CACI_READ_MS=$(cat /tmp/ci-bench-read-ms.txt)

CACI_TOTAL=$((IMPORT_MS + MOUNT_MS + CACI_READ_MS))
echo "  TOTAL: ${CACI_TOTAL}ms" | tee -a "$RESULTS"

# Unmount and measure store size
cd /
fusermount3 -u "$CACI_MOUNT" 2>/dev/null || true
wait $MOUNT_PID 2>/dev/null || true

CACI_STORE_KB=$(du -sk "$CACI_STORE" | cut -f1)
echo "  disk: $((CACI_STORE_KB / 1024))MB" | tee -a "$RESULTS"
echo "" | tee -a "$RESULTS"

# ============================================================
# Summary
# ============================================================
echo "=== Summary ===" | tee -a "$RESULTS"
printf "%-30s %10s %10s %10s %10s %8s\n" \
    "" "restore" "read" "TOTAL" "disk" "ratio" | tee -a "$RESULTS"

RATIO=$(echo "scale=2; $CACI_TOTAL / $BASELINE_TOTAL" | bc)
printf "%-30s %9dms %9dms %9dms %7dMB\n" \
    "ext4 (tar xf)" "$EXTRACT_MS" "$BASELINE_READ_MS" "$BASELINE_TOTAL" "$((BASELINE_STORE_KB / 1024))" | tee -a "$RESULTS"
printf "%-30s %9dms %9dms %9dms %7dMB  %sx\n" \
    "CACI (import+mount)" "$((IMPORT_MS + MOUNT_MS))" "$CACI_READ_MS" "$CACI_TOTAL" "$((CACI_STORE_KB / 1024))" "$RATIO" | tee -a "$RESULTS"

echo "" | tee -a "$RESULTS"
if [ "$CACI_TOTAL" -lt "$BASELINE_TOTAL" ]; then
    SAVINGS=$(( (BASELINE_TOTAL - CACI_TOTAL) * 100 / BASELINE_TOTAL ))
    echo "CACI wins by ${SAVINGS}% (${RATIO}x baseline)" | tee -a "$RESULTS"
else
    OVERHEAD=$(( (CACI_TOTAL - BASELINE_TOTAL) * 100 / BASELINE_TOTAL ))
    echo "ext4 wins by ${OVERHEAD}% (CACI is ${RATIO}x baseline)" | tee -a "$RESULTS"
fi

echo ""
echo "Full results: $RESULTS"
