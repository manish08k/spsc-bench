#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Show the false-sharing effect in hardware counters: run each memory layout as its OWN process
# under `perf stat`, so the counters are not mixed. Linux + perf only.
#
#   scripts/perf_stat.sh
#   PERF=/usr/lib/linux-tools-6.8.0-151/perf scripts/perf_stat.sh   # if the `perf` wrapper mismatches your kernel
#   BENCH_ARGS="--force --items 200000 --reps 1" scripts/perf_stat.sh   # extra spsc_bench flags
#   perf c2c record -- ./build/spsc_bench --mode falsesharing --layout packed --reps 1   # then: perf c2c report
#
# Hardware counters (cycles, cache misses) need a PMU: they are typically NOT available in VMs/containers.
# In that case the script says so and falls back to software events (task-clock, context switches...),
# which do NOT show false sharing; use bare metal or a VM with PMU passthrough for that.
set -euo pipefail
cd "$(dirname "$0")/.." || exit 1
PERF="${PERF:-perf}"
command -v "$PERF" >/dev/null 2>&1 || { echo "perf not found (apt install linux-tools-generic); set PERF=/path/to/perf"; exit 1; }
[[ -x build/spsc_bench ]] || { cmake -S . -B build >/dev/null && cmake --build build -j --target spsc_bench >/dev/null; }

hw="cycles,instructions,cache-references,cache-misses,L1-dcache-load-misses"
sw="task-clock,context-switches,cpu-migrations,page-faults"
if "$PERF" stat -e cycles -- true 2>&1 | grep -q "not supported\|not counted"; then
  echo "NOTE: hardware counters are not available here (VM / no PMU / perf_event_paranoid)."
  echo "      Using software events only; these will NOT show the false-sharing effect."
  events="$sw"
else
  events="$hw"
fi

# shellcheck disable=SC2086  # BENCH_ARGS is intentionally word-split
for layout in packed padded cached; do
  echo "================ layout: $layout ================"
  tmp="$(mktemp)"
  "$PERF" stat -x, -e "$events" -o "$tmp" -- ./build/spsc_bench --mode falsesharing --layout "$layout" --reps 3 ${BENCH_ARGS:-} \
    | grep -E '^  (packed|padded)' || true
  # -x, = machine-readable CSV: value,unit,event,...
  awk -F, 'NF>=3 && $1 !~ /^#/ { printf "  %-28s %s\n", $3, $1 }' "$tmp"
  rm -f "$tmp"
done
