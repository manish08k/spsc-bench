#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Build and run the full benchmark on a Linux box, pinned to two different physical cores,
# and save the output (with machine info) under results/ so you can paste it into the README.
#
#   scripts/run_pinned_linux.sh                 # everything
#   scripts/run_pinned_linux.sh --mode latency  # extra args go to spsc_bench
set -euo pipefail
cd "$(dirname "$0")/.."

[[ "$(uname -s)" == "Linux" ]] || { echo "Linux only (needs pthread_setaffinity_np)"; exit 1; }

# Optional comparison queue; falls back silently if offline.
cmake -S . -B build -DSPSC_FETCH_MOODYCAMEL=ON >/dev/null 2>&1 || cmake -S . -B build >/dev/null
cmake --build build -j"$(nproc)" --target spsc_bench >/dev/null

gov=/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor
if [[ -r $gov && "$(cat $gov)" != "performance" ]]; then
  echo "NOTE: CPU governor is '$(cat $gov)'. For stable numbers:  sudo cpupower frequency-set -g performance"
fi
smt=/sys/devices/system/cpu/smt/control
[[ -r $smt ]] && echo "SMT: $(cat $smt) (the benchmark avoids SMT siblings automatically)"

mkdir -p results
out="results/$(hostname)-$(date +%Y%m%d-%H%M%S).txt"
{
  echo "# $(date -u +%FT%TZ)   kernel $(uname -r)"
  lscpu | grep -E 'Model name|Socket|Core\(s\)|Thread|L1d|L2|L3|NUMA node\(s\)' || true
  echo
  ./build/spsc_bench "$@"
} 2>&1 | tee "$out"
echo; echo "saved: $out"
