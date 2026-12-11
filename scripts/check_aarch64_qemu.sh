#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Cross-compile the tests and the benchmark for AArch64 (or ARCH=riscv64) and run the tests under qemu-user.
#   scripts/check_aarch64_qemu.sh            # AArch64
#   ARCH=riscv64 scripts/check_aarch64_qemu.sh   # RISC-V
#
# What this DOES prove: the code builds warning-free and runs correctly as AArch64 machine code
# (the ISA of Apple silicon and most ARM servers): the ARM branches of the harness, the
# ldar/stlr code paths, the fork/shm tests, everything in the unit suite.
# What it does NOT prove: weak-memory correctness. QEMU emulating ARM on an x86 host executes the
# guest's loads/stores on a strongly ordered (TSO) host, so ARM reorderings are not exposed. The
# memory-ordering proof for ARM is scripts/check_litmus.sh (herd7 on the official ARMv8 model) plus
# scripts/check_codegen.sh (which instructions the compiler emits).
#
# Needs: g++-aarch64-linux-gnu qemu-user      (apt install g++-aarch64-linux-gnu qemu-user)
set -euo pipefail
cd "$(dirname "$0")/.." || exit 1
ARCH="${ARCH:-aarch64}"
CXXA="${CXXA:-${ARCH}-linux-gnu-g++}"
QEMU="qemu-${ARCH}"
if ! command -v "$CXXA" >/dev/null || ! command -v "$QEMU" >/dev/null; then
  echo "need $CXXA and $QEMU (apt install g++-${ARCH}-linux-gnu qemu-user)"; exit 2
fi
out="$(mktemp -d)"; trap 'rm -rf "$out"' EXIT
n="${1:-20000}"
flags=(-std=c++17 -O2 -Wall -Wextra -Wpedantic -Wno-psabi -static -Iinclude -Ibench -pthread)
for t in test_harness test_shm test_spsc; do "$CXXA" "${flags[@]}" "tests/$t.cpp" -o "$out/$t"; done
"$CXXA" "${flags[@]}" bench/bench.cpp -o "$out/spsc_bench"
echo "built for: $(file "$out/test_spsc" | cut -d, -f2)"
"$QEMU" "$out/test_harness"
"$QEMU" "$out/test_shm" "$n"
"$QEMU" "$out/test_spsc" "$n"
# one benchmark mode as a smoke test of the aarch64 harness paths (tiny sizes; emulated, so no numbers)
"$QEMU" "$out/spsc_bench" --force --mode batch --items 20000 --reps 1 | tail -8
echo "$ARCH (qemu) checks passed"
