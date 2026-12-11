#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Verify, from the actual compiler output, that the SPSC/ByteRing hot paths use only the cheap
# instructions the design claims:
#   x86-64   plain MOVs: no LOCK-prefixed op, no MFENCE, no XCHG   (SPSC + ByteRing)
#   AArch64  LDAR / STLR acquire/release, no DMB barrier, no LL/SC loop, no atomic helper call (SPSC + ByteRing)
#   RISC-V   fence rw,w ; sd (release) and ld ; fence r,rw (acquire), no lr/sc/amo
#   POWER    lwsync (release) and cmp ; bne- ; isync (acquire), no heavyweight sync, no lwarx/stwcx
# and, for contrast, that the MPMC queue DOES use an atomic RMW (lock cmpxchg / casal|ldaxr+stlxr).
# Foreign architectures are checked when the cross compiler is installed (g++-aarch64-linux-gnu,
# g++-riscv64-linux-gnu, g++-powerpc64le-linux-gnu); each section is skipped with a note otherwise.
# These are exactly the instruction sequences the litmus tests in litmus/ model.
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
fail=0
body() {  # body <asm file> <symbol>: print the assembly of one function
  awk -v s="$2" '$0 ~ "^"s":" {on=1} on {print} on && $0 ~ "\\.size[[:space:]]+"s"," {exit}' "$1"
}
check() {  # check <label> <asm> <symbol> <forbidden regex> [required regex]
  local label="$1" asm="$2" sym="$3" bad="$4" need="${5:-}" b
  b="$(body "$asm" "$sym")"
  if [[ -z "$b" ]]; then printf "  %-30s MISSING symbol\n" "$label"; fail=$((fail+1)); return; fi
  local why=""
  grep -Eiq "$bad" <<<"$b" && why="contains forbidden: $(grep -Eio "$bad" <<<"$b" | sort -u | tr '\n' ' ')"
  [[ -n "$need" ]] && ! grep -Eiq "$need" <<<"$b" && why="$why missing required /$need/"
  if [[ -z "$why" ]]; then printf "  %-30s ok\n" "$label"; else printf "  %-30s FAIL  %s\n" "$label" "$why"; fail=$((fail+1)); fi
}
tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' EXIT

echo "== x86-64 ($(${CXX:-g++} --version | head -1)) =="
${CXX:-g++} -std=c++17 -O2 -Iinclude -S tools/codegen_probe.cpp -o "$tmp/x86.s" || exit 1
for s in probe_spsc_push probe_spsc_pop probe_ring_write probe_ring_poll; do
  check "$s: no lock/mfence/xchg" "$tmp/x86.s" "$s" '\block\b|mfence|xchg'
done
check "probe_mpmc_push: has lock cmpxchg" "$tmp/x86.s" probe_mpmc_push 'NOPE_NEVER_MATCHES' 'lock[[:space:]]+cmpxchg'

if command -v aarch64-linux-gnu-g++ >/dev/null 2>&1; then
  echo "== AArch64 ($(aarch64-linux-gnu-g++ --version | head -1)) =="
  aarch64-linux-gnu-g++ -std=c++17 -O2 -march=armv8-a -Iinclude -S tools/codegen_probe.cpp -o "$tmp/a64.s" || exit 1
  for s in probe_spsc_push probe_spsc_pop probe_ring_write probe_ring_poll; do
    check "$s: no dmb / LL-SC" "$tmp/a64.s" "$s" '\bdmb\b|ldxr|ldaxr|stxr|stlxr|\bcas|__aarch64_'
  done
  check "probe_spsc_push: uses stlr (release)" "$tmp/a64.s" probe_spsc_push 'NOPE_NEVER_MATCHES' '\bstlr'
  check "probe_spsc_pop: uses stlr (release)"  "$tmp/a64.s" probe_spsc_pop  'NOPE_NEVER_MATCHES' '\bstlr'
  check "probe_spsc_pop: uses ldar (acquire)"  "$tmp/a64.s" probe_spsc_pop  'NOPE_NEVER_MATCHES' '\bldar'
  check "probe_spsc_push: uses ldar (acquire)" "$tmp/a64.s" probe_spsc_push 'NOPE_NEVER_MATCHES' '\bldar'
  # GCC emits the CAS as an outline-atomics helper call (bl __aarch64_cas8_*), clang as cas/ldaxr+stlxr
  check "probe_mpmc_push: has atomic RMW" "$tmp/a64.s" probe_mpmc_push 'NOPE_NEVER_MATCHES' 'ldaxr|ldxr|\bcas|__aarch64_cas'
else
  echo "== AArch64: skipped (install g++-aarch64-linux-gnu) =="
fi
if command -v riscv64-linux-gnu-g++ >/dev/null 2>&1; then
  echo "== RISC-V ($(riscv64-linux-gnu-g++ --version | head -1)) =="
  riscv64-linux-gnu-g++ -std=c++17 -O2 -Iinclude -S tools/codegen_probe.cpp -o "$tmp/rv.s" || exit 1
  for s in probe_spsc_push probe_spsc_pop probe_ring_write probe_ring_poll; do
    check "$s: no lr/sc/amo" "$tmp/rv.s" "$s" '\blr\.|\bsc\.|\bamo'
  done
  for s in probe_spsc_push probe_spsc_pop; do   # release = fence rw,w ; sd   acquire = ld ; fence r,rw
    check "$s: release fence rw,w" "$tmp/rv.s" "$s" 'NOPE_NEVER_MATCHES' 'fence[[:space:]]+rw,w'
    check "$s: acquire fence r,rw" "$tmp/rv.s" "$s" 'NOPE_NEVER_MATCHES' 'fence[[:space:]]+r,rw'
  done
  check "probe_mpmc_push: has atomic RMW" "$tmp/rv.s" probe_mpmc_push 'NOPE_NEVER_MATCHES' '\blr\.|\bsc\.|\bamo'
else
  echo "== RISC-V: skipped (install g++-riscv64-linux-gnu) =="
fi

if command -v powerpc64le-linux-gnu-g++ >/dev/null 2>&1; then
  echo "== POWER ($(powerpc64le-linux-gnu-g++ --version | head -1)) =="
  powerpc64le-linux-gnu-g++ -std=c++17 -O2 -Iinclude -S tools/codegen_probe.cpp -o "$tmp/ppc.s" || exit 1
  for s in probe_spsc_push probe_spsc_pop probe_ring_write probe_ring_poll; do   # no heavyweight sync, no LL/SC
    check "$s: no sync / lwarx/stwcx" "$tmp/ppc.s" "$s" '\bsync\b|lwarx|ldarx|stwcx|stdcx'
  done
  for s in probe_spsc_push probe_spsc_pop; do   # release = lwsync ; st   acquire = ld ; cmp ; bne- ; isync
    check "$s: release lwsync" "$tmp/ppc.s" "$s" 'NOPE_NEVER_MATCHES' '\blwsync\b'
    check "$s: acquire isync" "$tmp/ppc.s" "$s" 'NOPE_NEVER_MATCHES' '\bisync\b'
  done
  check "probe_mpmc_push: has atomic RMW" "$tmp/ppc.s" probe_mpmc_push 'NOPE_NEVER_MATCHES' 'ldarx|lwarx'
else
  echo "== POWER: skipped (install g++-powerpc64le-linux-gnu) =="
fi
echo; [[ $fail -eq 0 ]] && echo "codegen checks: all passed" || echo "codegen checks: $fail FAILED"
[[ $fail -eq 0 ]]
