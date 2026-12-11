#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Exhaustively check the memory-ordering protocol of the queues with herd7 (herdtools7), against the
# official ARMv8 (AArch64), x86-TSO and C++11 (RC11) axiomatic memory models.
#
# Each litmus test in litmus/ has an "(* EXPECT: Never|Sometimes *)" line:
#   Never      the correct protocol: the forbidden outcome (stale slot / lost wakeup) cannot happen
#   Sometimes  an ABLATION (one ordering weakened): the bad outcome IS reachable, i.e. that
#              ordering is necessary on that architecture
# herd7 explores every execution the model allows, so unlike a stress test or TSan this covers weak
# hardware (ARM) that the machine you run on may not exhibit.
#
#   scripts/check_litmus.sh                 # needs herd7 in PATH, or HERD7=/path/to/herd7
#   HERD7=... HERD_LIBDIR=.../herd/libdir scripts/check_litmus.sh
# Install herd7: `opam install herdtools7`, or build https://github.com/herd/herdtools7 (see README).
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
HERD7="${HERD7:-herd7}"
command -v "$HERD7" >/dev/null 2>&1 || [[ -x "$HERD7" ]] || {
  echo "herd7 not found. Install: opam install herdtools7   (or build github.com/herd/herdtools7)"; exit 2; }
libdir=()
[[ -n "${HERD_LIBDIR:-}" ]] && libdir=(-set-libdir "$HERD_LIBDIR")

fail=0; n=0
printf "%-9s %-26s %-10s %-10s %s\n" "arch" "test" "expected" "herd7" ""
while IFS= read -r f; do
  n=$((n+1))
  arch="$(basename "$(dirname "$f")")"
  name="$(basename "$f" .litmus)"
  want="$(sed -n 's/.*EXPECT: *\([A-Za-z]*\).*/\1/p' "$f" | head -1)"
  model=()
  [[ "$arch" == "c11" ]] && model=(-model rc11.cat)
  out="$("$HERD7" "${libdir[@]}" "${model[@]}" "$f" 2>&1)"
  got="$(sed -n 's/^Observation [^ ]* \([A-Za-z]*\) .*/\1/p' <<<"$out" | head -1)"
  if [[ -z "$got" ]]; then
    printf "%-9s %-26s %-10s %-10s %s\n" "$arch" "$name" "$want" "ERROR" "<-- herd7 failed:"
    # shellcheck disable=SC2001
    sed 's/^/        /' <<<"$out" | head -5; fail=$((fail+1)); continue
  fi
  if [[ "$got" == "$want" ]]; then ok="ok"; else ok="MISMATCH"; fail=$((fail+1)); fi
  printf "%-9s %-26s %-10s %-10s %s\n" "$arch" "$name" "$want" "$got" "$ok"
done < <(find litmus -name '*.litmus' | sort)
echo; echo "litmus tests: $n   failures: $fail"
[[ $fail -eq 0 ]]
