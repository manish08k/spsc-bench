#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Mutation testing: change ONE thing at a time in a COPY of the headers, build the tests, and require
# them to FAIL ("kill the mutant"). A surviving mutant is a bug the test-suite cannot see.
#
# Three kinds of mutant, three kinds of detector:
#   ordering  an atomic weakened (release->relaxed, acquire->relaxed)   -> TSan unit tests
#   logic     off-by-one / skipped refresh / wrong wrap arithmetic      -> differential model test
#   memsafe   an out-of-bounds index                                    -> ASan+UBSan unit tests
# Detectors run in that order (unit tests under the mutant's sanitizer first, then the differential test),
# and the result names the one that killed it.
#
#   scripts/mutation_test.sh              # all mutants (~20 min)
#   scripts/mutation_test.sh spsc:        # only mutants whose label contains "spsc:"
#   MUTANT_TIMEOUT=120 scripts/mutation_test.sh
#
# Needs g++/clang++ with ThreadSanitizer and AddressSanitizer. Exit status 1 if any mutant survives.
# Not covered (documented): BlockingSpsc's seq_cst fences, which TSan cannot model (see litmus/).
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
CXX="${CXX:-g++}"
filter="${1:-}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
N=20000
TO="${MUTANT_TIMEOUT:-60}"

# label | header | sed expression (applied to the copy) | sanitizer for the unit tests (default thread)
mutants=(
 # ---- ordering mutants (TSan) --------------------------------------------------------------
 "spsc: producer publish tail_ release->relaxed|spsc_queue.hpp|s/tail_.store(t + 1, std::memory_order_release)/tail_.store(t + 1, std::memory_order_relaxed)/"
 "spsc: bulk publish tail_ release->relaxed|spsc_queue.hpp|s/tail_.store(t + k, std::memory_order_release)/tail_.store(t + k, std::memory_order_relaxed)/"
 "spsc: consumer free head_ release->relaxed|spsc_queue.hpp|s/head_.store(h + 1, std::memory_order_release)/head_.store(h + 1, std::memory_order_relaxed)/"
 "spsc: producer reads head_ acquire->relaxed|spsc_queue.hpp|s/head_.load(std::memory_order_acquire)/head_.load(std::memory_order_relaxed)/g"
 "spsc: consumer reads tail_ acquire->relaxed|spsc_queue.hpp|s/tail_.load(std::memory_order_acquire)/tail_.load(std::memory_order_relaxed)/g"
 "mpmc: publish seq release->relaxed|mpmc_queue.hpp|s/c->seq.store(pos + 1, std::memory_order_release)/c->seq.store(pos + 1, std::memory_order_relaxed)/"
 "mpmc: free-slot seq release->relaxed|mpmc_queue.hpp|s/c->seq.store(pos + Capacity, std::memory_order_release)/c->seq.store(pos + Capacity, std::memory_order_relaxed)/"
 "mpmc: seq acquire->relaxed|mpmc_queue.hpp|s/c->seq.load(std::memory_order_acquire)/c->seq.load(std::memory_order_relaxed)/g"
 "byte_ring: commit tail_ release->relaxed|byte_ring.hpp|s/tail_.store(pending_tail_, std::memory_order_release)/tail_.store(pending_tail_, std::memory_order_relaxed)/"
 "byte_ring: poll head_ release->relaxed|byte_ring.hpp|s/head_.store(h, std::memory_order_release)/head_.store(h, std::memory_order_relaxed)/"
 "byte_ring: wrap room ignores padding|byte_ring.hpp|s/const std::size_t need = wrap ? to_end + rec : rec;/const std::size_t need = rec;/"
 "mpsc_fanin: all producers share ring 0|mpsc_fanin.hpp|s/return Producer{&rings_\[i\]};/return Producer{\&rings_[0]};/"
 # ---- logic mutants (differential model test) ----------------------------------------------
 "logic spsc: cached full check allows overfill|spsc_queue.hpp|s/if (t - head_cache_ < Capacity) return false;/if (t - head_cache_ <= Capacity) return false;/"
 "logic spsc: bulk push overfills by one|spsc_queue.hpp|s/std::min(n, free_slots(t, n))/std::min(n, free_slots(t, n) + 1)/"
 "logic spsc: bulk pop over-reads by one|spsc_queue.hpp|s/std::min(n, available(h, n))/std::min(n, available(h, n) + 1)/"
 "logic spsc: stale tail cache never refreshed|spsc_queue.hpp|s/tail_cache_ = tail_.load(std::memory_order_acquire);/(void)0;/g"
 "logic byte_ring: wraps when record exactly fits|byte_ring.hpp|s/const bool wrap = rec > to_end;/const bool wrap = rec >= to_end;/"
 "logic byte_ring: padding delivered as a message|byte_ring.hpp|s/if (type != kPadding) {/if (type != 0) {/"
 "logic byte_ring: commit publishes 8 bytes too far|byte_ring.hpp|s/pending_tail_ = t + rec;/pending_tail_ = t + rec + 8;/"
 "logic mpsc_fanin: scan skips the last ring|mpsc_fanin.hpp|s/tried < n; ++tried/tried + 1 < n; ++tried/"
 "logic mpmc: wrong lap stamp on free|mpmc_queue.hpp|s/c->seq.store(pos + Capacity, std::memory_order_release)/c->seq.store(pos + Capacity - 1, std::memory_order_release)/"
 # ---- the example application (examples/async_logger.hpp), detector = tests/test_logger.cpp -------
 "logger: drops are not counted|examples/async_logger.hpp|s/s->dropped.fetch_add(1, std::memory_order_relaxed);/(void)0;/"
 "logger: message length not clamped|examples/async_logger.hpp|s/std::min(static_cast<std::size_t>(n), max_message_bytes())/static_cast<std::size_t>(n)/|address"
 "logger: slot publish release->relaxed|examples/async_logger.hpp|s/slots_\[i\].store(s, std::memory_order_release);/slots_[i].store(s, std::memory_order_relaxed);/"
 "logger: every thread gets slot 0|examples/async_logger.hpp|s/const std::size_t i = next_slot_.fetch_add(1, std::memory_order_acq_rel);/const std::size_t i = 0 * next_slot_.fetch_add(1, std::memory_order_acq_rel);/"
 "logger: backend quits on stop without draining|examples/async_logger.hpp|s/const bool stopping = stop_.load(std::memory_order_acquire);/const bool stopping = stop_.load(std::memory_order_acquire); if (stopping) break;/"
 # ---- memory-safety mutants (ASan + UBSan) -------------------------------------------------
 "memsafe byte_ring: never wraps (writes past the end)|byte_ring.hpp|s/const bool wrap = rec > to_end;/const bool wrap = false;/|address"
 "memsafe spsc: slot index not masked to capacity|spsc_queue.hpp|s/(i \& kMask) \* sizeof(T)/(i \& (2 * kMask + 1)) * sizeof(T)/|address"
 "memsafe mpmc: cell index mask too wide|mpmc_queue.hpp|s/cells_\[pos \& kMask\]/cells_[pos \& (2 * kMask + 1)]/g|address"
)

killed=0; survived=0; total=0; only_diff=0; only_unit=0; both=0
printf "%-58s %-26s %-26s\n" "mutant" "unit tests" "differential model test"
for m in "${mutants[@]}"; do
  IFS='|' read -r label header expr san <<<"$m"
  san="${san:-thread}"
  [[ -n "$filter" && "$label" != *"$filter"* ]] && continue
  total=$((total+1))
  rm -rf "$work/inc" "$work/exinc"; mkdir -p "$work/inc" "$work/exinc"; cp -r include/spsc "$work/inc/spsc"
  extra=()
  if [[ "$header" == examples/* ]]; then   # a mutant in the example application: its own test binary, no model test
    src=tests/test_logger.cpp; orig="$header"; cp "$header" "$work/exinc/"; target="$work/exinc/$(basename "$header")"
    extra=(-I"$work/exinc")
  else
    src=tests/test_spsc.cpp; orig="include/spsc/$header"; target="$work/inc/spsc/$header"
  fi
  sed -i "$expr" "$target"
  if cmp -s "$orig" "$target"; then
    printf "%-58s %s\n" "$label" "INVALID (sed did not change the file)"; survived=$((survived+1)); continue
  fi
  fsan="$san"; [[ "$san" == "address" ]] && fsan="address,undefined"
  unit="survived"; diffr="survived"
  # --- detector 1: unit tests under the mutant's sanitizer (tests/ holds no stray headers, so -I picks the copy)
  if ! $CXX -std=c++17 -O1 -g -fsanitize="$fsan" -fno-sanitize-recover=undefined "${extra[@]}" -I"$work/inc" "$src" -o "$work/t" -pthread -lrt 2>"$work/build.log"; then
    printf "%-58s %s\n" "$label" "BUILD ERROR (mutant not valid C++)"; survived=$((survived+1)); continue
  fi
  timeout "$TO" "$work/t" $N >"$work/run.log" 2>&1; rc=$?   # a hang on corrupted state counts as a kill
  if [[ $rc -ne 0 ]] || grep -qE "ThreadSanitizer: data race|AddressSanitizer|runtime error" "$work/run.log"; then
    case "$san" in thread) unit="KILLED (TSan)";; *) unit="KILLED (ASan/UBSan)";; esac
    grep -q "CHECK failed" "$work/run.log" && unit="KILLED (assertion)"
    # a timeout only means "hang" if no sanitizer reported anything first
    if [[ $rc -eq 124 ]] && ! grep -qE "ThreadSanitizer: data race|AddressSanitizer|runtime error" "$work/run.log"; then unit="KILLED (hang)"; fi
  fi
  # --- detector 2: single-threaded differential model test (ASan+UBSan)
  if [[ "$header" == examples/* ]]; then
    diffr="n/a"
  elif $CXX -std=c++17 -O1 -g -fsanitize=address,undefined -fno-sanitize-recover=undefined -I"$work/inc" tests/fuzz_queues.cpp -o "$work/d" 2>"$work/build2.log"; then
    timeout "$TO" "$work/d" --iters 600 >"$work/drun.log" 2>&1; drc=$?
    if [[ $drc -ne 0 ]]; then
      diffr="KILLED (model mismatch)"
      grep -qE "AddressSanitizer|runtime error" "$work/drun.log" && diffr="KILLED (ASan/UBSan)"
      if [[ $drc -eq 124 ]] && ! grep -qE "AddressSanitizer|runtime error" "$work/drun.log"; then diffr="KILLED (hang)"; fi
    fi
  fi
  printf "%-58s %-26s %-26s" "$label" "$unit" "$diffr"
  if [[ "$unit" != survived || ( "$diffr" != survived && "$diffr" != "n/a" ) ]]; then
    killed=$((killed+1))
    if [[ "$diffr" == "n/a" ]]; then only_unit=$((only_unit+1)); echo "  <- (example app: its test only)"
    elif [[ "$unit" != survived && "$diffr" != survived ]]; then both=$((both+1)); echo
    elif [[ "$diffr" != survived ]]; then only_diff=$((only_diff+1)); echo "  <- only the model test"
    else only_unit=$((only_unit+1)); echo "  <- only the unit tests"; fi
  else
    survived=$((survived+1)); echo "  <-- SURVIVED: no detector noticed this change"
  fi
done
echo; echo "mutants: $total   killed: $killed (both detectors: $both, only unit tests: $only_unit, only model test: $only_diff)   survived/invalid: $survived"
[[ $survived -eq 0 ]]
