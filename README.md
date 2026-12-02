# Lock-free SPSC Queue + Benchmark Suite

A bounded wait-free single-producer/single-consumer ring buffer (C++17, header-only),
a `std::mutex` baseline, a `boost::lockfree::spsc_queue` baseline, and a benchmark
harness that pins producer and consumer to separate physical cores.

```
include/spsc/spsc_queue.hpp   the queue (Layout = Packed | Padded | PaddedCached)
bench/queues.hpp              MutexQueue + BoostQueue adapters (same try_push/try_pop API)
bench/harness.hpp             pinning, SMT-aware core picking, stats, timers
bench/bench.cpp               throughput / ping-pong / one-way latency / false-sharing
tests/test_spsc.cpp           unit + two-thread stress tests (run under TSan)
```

## Build & run

```bash
sudo apt install libboost-dev cmake      # Boost is optional (auto-detected)
cmake -S . -B build && cmake --build build -j
./build/spsc_bench                       # everything
./build/spsc_bench --mode falsesharing   # just the padding experiment
./build/spsc_bench --mode latency --hist # latency tables + log2 histograms
./build/spsc_bench --cpu-a 2 --cpu-b 3   # choose cores explicitly

# correctness under ThreadSanitizer
cmake -S . -B build-tsan -DSPSC_TSAN=ON && cmake --build build-tsan --target spsc_tests
./build-tsan/spsc_tests
```

For clean numbers: performance governor, `isolcpus=`/`taskset` away from noisy cores,
SMT siblings avoided (the harness does this automatically), single NUMA node, and
nothing else running. The benchmark **refuses to run with fewer than 2 CPUs** (spinning
threads on one CPU only measure scheduler time slices) unless you pass `--force`.

## Design

**Indices.** `head_` (consumer-written) and `tail_` (producer-written) are free-running
`size_t` counters. `full ⇔ tail - head == Capacity`, `empty ⇔ head == tail`. No sacrificed
slot, and counter wrap-around is harmless (modular unsigned arithmetic). Capacity is a
power of two so indexing is `i & mask`.

**Memory ordering.** Exactly two release/acquire pairs and nothing stronger:

| Step | Operation | Order | Why |
|---|---|---|---|
| producer reads own `tail_` | load | `relaxed` | sole writer |
| producer checks space | load `head_` | `acquire` | pairs with consumer's release; guarantees the consumer is *done reading* the slot before we overwrite it |
| producer publishes | store `tail_` | `release` | makes the slot write visible before the new tail is |
| consumer reads own `head_` | load | `relaxed` | sole writer |
| consumer checks data | load `tail_` | `acquire` | pairs with producer's release; slot contents are visible |
| consumer frees slot | store `head_` | `release` | slot read happens-before the producer reuses it |

No `seq_cst`, no RMW (`fetch_add`/CAS) anywhere: on x86 this compiles to plain `mov`s,
on ARM to `ldar`/`stlr`. The test suite proves it is *necessary*: downgrading the
`tail_` store to `relaxed` makes ThreadSanitizer report a data race immediately.

**Cache layout** (the interesting part):

```
line 0: head_ | tail_cache_      <- consumer writes head_, privately caches tail
line 1: tail_ | head_cache_      <- producer writes tail_, privately caches head
line 2+: slots
```

* `Packed` puts `head_` and `tail_` in the same line: every push invalidates the
  consumer's copy of the line and vice-versa even though they touch different words
  (**false sharing**). Line ping-pongs on every operation.
* `Padded` gives each index its own line. Each *real* handoff still costs a coherence
  transfer, but the unrelated one is gone.
* `PaddedCached` additionally keeps a private copy of the other side's index. The producer
  only re-reads `head_` when its cached view says "full"; the consumer only re-reads `tail_`
  when its cached view says "empty". Under load that turns one cross-core read per
  operation into roughly one per *batch*.

## What the benchmarks measure

| Benchmark | Method | Notes |
|---|---|---|
| Throughput | 10M `uint64` items, order/loss/dup verified by consumer, median of 7 runs after a warm-up | spin-wait with `PAUSE` |
| Ping-pong | pinger → queue A → ponger → queue B → pinger; reports RTT/2 | no cross-core clock assumption; includes ~½ timer overhead |
| One-way | producer stamps `now_ns()` into the payload, consumer subtracts at pop; producer **paced** (default 2 µs gap) | pacing keeps the queue ~empty so you measure hand-off, not queueing delay; relies on a synchronised monotonic clock (true with invariant TSC) |
| False sharing | same queue, three layouts | prints head→tail distance in bytes as proof of layout |

Latency output: p50 / p90 / p99 / p99.9 / p99.99 / max / mean, plus optional log2 histograms (`--hist`).
Timer floor (cost of two `now_ns()` calls) is printed in the header; it is a floor under every latency number.

## Interview talking points

* **Why acquire/release and not seq_cst?** SPSC has no multi-variable total-order requirement; each index has one writer, and the only inter-thread edges are "slot data → index". Two pairs suffice.
* **Why is the mutex queue slow?** Not just lock cost: the lock word and the data bounce between cores on every operation, and the producer and consumer contend for the *same* line. A futex-based blocking version would add syscalls and scheduler latency on top (this baseline is deliberately the most favourable one: spin + `try_*`).
* **Why cache the opposite index?** It removes a coherence miss from the hot path. Cost: slightly stale view, which only ever errs on the safe side (it may say "full/empty" too late to refresh, never too early to be wrong, and a refresh happens before any false report).
* **What would you change on Apple silicon?** `kCacheLine = 128`.
* **Where does this design stop?** One producer and one consumer only; for MPSC/MPMC you need CAS or per-slot sequence numbers (Vyukov).
* **Tail latency source** (p99.99+): preemption, interrupts, SMIs, frequency changes — not the queue. Isolate cores to see the queue's true tail.

## Verification status

* Tests pass under ThreadSanitizer (all three layouts, 64-byte payload torn-read check, non-trivial/move-only types, lifetime accounting, wrap-around).
* Mutation check: weakening the producer's release store is detected by TSan.
* Compiles warning-free with `-Wall -Wextra -Wpedantic` on GCC 13 (with and without Boost).
* **Performance numbers are not included here** because the development sandbox had a single vCPU, so no meaningful cross-core measurement was possible. Run `./build/spsc_bench` on your own multi-core machine; expect the ordering mutex ≪ boost ≲ ours, and Packed ≪ Padded ≤ Padded+cached, with the size of each gap depending on your CPU and topology. Paste your own table into this README.
