# Lock-free SPSC Queue + Benchmark Suite

## What is this? (in plain words)

When two parts of a program run at the same time (two **threads**), they often have to hand data to each other, e.g.
one thread reads network packets and another processes them. The usual safe way is a **queue protected by a lock**:
only one thread may touch it at a time, so the other one waits. Locks are simple, but waiting is slow and makes timing
unpredictable. A **lock-free queue** lets both threads work at the same moment with no waiting, using special CPU
instructions called *atomics*. It is much faster, but very easy to get subtly wrong (bugs that show up once in a million
runs, or only on some processors). This project is a set of such queues in C++, **plus the tools that check they are
correct** (race detectors, memory-safety checkers, fuzzing, an exhaustive memory-model checker) and **benchmarks**.

**Which one do I use?**

| You have | Use |
|---|---|
| 1 thread sending, 1 receiving, fixed-size items | `SpscQueue` |
| the same, but messages of different lengths | `ByteRing` |
| many senders, 1 receiver | `FanInMpsc` |
| many senders and many receivers | `MpmcQueue` |
| the receiver should sleep instead of spinning when idle | `BlockingSpsc` wrapper |
| two separate programs (processes) | any of the above placed in shared memory with `ShmRegion` |
| a ready-made use: write log lines without slowing your program | `examples/async_logger.hpp` |

(*SPSC* = single producer, single consumer; *MPSC* = many producers, one consumer; *MPMC* = many and many.)

```cpp
#include "spsc/spsc_queue.hpp"
auto q = std::make_unique<spsc::SpscQueue<int, 1024>>();  // capacity must be a power of two
q->try_push(42);                                           // on the producer thread: false if full
int v; if (q->try_pop(v)) { /* on the consumer thread: v == 42 */ }
```

The rest of this file is the detailed, technical documentation.

A family of lock-free queues in header-only C++17, plus a benchmark harness that pins threads to
separate physical cores:

| Component | What it is |
|---|---|
| `SpscQueue<T,N,Layout>` | bounded wait-free single-producer/single-consumer ring; bulk + zero-copy API; selectable memory layout for the false-sharing experiment |
| `ByteRing<Bytes>` | SPSC ring for **variable-length messages** (Aeron-style records, claim/commit + in-place poll) |
| `BlockingSpsc<Q>` | hybrid wait: spin, then yield, then condvar sleep, with `close()` |
| `MpmcQueue<T,N>` | bounded MPMC (Vyukov per-slot sequence numbers) |
| `FanInMpsc<T,P,N>` | multi-producer / single-consumer from **one SPSC ring per producer**: no CAS, no shared producer cache line |
| `ShmRegion` + `construct_in_shm` | put `SpscQueue` / `ByteRing` in POSIX shared memory for **inter-process** messaging |
| `AsyncLogger` (`examples/`) | a complete application: per-thread `ByteRing`s + one backend thread, so `log()` never takes a lock or does I/O |
| `spsc_bench` | throughput, latency, false sharing, batch, payload, idle, mpmc, varlen, shm; CIs, CO-correct latency, percentile-curve export |

```
include/spsc/spsc_queue.hpp     SpscQueue
include/spsc/byte_ring.hpp      ByteRing (variable-length messages)
include/spsc/blocking_spsc.hpp  BlockingSpsc
include/spsc/mpmc_queue.hpp     MpmcQueue
include/spsc/mpsc_fanin.hpp     FanInMpsc (per-producer rings)
include/spsc/shm.hpp            ShmRegion, construct_in_shm, attach_in_shm
bench/bench.cpp                 the benchmark driver
bench/harness.hpp               pinning, SMT-aware core picking, TSC clock, stats, CSV
bench/queues.hpp                mutex / boost / moodycamel adapters
tests/test_spsc.cpp             unit + stress tests (TSan-clean)
tests/test_shm.cpp              cross-process tests (fork; child re-attaches by name)
tests/test_harness.cpp          tests of the benchmark's own statistics/parsing code
tests/fuzz_queues.cpp           differential model test (ctest) AND libFuzzer target, one implementation
tests/fuzz_corpus/              seed inputs for the fuzzer
LICENSE                         MIT (replace the copyright-holder placeholder)
CHANGELOG.md                     release notes
examples/async_logger.hpp       example application: asynchronous logger built on ByteRing
examples/logger_demo.cpp        what a log() call costs the app thread: async vs mutex+fprintf
examples/consumer/              external project using the INSTALLED package via find_package(spsc)
cmake/spscConfig.cmake.in       package config template (install + find_package support)
tests/test_logger.cpp           logger tests (TSan / ASan clean)
scripts/check_install.sh        install to a temp prefix, build + run the consumer, check version rules
scripts/run_pinned_linux.sh     build + run on Linux, save results/<host>-<date>.txt
scripts/perf_stat.sh            hardware counters per layout (perf stat; falls back to software events)
scripts/mutation_test.sh        29 mutants (ordering / logic / memory-safety / example app), 2 detectors each; all must be killed
scripts/coverage.sh             line + branch coverage of the headers (gcov + gcovr), optional minimum
scripts/check_litmus.sh         herd7: exhaustive ARMv8 / x86-TSO / C++11 checks of the ordering protocol
scripts/check_codegen.sh        which instructions the hot paths compile to (x86-64, AArch64)
scripts/check_aarch64_qemu.sh   cross-build + run the unit tests as AArch64 code under QEMU
litmus/                         the litmus tests (see litmus/README.md)
tools/codegen_probe.cpp         non-inlined entry points for check_codegen.sh
scripts/plot_latency.py         HdrHistogram-style percentile plot from --csv output
.github/workflows/ci.yml        gcc + clang on Linux, clang on macOS; TSan tests; bench smoke
```

## Build & run

```bash
cmake -S . -B build && cmake --build build -j      # needs cmake; Boost optional (auto-detected)
./build/spsc_bench                                  # everything (takes a few minutes)
./build/spsc_bench --mode falsesharing              # the padding experiment
./build/spsc_bench --mode batch | payload | idle | mpmc | mpsc | varlen | shm
./build/spsc_bench --mode latency --hist            # percentile tables + histograms
./build/spsc_bench --mode latency --csv out/        # + percentile curves for plotting
scripts/plot_latency.py out --kind oneway           # -> out/oneway.png  (needs matplotlib)
scripts/mutation_test.sh                            # 29 mutants, ~20 min; exit 1 if any survives
cmake -S . -B build-asan -DSPSC_ASAN=ON && cmake --build build-asan -j && ctest --test-dir build-asan   # ASan+UBSan
cmake -S . -B build-fuzz -DSPSC_FUZZ=ON -DCMAKE_CXX_COMPILER=clang++ && cmake --build build-fuzz --target spsc_fuzz
./build-fuzz/spsc_fuzz tests/fuzz_corpus -max_total_time=60   # coverage-guided fuzzing (replay a crash: spsc_diff_tests crash-file)
scripts/coverage.sh                                 # needs gcovr; MIN_LINE_COVERAGE=95 to enforce a floor
scripts/check_install.sh                            # install + build an external project with find_package(spsc)
./build/spsc_logger_demo --threads 4 --msgs 100000  # async-logger demo (best on a machine with >= 5 cores)
scripts/check_litmus.sh                             # needs herd7 (see litmus/README.md)
scripts/check_codegen.sh                            # x86-64; + AArch64 if g++-aarch64-linux-gnu is installed
scripts/check_aarch64_qemu.sh                       # needs g++-aarch64-linux-gnu + qemu-user
./build/spsc_bench --co                             # coordinated-omission-correct one-way latency
./build/spsc_bench --cpu-a 2 --cpu-b 3 --clock steady

ctest --test-dir build --output-on-failure          # 6 tests: unit, harness, shm, differential, logger, bench smoke
cmake -S . -B build-tsan -DSPSC_TSAN=ON && cmake --build build-tsan && ctest --test-dir build-tsan
cmake -S . -B build -DSPSC_FETCH_MOODYCAMEL=ON      # adds the moodycamel column (downloads header)
```

**Linux, for numbers you want to quote:** `scripts/run_pinned_linux.sh` (performance governor, nothing
else running; saves output with machine info). `scripts/perf_stat.sh` shows cache-miss counters per layout.

**macOS (no CMake needed):**

```bash
xcode-select --install
clang++ -std=c++17 -O3 -DNDEBUG -Iinclude bench/bench.cpp -o spsc_bench -pthread
./spsc_bench --force --items 2000000 --reps 3
# on old Linux glibc (< 2.34) add -lrt for shm_open
# optional columns:  brew install boost   and/or
#   curl -O https://raw.githubusercontent.com/cameron314/concurrentqueue/master/concurrentqueue.h
# then add  -I$(brew --prefix)/include -I.  to the clang++ line
```

macOS has no hard thread affinity, so pinning is **Linux-only**; on a Mac threads float (QoS
user-interactive is requested) and the benchmark says so. Apple silicon uses 128 B cache lines
(`kCacheLine` switches automatically) and a 24 MHz timer, so Mac latencies are quantised to ~41.7 ns
steps (the banner prints the measured resolution).

## SpscQueue

**Indices.** `head_` (consumer-written) and `tail_` (producer-written) are free-running `size_t`
counters. `full <=> tail - head == Capacity`, `empty <=> head == tail`; no sacrificed slot, counter wrap is
harmless (modular arithmetic). Capacity is a power of two.

**Memory ordering.** Two release/acquire pairs and nothing stronger:

| Step | Operation | Order | Why |
|---|---|---|---|
| producer reads own `tail_` | load | relaxed | sole writer |
| producer checks space | load `head_` | acquire | consumer is *done reading* the slot before we overwrite it |
| producer publishes | store `tail_` | release | slot write visible before the new tail |
| consumer reads own `head_` | load | relaxed | sole writer |
| consumer checks data | load `tail_` | acquire | slot contents visible |
| consumer frees slot | store `head_` | release | slot read happens-before reuse |

No `seq_cst`, no RMW: plain `mov` on x86, `ldar`/`stlr` on ARM.

**Cache layout.** `head_`+`tail_cache_` on one line (consumer-owned), `tail_`+`head_cache_` on another
(producer-owned), slots after. `Packed` puts both indices in one line (false sharing); `Padded` separates
them; `PaddedCached` also keeps a private copy of the opposite index, refreshed only when the cached view
says full/empty (one cross-core read per *batch*, not per op).

**Batch / zero-copy API.** `try_push_n`/`try_pop_n` move up to n elements per release store;
`try_reserve()` + placement-new + `commit()` builds an element in the ring; `front()`+`pop_front()` and
`consume_n(f, max)` read in place. `try_reserve`/`commit` has a contract (construct exactly one element
before `commit()`).

## ByteRing: variable-length messages

A fixed-slot queue stores a 16-byte message in a 256-byte slot and wastes 94 %. `ByteRing` packs records
back to back:

```
| len:u32 | type:i32 | payload ... | pad to 8 | next record ...        (8-byte header, 8-byte aligned)
```

* **Producer:** `p = try_claim(len, type)` -> write the payload **in place** -> `commit()`.
* **Consumer:** `poll(handler)` calls `handler(type, ptr, len)` **in place**, then releases everything it
  delivered with **one** store to `head_` (batching is built in).
* **Wrap:** a record never straddles the end of the buffer. If it does not fit in the tail fragment, a
  PADDING record (type -1) fills the fragment and the real record starts at offset 0. Padding and the record
  behind it are published by the *same* release store, so the consumer never sees padding alone.
* **Ordering:** identical to `SpscQueue`: everything below `tail_` is complete, so no per-record ready flag.
* **Limit:** `max_payload() = Capacity/2 - 8`. That bound guarantees a maximal record fits in an *empty*
  ring even in the worst wrap case (padding + record < Capacity).
* **`poll()` semantics:** it delivers what was visible when it started (the cached tail is refreshed only
  when exhausted), so it may return fewer than `max_msgs` even if more was committed since; call again.
  Refreshing at the end of every drain would cost a second shared load per call for no throughput gain.

`--mode varlen` compares it with fixed 256 B slots at **equal memory (64 KiB)**; both producers copy
exactly `len` bytes and both consumers read in place, so only layout/density differs. The capacity gain is
a computed fact (about 499 messages vs 256 for mean payload ~124 B); the throughput gain needs a real
multi-core run.

## Shared memory (inter-process)

The queues contain only indices, atomics and inline storage (no pointers, no heap), so they are
position-independent and can live in a `mmap`ed region mapped at *different addresses* in different
processes:

```cpp
// process A                                              // process B
auto r = ShmRegion::create("/my_q", sizeof(Q));           auto r = ShmRegion::open("/my_q", sizeof(Q));
Q* q = construct_in_shm<Q>(r);                            Q* q = attach_in_shm<Q>(r);
```

Requirements, enforced where possible with `static_assert`: `std::atomic<size_t>` is always lock-free (a
lock-based atomic would use a process-local lock and silently break); elements trivially copyable and
destructible; both processes built from the same source/compiler/flags (identical layout). The creator owns
the name and unlinks it. Not for untrusted peers (both sides trust the indices). macOS limits names to 31
characters. `tests/test_shm.cpp` forks a consumer that re-attaches **by name**; `--mode shm` shows the same
queue between two threads vs two processes.

## BlockingSpsc (hybrid wait)

Spinning is the fastest wake-up but burns a core even when idle. `BlockingSpsc<Queue>` gives the **consumer**
a spin -> yield -> condvar-sleep wait, with `close()` for shutdown (consumer drains, then `pop()` returns
false). The sleep/wake handshake is an eventcount: two `seq_cst` fences form a Dekker pattern (either the
consumer's re-check sees the new element or the producer sees `sleeping == true`), and the producer's notify
takes the mutex the consumer holds between its re-check and `cv.wait`, so a wakeup cannot be lost. Cost: one
`seq_cst` fence per `push()`, only on this wrapper. A full queue makes `push()` spin then yield.

## MpmcQueue

Vyukov's bounded queue: each slot carries a sequence number saying whose turn it is (`seq == pos` free for
the producer owning `pos`, `pos+1` holds data, `pos+Cap` free for the next lap); threads claim positions
with a CAS on a shared counter, then touch only their own slot. The slot's `seq` is the synchronisation
variable (release on publish/free, acquire on check); the counters are relaxed. Lock-free (not wait-free),
per-producer FIFO, slots cache-line padded.

`moodycamel::ConcurrentQueue` is an optional comparison column. Read it with care: it is **unbounded** (no
back-pressure; `try_push` never fails), has no global FIFO (per-producer order only), and the wrapper uses
implicit producer tokens (its explicit-token API is faster). It is excellent; this suite does not claim to
beat it.

## FanInMpsc: scaling producers without CAS

`MpmcQueue` makes every producer CAS the same counter and bounce the same cache line, so throughput stops
scaling as producers are added. `FanInMpsc` gives **each producer its own `SpscQueue`**; the single consumer
polls the rings, staying on one ring for up to 64 items (sequential, cache-friendly) before moving on so no
producer starves:

```
producer 0 -> [ SPSC ring 0 ] -.
producer 1 -> [ SPSC ring 1 ] -+--> consumer
producer 2 -> [ SPSC ring 2 ] -'
```

Producers register once (`register_producer()`, a CAS on a counter that is **not** on the hot path) and then push
through a private handle. Honest trade-offs: exactly **one consumer**; a fixed maximum number of producers;
**per-producer FIFO only**, not global FIFO; back-pressure is per ring; memory is `MaxProducers x RingCapacity x
sizeof(T)`. This is the idea behind per-producer sub-queues in moodycamel's queue and many sharded
logging/telemetry paths. `--mode mpsc` benchmarks 1/2/4/8 producers against Vyukov, the mutex ring and
moodycamel. Whether it scales better on *your* machine is something to measure, not assume: it is
exercised for correctness here (per-producer order, exactly-once, fairness, ring independence), not for speed.

## Memory-model verification: three independent layers

Stress tests on x86 cannot prove ARM correctness (x86-TSO hides nearly every reordering; see
`litmus/x86/MP+plain`). So the orderings are checked three ways, each covering what the others cannot:

1. **Tests + TSan + mutation testing** (x86 host): TSan checks happens-before, so weakening any single
   atomic is caught (see the mutation table below).
2. **herd7 litmus tests** (`litmus/`, `scripts/check_litmus.sh`): the handoff protocol checked exhaustively against
   the official **ARMv8**, **x86-TSO**, **C++11/RC11**, **RISC-V (RVWMO)** and **POWER** models. The correct protocol's forbidden outcome is
   `Never`; every ablation (release->relaxed, acquire->relaxed, no fence, acq_rel instead of seq_cst fence) is
   reachable, so each ordering is shown **necessary** as well as sufficient. This also proves the `BlockingSpsc`
   Dekker fences must be `seq_cst`, which TSan cannot model.
3. **Compiler output** (`scripts/check_codegen.sh`): the hot paths compile to plain `mov` on x86-64 (no `lock`,
   `mfence`, `xchg`) and to `ldar`/`stlr` on AArch64 (no `dmb`, no LL/SC loop, no atomic helper call),
   `fence rw,w; sd` / `ld; fence r,rw` on RISC-V and `lwsync` / `bne-; isync` on POWER (no heavyweight `sync`,
   no LL/SC), and the MPMC queue, for contrast, does contain an atomic RMW on each. This ties the protocol the litmus tests model to the
   instructions the code actually becomes.

Plus `scripts/check_aarch64_qemu.sh` (`ARCH=riscv64` for RISC-V): the whole unit suite built for and run as **AArch64 / RISC-V machine code**
(QEMU user-mode). That is portability evidence (the ARM branches of the harness, the fork/shm tests), explicitly
**not** weak-memory evidence: QEMU on an x86 host runs ARM loads/stores on strongly ordered hardware.

Limits: litmus tests are abstractions of the protocol, not the whole C++ code (they do not model `MpmcQueue`'s CAS
retry loop or `BlockingSpsc`'s mutex/condvar); other ISAs (MIPS, LoongArch, s390x, ...) are not checked.

## Sanitizers, differential testing, fuzzing, coverage, mutation

Each tool finds a different class of bug, so none replaces another:

| Tool | Finds | Does not find |
|---|---|---|
| **TSan** unit tests (`-DSPSC_TSAN=ON`) | data races / missing happens-before (incl. weakened orderings) | logic errors, memory errors |
| **ASan + UBSan** (`-DSPSC_ASAN=ON`: tests **and** the benchmark, UB made fatal, asserts kept) | out-of-bounds, use-after-free, leaks, misalignment, signed overflow, bad shifts | races, logic errors that stay in bounds |
| **Differential model test** (`tests/fuzz_queues.cpp`) | logic bugs: index arithmetic, wrap-around, batching, cached-index refresh, capacity, FIFO, the ByteRing room rule | races, ordering (it is single-threaded by design, so its model is exact) |
| **libFuzzer** (same checker, `-DSPSC_FUZZ=ON`, clang) | the same logic bugs on coverage-guided inputs a random driver would not reach | as above |
| **Coverage** (`scripts/coverage.sh`) | code the tests never execute | whether executed code is *checked* (that is what mutation testing measures) |
| **Mutation testing** (`scripts/mutation_test.sh`) | weak tests: it plants 29 bugs and requires a detector to notice each | bugs outside the mutation set |

**Differential model test.** Every queue (SpscQueue in all three layouts, ByteRing, FanInMpsc, MpmcQueue) is driven by
random operation scripts and compared after *every* operation with a `std::deque` reference model: return values,
exact capacity, FIFO order, `size_approx`, bulk/partial transfers, zero-copy reserve/commit and front/pop, ByteRing
payload bytes and its room rule (a write may fail only if the record might genuinely not fit), per-producer FIFO and
per-ring capacity for FanInMpsc. Queue sizes are chosen so storage exactly fills its 64-byte alignment unit (an
earlier size left slack that hid an out-of-bounds index from ASan: see below). `ctest` runs 3000 seeded scripts
(about 16M random operations); the same binary replays any file you give it, e.g. a fuzzer crash artifact.

**Mutation results (24 library mutants: last full run 24 of 24 killed; plus 5 mutants in the logger example, all killed).** 10 ordering mutants (an atomic weakened) are killed only
by the TSan unit tests, as expected for a single-threaded model; 11 logic/structure mutants are all killed by the
model test, and 10 of those are also killed by the hand-written unit tests, **but one (ByteRing wrapping when a record
exactly fits the tail fragment: a subtle space-wasting bug) survived every hand-written test and was caught only by
the model test**; 3 memory-safety mutants (unmasked index, no wrap, wide mask) are killed by ASan in both detectors.

**Lessons recorded honestly.** (1) An out-of-bounds slot index went *unnoticed* by ASan in the model test when the
queue held 8 x 4 B: the overflow landed in alignment padding inside the same allocation; resizing to 16 x 4 B fixed
it. (2) `gcovr` initially reported a 270-line header as 1700 "lines" because it counted each template instantiation
separately; `--merge-lines` gives the true figure. (3) A shm test that assumed `create(huge)` fails passed or failed
depending on sanitizer/VM layout, so it now asserts only the invariant that matters (no name left behind).

**Coverage (final run): 98.3 % of lines (344/350), 98.8 % of functions, 88.8 % of branches** for `include/spsc/`;
`ByteRing`, `FanInMpsc` and `BlockingSpsc` are 100 %. What remains: a defensive `return "?"` after an exhaustive
`switch`, a closing brace, two loop headers, and the two MPMC "another thread advanced the counter, retry" lines
that need genuinely parallel producers (a one-CPU machine cannot reach them; a multi-core run will).

## Benchmark methodology and rigor

| Benchmark | Method |
|---|---|
| Throughput | 10M `uint64`, order/loss/dup verified, median of 7 after warm-up |
| Latency: ping-pong | pinger -> A -> ponger -> B -> pinger; RTT/2, no cross-core clock assumed |
| Latency: one-way | producer stamps, consumer subtracts; producer **paced** so the queue stays ~empty (measures hand-off, not queueing) |
| False sharing | same algorithm, three layouts; prints head->tail distance as proof |
| Batch / payload | single vs bulk API; 8..1024 B messages copy vs bulk vs zero-copy |
| Idle | producer sleeps between messages; consumer wake latency and consumer CPU % |
| MPMC | P x C in {1x1, 2x2, 4x4}; verified by count + sum; skipped if P+C > available CPUs |
| Varlen / shm | ByteRing vs fixed slots at equal memory; threads vs processes |

**Statistics.** Throughput tables show the median, a **bootstrap 95 % CI of the median**, and the CV. A
trailing `~` means a row's CI overlaps the first row's (not clearly different). With the handful of
repetitions a benchmark run has, treat CIs as a spread indicator, not a precise statistic.

**Coordinated omission.** By default the one-way producer stamps the *actual* send time. With `--co` it
stamps the *intended* time, so any producer lateness (stalls, a full queue) is charged to the measured
latency instead of being silently omitted (the classic flattering mistake in latency benchmarks).

**Distributions.** `--csv DIR` writes HdrHistogram-style percentile curves (0..90 %, then 1-2^-k so the tail
is densely sampled); `scripts/plot_latency.py` plots them with a 1/(1-p) log axis so 99.9 %, 99.99 % ... are
visible.

**Clock.** Default `steady_clock`. On x86 Linux with `constant_tsc` + `nonstop_tsc` the harness uses a
calibrated `rdtsc` (~0.5 ns resolution; samples are kept in picoseconds so RTT/2 stays exact). Read cost is
*not* necessarily lower than `steady_clock`'s (about 27 vs 25 ns in a VM, because of the `lfence` pair); the
banner prints measured cost and resolution. One-way latency assumes the TSC is synchronised across the two
cores (true on a single socket with invariant TSC).

**The harness itself is tested** (`tests/test_harness.cpp`): percentile math on known data, bootstrap CI
behaviour (determinism, containment, disjointness of separated samples), CV, clock conversions, sysfs
cpulist parsing, and the CSV writer.

## Verification status (what was actually run)

Done, in the development sandbox (GCC 13, clang 18, Linux x86-64; AArch64 via cross-compiler + QEMU; herd7 7.58 built from source):

* **Tests under ThreadSanitizer (both compilers):** three SpscQueue layouts, torn-read payload checks, odd/large payload sizes (1, 3, 12, 64, 100, 1000 B), non-trivial/move-only lifetimes, wrap-around, bulk and zero-copy APIs, ByteRing (every wrap case on a 256 B ring plus a two-thread stress), blocking wrapper, MPMC 1x1/2x2/4x1/1x4/4x4, FanInMpsc (1/2/4/8 producers, fairness, ring independence), and SpscQueue/ByteRing on **shared-memory-backed storage with two threads**.
* **Cross-process:** SpscQueue and ByteRing between two *processes* via POSIX shm; the child re-attaches by name at a different address.
* **Mutation testing: 29 of 29 mutants killed**: 24 in the library (10 ordering, 11 logic/structure, 3 memory-safety; two detectors each: TSan/ASan unit tests and the differential model test; both detectors: 13, only unit tests: 10, only the model test: 1) and 5 in the logger example (uncounted drops, missing truncation clamp, relaxed publish, shared slot, backend quitting without draining).
* **ASan + UBSan (UB fatal, asserts on):** unit, harness, shm and differential tests pass with **gcc and clang**; the whole benchmark (every mode, including fork + shared memory) passes its smoke test under ASan+UBSan.
* **Differential model test:** all queues match the `std::deque` model on 16.4M random operations per default run (gcc, clang, and ASan+UBSan builds).
* **libFuzzer (clang):** a 60 s run on the final code made 1.5M executions, reached 454 coverage edges, grew a 735-input corpus from 6 seeds, and found nothing; an earlier 100 s run made 3.3M executions with no findings.
* **Coverage:** 98.3 % lines / 98.8 % functions / 88.8 % branches of the library headers (details and what is left above).
* **Logger example:** its tests pass plain, under TSan and under ASan+UBSan with gcc and clang; all 5 logger mutants are killed. **Packaging:** `scripts/check_install.sh` passes (installed files, external consumer build and run, no forced warning flags, version mismatch rejected). **Release regression:** the full `ctest` (6 tests) passes in plain gcc/clang, TSan, and ASan+UBSan gcc/clang configurations on the final tree.
* **herd7 litmus tests: 34 of 34 as expected** on the ARMv8, x86-TSO, RC11, RISC-V (RVWMO) and POWER models: 13 `Never` (the correct protocols, plus the x86 MP control) and 21 `Sometimes` (the ablations). The runner itself was validated: it fails on a wrong expectation and on a malformed test, and an ablation's output contains the stale state the correct version lacks.
* **Compiler output (`check_codegen.sh`, 32 checks on 4 architectures):** x86-64 hot paths have no `lock`/`mfence`/`xchg` (GCC and clang); AArch64 uses `ldar`/`stlr` with no `dmb`, LL/SC or helper call; RISC-V uses `fence rw,w` / `fence r,rw` with no `lr`/`sc`/`amo`; POWER uses `lwsync` + `isync` with no `sync` or `lwarx`/`stwcx`; MPMC contains an atomic RMW on each.
* **AArch64 and RISC-V as machine code:** all three test binaries and the benchmark cross-build warning-free; the tests (including the fork-based shm test) pass under QEMU on both. The RISC-V build caught a GCC `-Warray-bounds` false positive in `ByteRing`; it was fixed by encoding the 8-byte alignment invariant of ring offsets in the code, and the suites and ByteRing mutants were re-run afterwards.
* **CI workflow:** `actionlint` is clean, and the `build-test` job's exact commands were replayed with both g++ and clang++ and passed (that replay predates the differential test joining `ctest`; the full suite, five tests, has since been run locally under plain, TSan and ASan+UBSan configurations).
* **`perf_stat.sh`:** `shellcheck` clean; runs end to end here via its software-counter fallback. All scripts are `shellcheck`-clean.
* Native `-O2` repeated stress runs; `-Wall -Wextra -Wpedantic` clean on both compilers; every benchmark mode runs end to end with its built-in ORDER/VERIFY checks passing; the plot script was run on generated CSVs and the figure inspected.

**Not done / caveats, stated plainly:**

* **No multi-core performance numbers are included.** The sandbox had one vCPU (re-checked). Use `scripts/run_pinned_linux.sh` on real hardware (or the `bench-linux` CI job, with the caveat that shared runners are noisy) and paste the table here. Unpinned Mac numbers are indicative only. Any speed-up claim for ByteRing, batching, zero-copy or FanInMpsc is a **hypothesis until you run it**.
* **Hardware counters were never exercised.** The sandbox VM has no PMU, so `perf_stat.sh`'s hardware-event path (the part that shows false sharing as cache misses) has not been run; only its software fallback has.
* **The workflow has not run on a real GitHub runner, and there was no macOS machine.** The Linux commands the `build-test` job runs are verified as above; the macOS job (Homebrew Boost path, TSan with Apple clang) and the new `memory-model` job (opam + herd7 on a hosted runner) are not. The same scripts that job calls were run here.
* **The litmus tests are abstractions.** They check the handoff protocol exhaustively, not the entire C++ code: `MpmcQueue`'s CAS retry loop and `BlockingSpsc`'s mutex/condvar sleep path are not modelled (the latter is additionally covered by stress tests and a deadlock watchdog). Other ISAs (MIPS, LoongArch, s390x, ...) are not checked. QEMU runs ARM/RISC-V on a strongly ordered x86 host, so it is portability evidence only.
* **TSan and processes.** TSan cannot see synchronisation *between* processes, so the fork-based tests prove integrity and position-independence, not ordering. The ordering is checked by running the same queues on shm-backed memory with two threads (TSan does track `MAP_SHARED` memory in-process: verified by a heap-vs-shm control).
* **Mutation testing** is only as good as its mutant set: 24 hand-picked single-point mutants on x86; it complements, not replaces, the herd7 results.
* **Fuzzing campaigns were short** (60-100 s). Hours-long or OSS-Fuzz-style runs have not been done. The differential/fuzz checker is single-threaded by design: it finds logic bugs, not races.
* **The new CI jobs** (`sanitizers`, `fuzz`, `coverage`, `install`, plus the earlier `mutation` and `memory-model`) have not run on a hosted runner; their commands were run locally as written and the YAML passes `actionlint`.
* **`LICENSE` carries a placeholder** for the copyright holder: put your name there.
* **Logger example limits:** it is an example, not a drop-in replacement for a production logging library (no log rotation, no structured formatting, a per-thread single-logger slot cache, fixed 64-thread limit); its demo has not been measured on a multi-core machine. The install check ran on Linux only.
* MPMC remains Vyukov's design: correct and well known, not claimed to be state of the art; `FanInMpsc` is offered as a different trade-off for the single-consumer case.

## Example application: asynchronous logger

`examples/async_logger.hpp` is a complete, tested application of the library, using the design of high-performance C++
loggers: **one `ByteRing` per logging thread plus one backend thread**. `log()` formats the message into a small stack
buffer, claims exactly the bytes it needs in the calling thread's own wait-free ring, copies, and commits; it never takes a
lock, makes a syscall or waits for disk. The backend drains every ring and does the slow work (formatting lines, writing a file).

* Per-thread order is preserved; across threads only each record's timestamp orders events.
* Overflow policy: `Drop` (default; the call returns at once and the drop is counted, so logging can never stall the
  program) or `Block` (wait for the backend). `dropped()` is exact: delivered + dropped == logged, and the sink is told.
* Idle backend: spin, yield, then sleep 100 us (no notification on the hot path, at the price of up to ~100 us extra latency when idle).
* Limits: all logging threads must finish before `shutdown()`; the sink must not throw; at most `MaxThreads` (64) threads per
  logger, and a thread should stay on one logger; messages are truncated to `max_message_bytes()` (1023 by default).
* Tested (`tests/test_logger.cpp`, clean under TSan and ASan+UBSan with gcc and clang): single and multi-thread exact delivery
  and per-thread order, printf formatting, truncation at/above the limit, `Block` back-pressure, `Drop` accounting, thread-slot
  exhaustion, shutdown draining, and creating/destroying loggers repeatedly. Mutation testing of the logger found a real weakness:
  its shutdown relied on a second drain pass to close a nanosecond-wide window that no test could hit. It was restructured so the
  stop flag is read **before** draining, which makes the guarantee structural (and the corresponding mutant is now killed).
* `spsc_logger_demo` compares what the *application thread* pays per `log()` call against a mutex + `fprintf` logger. **No numbers
  are quoted here: the development machine had one CPU, where such a comparison is meaningless.** Run it on your hardware.

## Packaging

The library installs as a CMake package and is consumed with `find_package(spsc)` / `target_link_libraries(app PRIVATE spsc::spsc)`;
the target adds the include path and C++17 and does **not** force any warning flags on users. `scripts/check_install.sh`
installs to a temporary prefix, builds and runs `examples/consumer` against it, verifies the installed file list and that an
incompatible major version is rejected. (Header-only: you can also just copy `include/spsc/`.)

## Interview talking points

* **How do you know the tests are any good?** Mutation testing: I plant 29 bugs (weakened orderings, off-by-ones, out-of-bounds indices) and require a detector to notice each. TSan, the model test and ASan each caught a different class, and one subtle ByteRing bug slipped past all my hand-written tests but not the differential test.
* **Why a differential test and not just more unit tests?** A trivial `std::deque` model makes "correct" executable for arbitrary operation sequences, so the checker (and a fuzzer) can explore wrap-around and refresh paths I would never think to write by hand.

* **Why acquire/release, not seq_cst?** Each index has one writer; the only inter-thread edges are "data -> index". Two pairs suffice.
* **Why is the mutex queue slow?** Lock word and data both bounce between cores; producer and consumer fight for one line. (This baseline is the most favourable: spin + `try_*`.)
* **Why cache the opposite index? Why batch?** Removes a coherence miss from the hot path; staleness is safe (a stale view only causes an early refresh, never a wrong answer). One release store and one refresh per batch.
* **How does a variable-length ring wrap?** Padding record fills the tail fragment; padding and the real record are published atomically by one release store; `max_payload = Capacity/2 - 8` guarantees a max record always fits an empty ring.
* **Why can a queue live in shared memory?** Position independence (indices + inline storage, no pointers) and lock-free atomics (a lock-based atomic would use a process-local lock).
* **What is coordinated omission?** A load generator that waits for slow responses stops sending, so the slow period is under-sampled and tail latency looks better than it is; stamp the *intended* send time.
* **Why a hybrid wait?** Spinning is latency-optimal but wastes a core; sleeping saves CPU but costs a futex wake. Spin briefly, yield, then sleep.
* **Where does SPSC stop?** One producer, one consumer. For many producers: CAS on a shared counter (MPMC, contended) or one SPSC ring per producer fanned in to a single consumer (no CAS, but per-producer FIFO and one consumer).
* **How do you know it is correct on ARM, not just x86?** x86-TSO hides the bugs, so I checked the protocol with herd7 against the ARMv8 model (the correct version is forbidden, each ablation is reachable), confirmed the compiler emits exactly `ldar`/`stlr` and no `dmb`, and ran the suite as AArch64 code under QEMU (portability only).
* **How do you know the orderings are really needed?** Mutation testing: weaken one atomic at a time and require the TSan suite to fail. A surviving mutant would be an ordering your tests cannot distinguish from a weaker one.
* **Tail latency (p99.99+)** is mostly preemption, interrupts and frequency changes, not the queue. Isolate cores to see the queue itself.

## License

MIT, see `LICENSE` (replace the copyright-holder placeholder with your name). Every source file carries an
`SPDX-License-Identifier: MIT` tag. Third-party code is **not** redistributed: Boost and moodycamel's
`concurrentqueue.h` are optional comparison baselines located or downloaded at build time under their own licenses,
and `herd7` (herdtools7) is an external tool referenced by `scripts/check_litmus.sh`.
