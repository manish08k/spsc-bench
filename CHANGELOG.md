# Changelog

## 0.1.0 (first release)

**Queues** (header-only C++17, `include/spsc/`)
- `SpscQueue`: bounded wait-free SPSC ring; three memory layouts (packed / padded / padded + cached indices);
  bulk (`try_push_n`, `try_pop_n`) and zero-copy (`try_reserve`/`commit`, `front`/`pop_front`, `consume_n`) APIs.
- `ByteRing`: SPSC ring for variable-length messages (claim/commit + in-place `poll`).
- `FanInMpsc`: many producers, one consumer, one SPSC ring per producer (no CAS).
- `MpmcQueue`: bounded MPMC (Vyukov sequence-number design).
- `BlockingSpsc`: spin / yield / sleep wrapper with `close()`.
- `ShmRegion`, `construct_in_shm`, `attach_in_shm`: place a queue in POSIX shared memory for inter-process use.

**Example application**: `examples/async_logger.hpp`, an asynchronous logger (per-thread `ByteRing`s + one backend thread).

**Verification tooling**
- Unit tests, a differential model test (`std::deque` reference) with a libFuzzer target, shared-memory tests,
  tests of the benchmark's own statistics code, logger tests.
- ThreadSanitizer and AddressSanitizer + UBSan builds (`-DSPSC_TSAN`, `-DSPSC_ASAN`); coverage (`scripts/coverage.sh`).
- Mutation testing (`scripts/mutation_test.sh`, 29 mutants, two detectors).
- Memory-model checking: 34 herd7 litmus tests (ARMv8, x86-TSO, C++11, RISC-V, POWER), compiler-output checks on four
  architectures, and the unit tests run as AArch64 / RISC-V code under QEMU.

**Benchmark suite** (`spsc_bench`): throughput with bootstrap confidence intervals, ping-pong and one-way latency
(coordinated-omission-correct option, percentile-curve export, plotting script), false-sharing experiment, batch,
payload-size, idle/hybrid-wait, MPMC/MPSC scaling, variable-length and shared-memory modes; thread pinning on Linux.

**Packaging**: CMake install + `find_package(spsc)` (`spsc::spsc`); MIT license.

**Known limitations**: no multi-core performance numbers are included (develop environment had one CPU); the CI
workflow and the macOS path have not run on hosted runners; see the README's verification section for the full list.
