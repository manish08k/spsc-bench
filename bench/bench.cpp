// SPDX-License-Identifier: MIT
// bench.cpp — SPSC/MPMC queue benchmark suite.
//
//   throughput     producer -> consumer as fast as possible, order verified
//   latency        ping-pong RTT/2  and  paced one-way (producer stamps, consumer subtracts)
//   falsesharing   same SPSC queue, three memory layouts => the "padding" speed-up
//   batch          single-item API vs bulk try_push_n/try_pop_n
//   payload        8..1024 B messages: copy vs bulk vs zero-copy (reserve/commit + consume_n)
//   idle           spin-only vs hybrid spin/yield/sleep consumer: wake latency vs CPU burn
//   mpmc           P producers x C consumers: Vyukov MPMC vs mutex ring (vs moodycamel)
//   mpsc           P producers x 1 consumer: per-producer-ring fan-in vs Vyukov vs mutex (vs moodycamel)
//   varlen         variable-length messages: ByteRing vs fixed-size slots at equal memory
//   shm            same SPSC queue between two threads vs two PROCESSES (POSIX shared memory)
//
// Throughput tables show the median, a bootstrap 95 % CI of the median and the CV. Latency can be
// exported as HdrHistogram-style percentile curves (--csv DIR; plot with scripts/plot_latency.py),
// and --co charges producer lateness to the queue (coordinated-omission-correct stamps).
//
// On Linux, threads are pinned to different *physical* cores (SMT siblings avoided).

#include <sys/wait.h>
#include <unistd.h>

#include <cctype>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

#include "harness.hpp"
#include "queues.hpp"
#include "spsc/blocking_spsc.hpp"
#include "spsc/byte_ring.hpp"
#include "spsc/mpmc_queue.hpp"
#include "spsc/shm.hpp"
#include "spsc/spsc_queue.hpp"

using namespace harness;
using spsc::Layout;

namespace {

constexpr std::size_t kCap = 1 << 12;   // 4096 x 8 B = 32 KiB: fits L1d, same for every queue
constexpr std::size_t kPayCap = 256;    // payload mode: 256 x up to 1 KiB = 256 KiB (fits L2)

struct Config {
  std::size_t items = 10'000'000;   // throughput items per run
  int reps = 7;                     // repetitions (median reported)
  std::size_t pp_iters = 500'000;   // ping-pong round trips
  std::size_t ow_msgs = 500'000;    // one-way messages
  std::uint64_t gap_ns = 2000;      // producer pacing for one-way latency
  std::size_t idle_msgs = 300;      // idle experiment messages
  std::uint64_t idle_gap_us = 2000; // idle gap between messages
  int cpu_a = -1, cpu_b = -1;
  std::string mode = "all";
  std::string layout = "all";       // falsesharing: packed|padded|cached|all
  std::string clock = "auto";       // auto|tsc|steady
  std::string csv_dir;              // --csv DIR: write percentile curves
  bool co = false;                  // --co: coordinated-omission-correct stamps (intended send time)
  bool hist = false;
  bool force = false;
  bool wants(const char* m) const { return mode == "all" || mode == m; }
};

double median_of(std::vector<double> v) {
  std::sort(v.begin(), v.end());
  return v[v.size() / 2];
}

// ------------------------------------------------------------------ throughput
struct TpResult {
  std::string name;
  double median, best, worst;
  double ci_lo, ci_hi, cv;  // bootstrap 95 % CI of the median, coefficient of variation (%)
  bool ok;
};

// Generic driver: `run_once(ok)` returns Mops/s. One warm-up, then reps; reports spread.
template <class F>
TpResult measure(const std::string& name, int reps, F&& run_once) {
  bool ok = true;
  run_once(ok);  // warm-up (page faults, frequency ramp)
  std::vector<double> r;
  for (int i = 0; i < reps; ++i) r.push_back(run_once(ok));
  std::sort(r.begin(), r.end());
  const auto ci = bootstrap_median_ci(r);
  return {name, median_sorted(r), r.back(), r.front(), ci.first, ci.second, cv_percent(r), ok};
}

template <class Q>
double throughput_once(const Config& c, bool& ok) {
  auto q = std::make_unique<Q>();
  StartGate gate;
  std::atomic<bool> good{true};
  std::uint64_t t1 = 0;
  const std::uint64_t n = c.items;

  std::thread cons([&] {
    pin_this_thread(c.cpu_b);
    gate.arrive_and_wait();
    std::uint64_t expect = 0, v;
    while (expect < n) {
      if (q->try_pop(v)) {
        if (v != expect) { good.store(false, std::memory_order_relaxed); break; }  // FIFO check
        ++expect;
      } else {
        cpu_relax();
      }
    }
    t1 = now_ns();
  });
  std::thread prod([&] {
    pin_this_thread(c.cpu_a);
    gate.arrive_and_wait();
    for (std::uint64_t i = 0; i < n; ++i)
      while (!q->try_push(i)) {
        if (!good.load(std::memory_order_relaxed)) return;
        cpu_relax();
      }
  });
  gate.wait_all(2);
  const std::uint64_t t0 = now_ns();
  gate.release();
  cons.join();
  prod.join();
  ok = ok && good.load();
  return static_cast<double>(n) / (static_cast<double>(t1 - t0) * 1e-3);  // Mops/s
}

template <class Q>
TpResult run_throughput(const std::string& name, const Config& c) {
  return measure(name, c.reps, [&](bool& ok) { return throughput_once<Q>(c, ok); });
}

// ----------------------------------------------------------------------- batch
using BatchQ = spsc::SpscQueue<std::uint64_t, kCap, Layout::PaddedCached>;

double batch_once(const Config& c, std::size_t batch, bool& ok) {
  auto q = std::make_unique<BatchQ>();
  StartGate gate;
  std::atomic<bool> good{true};
  std::uint64_t t1 = 0;
  const std::uint64_t n = c.items;

  std::thread cons([&] {
    pin_this_thread(c.cpu_b);
    gate.arrive_and_wait();
    std::uint64_t buf[256], expect = 0;
    while (expect < n) {
      std::size_t k = batch == 1 ? (q->try_pop(buf[0]) ? 1 : 0) : q->try_pop_n(buf, batch);
      if (!k) { cpu_relax(); continue; }
      for (std::size_t i = 0; i < k; ++i)
        if (buf[i] != expect++) { good.store(false); t1 = now_ns(); return; }
    }
    t1 = now_ns();
  });
  std::thread prod([&] {
    pin_this_thread(c.cpu_a);
    gate.arrive_and_wait();
    std::uint64_t buf[256], next = 0;
    while (next < n) {
      const std::size_t want = static_cast<std::size_t>(std::min<std::uint64_t>(batch, n - next));
      std::size_t k;
      if (batch == 1) {
        k = q->try_push(next) ? 1 : 0;
      } else {
        for (std::size_t i = 0; i < want; ++i) buf[i] = next + i;
        k = q->try_push_n(buf, want);
      }
      if (!k) {
        if (!good.load(std::memory_order_relaxed)) return;
        cpu_relax();
        continue;
      }
      next += k;
    }
  });
  gate.wait_all(2);
  const std::uint64_t t0 = now_ns();
  gate.release();
  cons.join();
  prod.join();
  ok = ok && good.load();
  return static_cast<double>(n) / (static_cast<double>(t1 - t0) * 1e-3);
}

// --------------------------------------------------------------------- payload
template <std::size_t N>
struct Msg {
  static_assert(N > 8, "use the N == 8 specialisation");
  std::uint64_t seq;
  unsigned char pad[N - 8];
};
template <>
struct Msg<8> {
  std::uint64_t seq;
};

// variant 0: try_push/try_pop (copy N B in, copy N B out)
// variant 1: try_push_n/try_pop_n, 32 per call (still copies)
// variant 2: zero-copy: build in place via try_reserve/commit, read in place via consume_n.
//            The producer fills only the 8-byte header — the realistic "big message,
//            small fields" case — which is exactly where avoiding the copy pays off.
template <std::size_t N>
double payload_once(const Config& c, int variant, bool& ok) {
  using Q = spsc::SpscQueue<Msg<N>, kPayCap, Layout::PaddedCached>;
  auto q = std::make_unique<Q>();
  StartGate gate;
  std::atomic<bool> good{true};
  std::uint64_t t1 = 0;
  const std::uint64_t n = std::max<std::uint64_t>(c.items / 4, 1000);
  constexpr std::size_t B = 32;

  std::thread cons([&] {
    pin_this_thread(c.cpu_b);
    gate.arrive_and_wait();
    std::uint64_t expect = 0;
    Msg<N> single;
    std::vector<Msg<N>> buf(B);
    while (expect < n) {
      if (variant == 0) {
        if (!q->try_pop(single)) { cpu_relax(); continue; }
        if (single.seq != expect++) { good.store(false); break; }
      } else if (variant == 1) {
        std::size_t k = q->try_pop_n(buf.data(), B);
        if (!k) { cpu_relax(); continue; }
        for (std::size_t i = 0; i < k; ++i)
          if (buf[i].seq != expect++) { good.store(false); t1 = now_ns(); return; }
      } else {
        std::size_t k = q->consume_n([&](Msg<N>& m) { if (m.seq != expect++) good.store(false, std::memory_order_relaxed); }, B);
        if (!k) cpu_relax();
        if (!good.load(std::memory_order_relaxed)) break;
      }
    }
    t1 = now_ns();
  });
  std::thread prod([&] {
    pin_this_thread(c.cpu_a);
    gate.arrive_and_wait();
    std::uint64_t next = 0;
    Msg<N> single;
    std::vector<Msg<N>> buf(B);
    while (next < n) {
      if (!good.load(std::memory_order_relaxed)) return;
      if (variant == 0) {
        single.seq = next;
        if (q->try_push(single)) ++next; else cpu_relax();
      } else if (variant == 1) {
        const std::size_t want = static_cast<std::size_t>(std::min<std::uint64_t>(B, n - next));
        for (std::size_t i = 0; i < want; ++i) buf[i].seq = next + i;
        std::size_t k = q->try_push_n(buf.data(), want);
        if (k) next += k; else cpu_relax();
      } else {
        if (void* p = q->try_reserve()) {
          auto* m = ::new (p) Msg<N>;  // no zeroing: trivial type, default-initialised
          m->seq = next++;
          q->commit();
        } else {
          cpu_relax();
        }
      }
    }
  });
  gate.wait_all(2);
  const std::uint64_t t0 = now_ns();
  gate.release();
  cons.join();
  prod.join();
  ok = ok && good.load();
  return static_cast<double>(n) / (static_cast<double>(t1 - t0) * 1e-3);
}

// ------------------------------------------------------------- latency (ps units)
template <class Q>
std::vector<std::uint64_t> pingpong(const Config& c) {
  auto req = std::make_unique<Q>();
  auto rsp = std::make_unique<Q>();
  constexpr std::uint64_t kStop = ~0ull;
  const std::size_t warm = std::min<std::size_t>(20000, c.pp_iters / 5);
  std::vector<std::uint64_t> rtt_ps;
  rtt_ps.reserve(c.pp_iters);
  StartGate gate;

  std::thread ponger([&] {
    pin_this_thread(c.cpu_b);
    gate.arrive_and_wait();
    std::uint64_t v;
    for (;;) {
      while (!req->try_pop(v)) cpu_relax();
      if (v == kStop) return;
      while (!rsp->try_push(v)) cpu_relax();
    }
  });
  std::thread pinger([&] {
    pin_this_thread(c.cpu_a);
    gate.arrive_and_wait();
    std::uint64_t v;
    for (std::size_t i = 0; i < warm + c.pp_iters; ++i) {
      const std::uint64_t t0 = Clock::ticks();
      while (!req->try_push(i)) cpu_relax();
      while (!rsp->try_pop(v)) cpu_relax();
      const std::uint64_t t1 = Clock::ticks();
      if (i >= warm) rtt_ps.push_back(Clock::to_ps(t1 - t0));
    }
    while (!req->try_push(kStop)) cpu_relax();
  });
  gate.wait_all(2);
  gate.release();
  pinger.join();
  ponger.join();
  return rtt_ps;
}

template <class Q>
std::vector<std::uint64_t> oneway(const Config& c) {
  auto q = std::make_unique<Q>();
  const std::size_t n = c.ow_msgs;
  std::vector<std::uint64_t> lat(n);
  StartGate gate;
  const std::uint64_t gap_ticks = Clock::ns_to_ticks(c.gap_ns);

  std::thread cons([&] {
    pin_this_thread(c.cpu_b);
    gate.arrive_and_wait();
    std::uint64_t ts;
    for (std::size_t i = 0; i < n; ++i) {
      while (!q->try_pop(ts)) cpu_relax();
      const std::uint64_t t = Clock::ticks();
      lat[i] = Clock::to_ps(t > ts ? t - ts : 0);
    }
  });
  std::thread prod([&] {
    pin_this_thread(c.cpu_a);
    gate.arrive_and_wait();
    std::uint64_t next = Clock::ticks();
    for (std::size_t i = 0; i < n; ++i) {
      next += gap_ticks;                              // absolute schedule => no drift
      while (Clock::ticks() < next) cpu_relax();
      // default: stamp as late as possible (actual send time). --co: stamp the INTENDED send time,
      // so producer lateness (stalls, a full queue) is charged to the measured latency instead of
      // being silently omitted.
      const std::uint64_t ts = c.co ? next : Clock::ticks();
      while (!q->try_push(ts)) cpu_relax();
    }
  });
  gate.wait_all(2);
  gate.release();
  prod.join();
  cons.join();
  lat.erase(lat.begin(), lat.begin() + std::min<std::size_t>(n / 20, 20000));  // warm-up
  return lat;
}

// ------------------------------------------------------------------------ idle
// Producer sleeps between messages so the consumer is genuinely idle when each one arrives.
struct IdleRow {
  std::string name;
  std::vector<std::uint64_t> raw_ps;
  double cpu_pct;
};

template <bool Hybrid>
IdleRow idle_run(const Config& c) {
  using Raw = spsc::SpscQueue<std::uint64_t, 1024>;
  using Q = std::conditional_t<Hybrid, spsc::BlockingSpsc<Raw>, Raw>;
  auto q = std::make_unique<Q>();
  const std::size_t n = c.idle_msgs;
  std::vector<std::uint64_t> lat(n);
  double cpu_pct = 0;
  StartGate gate;

  std::thread cons([&] {
    pin_this_thread(c.cpu_b);
    gate.arrive_and_wait();
    const std::uint64_t cpu0 = thread_cpu_ns(), w0 = now_ns();
    std::uint64_t ts = 0;
    for (std::size_t i = 0; i < n; ++i) {
      if constexpr (Hybrid) { if (!q->pop(ts)) break; } else while (!q->try_pop(ts)) cpu_relax();
      const std::uint64_t t = Clock::ticks();
      lat[i] = Clock::to_ps(t > ts ? t - ts : 0);
    }
    const std::uint64_t cpu1 = thread_cpu_ns(), w1 = now_ns();
    cpu_pct = 100.0 * static_cast<double>(cpu1 - cpu0) / static_cast<double>(w1 - w0);
  });
  std::thread prod([&] {
    pin_this_thread(c.cpu_a);
    gate.arrive_and_wait();
    for (std::size_t i = 0; i < n; ++i) {
      std::this_thread::sleep_for(std::chrono::microseconds(c.idle_gap_us));
      const std::uint64_t ts = Clock::ticks();
      if constexpr (Hybrid) q->push(ts); else while (!q->try_push(ts)) cpu_relax();
    }
  });
  gate.wait_all(2);
  gate.release();
  prod.join();
  cons.join();
  lat.erase(lat.begin(), lat.begin() + std::min<std::size_t>(5, n / 4));
  return {Hybrid ? "hybrid spin/yield/sleep" : "spin only", std::move(lat), cpu_pct};
}

// ------------------------------------------------------------------------ MPMC
// P producers push disjoint ranges of 0..N-1. Consumers exit once producers are done AND the
// queue is empty. Verified by count and sum (each value delivered exactly once).
template <class Q>
double mpmc_once(const Config& c, int P, int C, bool& ok) {
  auto q = std::make_unique<Q>();
  const std::uint64_t per = c.items / P, total = per * P;
  StartGate gate;
  std::atomic<bool> producers_done{false};
  std::vector<std::uint64_t> sum(C, 0), cnt(C, 0);
  auto cpus = allowed_cpus();
  auto cpu_for = [&](int k) { return cpus.empty() ? -1 : cpus[static_cast<std::size_t>(k) % cpus.size()]; };

  std::vector<std::thread> cons, prod;
  for (int k = 0; k < C; ++k)
    cons.emplace_back([&, k] {
      pin_this_thread(cpu_for(P + k));
      gate.arrive_and_wait();
      std::uint64_t v, s = 0, n = 0;
      for (;;) {
        if (q->try_pop(v)) { s += v; ++n; continue; }
        if (producers_done.load(std::memory_order_acquire)) {
          if (q->try_pop(v)) { s += v; ++n; continue; }  // final drain after the flag
          break;
        }
        cpu_relax();
      }
      sum[k] = s;
      cnt[k] = n;
    });
  for (int p = 0; p < P; ++p)
    prod.emplace_back([&, p] {
      pin_this_thread(cpu_for(p));
      gate.arrive_and_wait();
      for (std::uint64_t i = 0; i < per; ++i)
        while (!q->try_push(p * per + i)) cpu_relax();
    });

  gate.wait_all(P + C);
  const std::uint64_t t0 = now_ns();
  gate.release();
  for (auto& t : prod) t.join();
  producers_done.store(true, std::memory_order_release);
  for (auto& t : cons) t.join();
  const std::uint64_t t1 = now_ns();

  std::uint64_t s = 0, n = 0;
  for (int k = 0; k < C; ++k) { s += sum[k]; n += cnt[k]; }
  ok = ok && n == total && s == total * (total - 1) / 2;
  return static_cast<double>(total) / (static_cast<double>(t1 - t0) * 1e-3);
}

// ---------------------------------------------------------------------- varlen
// Variable-length messages (8..240 B payload, mean ~124 B) through 64 KiB of ring memory:
//   ByteRing           records packed back to back (claim/commit + poll, both in place)
//   fixed 256 B slots  the usual alternative: every message occupies a whole slot
// Both producers copy exactly `len` payload bytes and both consumers read in place, so the only
// difference is layout/density: the ring holds ~2x the messages and touches fewer cache lines.
constexpr std::size_t kVarRingBytes = 1 << 16;
constexpr std::size_t kVarTable = 4096;

struct VarSizes {
  std::size_t len[kVarTable];
  double mean_len = 0, mean_record = 0;
  VarSizes() {
    std::uint64_t s = 88172645463325252ull;
    double sl = 0, sr = 0;
    for (auto& l : len) {
      s ^= s >> 12; s ^= s << 25; s ^= s >> 27;
      l = 8 + 8 * static_cast<std::size_t>((s * 2685821657736338717ull) % 30);  // 8..240 B
      sl += static_cast<double>(l);
      sr += static_cast<double>(spsc::ByteRing<kVarRingBytes>::record_size(l));
    }
    mean_len = sl / kVarTable;
    mean_record = sr / kVarTable;
  }
};
const VarSizes& var_sizes() {
  static const VarSizes v;
  return v;
}

struct FixedSlot {  // 256 B: 16 B header + up to 240 B payload (the typical fixed-slot protocol)
  std::uint64_t seq;
  std::uint32_t len;
  std::uint32_t pad;
  unsigned char data[240];
};
static_assert(sizeof(FixedSlot) == 256, "slot is 256 B");

double varlen_once(const Config& c, int kind, bool& ok) {
  using Ring = spsc::ByteRing<kVarRingBytes>;
  using Fixed = spsc::SpscQueue<FixedSlot, kVarRingBytes / sizeof(FixedSlot), Layout::PaddedCached>;
  const auto& sz = var_sizes();
  const std::uint64_t n = std::max<std::uint64_t>(c.items / 4, 1000);
  std::unique_ptr<Ring> ring;
  std::unique_ptr<Fixed> fixed;
  if (kind == 0) ring = std::make_unique<Ring>(); else fixed = std::make_unique<Fixed>();
  StartGate gate;
  std::atomic<bool> good{true};
  std::uint64_t t1 = 0;
  unsigned char src[240];
  std::memset(src, 0xA5, sizeof src);

  std::thread cons([&] {
    pin_this_thread(c.cpu_b);
    gate.arrive_and_wait();
    std::uint64_t expect = 0;
    while (expect < n) {
      std::size_t k;
      if (kind == 0) {
        k = ring->poll([&](int, const void* d, std::size_t) {
          std::uint64_t s;
          std::memcpy(&s, d, 8);
          if (s != expect++) good.store(false, std::memory_order_relaxed);
        });
      } else {
        k = fixed->consume_n(
            [&](FixedSlot& m) { if (m.seq != expect++) good.store(false, std::memory_order_relaxed); }, 64);
      }
      if (!good.load(std::memory_order_relaxed)) break;
      if (!k) cpu_relax();
    }
    t1 = now_ns();
  });
  std::thread prod([&] {
    pin_this_thread(c.cpu_a);
    gate.arrive_and_wait();
    for (std::uint64_t i = 0; i < n;) {
      if (!good.load(std::memory_order_relaxed)) return;
      const std::size_t len = sz.len[i % kVarTable];
      if (kind == 0) {
        void* p = ring->try_claim(len);
        if (!p) { cpu_relax(); continue; }
        std::memcpy(p, src, len);
        std::memcpy(p, &i, 8);
        ring->commit();
      } else {
        void* p = fixed->try_reserve();
        if (!p) { cpu_relax(); continue; }
        auto* m = ::new (p) FixedSlot;
        m->seq = i;
        m->len = static_cast<std::uint32_t>(len);
        std::memcpy(m->data, src, len);
        fixed->commit();
      }
      ++i;
    }
  });
  gate.wait_all(2);
  const std::uint64_t t0 = now_ns();
  gate.release();
  cons.join();
  prod.join();
  ok = ok && good.load();
  return static_cast<double>(n) / (static_cast<double>(t1 - t0) * 1e-3);
}

// ----------------------------------------------------------------- shared memory
// The SAME SpscQueue, but producer and consumer are two PROCESSES (fork) that map one POSIX
// shared-memory region; the child re-attaches by name. Shows that crossing the process boundary
// costs nothing extra: it is the same cache-line transfers between two cores.
struct ShmSync {
  alignas(spsc::kCacheLine) std::atomic<std::uint32_t> ready{0};
  alignas(spsc::kCacheLine) std::atomic<std::uint32_t> go{0};
  alignas(spsc::kCacheLine) std::atomic<std::uint64_t> t1{0};
  std::atomic<std::uint32_t> ok{1};
};
struct ShmBlock {
  BatchQ q;  // SpscQueue<uint64_t, kCap, PaddedCached>
  ShmSync sync;
};

double shm_once(const Config& c, bool& ok) {
  static int serial = 0;
  const std::string name = "/spsc_b" + std::to_string(::getpid() % 100000) + "_" + std::to_string(serial++);
  auto region = spsc::ShmRegion::create(name, sizeof(ShmBlock));
  auto* blk = spsc::construct_in_shm<ShmBlock>(region);
  const std::uint64_t n = c.items;

  std::fflush(nullptr);  // do not duplicate buffered output into the child
  const pid_t pid = ::fork();
  if (pid < 0) { ok = false; return 0; }
  if (pid == 0) {  // ---- child = consumer
    ::alarm(300);  // never hang a CI box if the parent dies
    try {
      auto r = spsc::ShmRegion::open(name, sizeof(ShmBlock));
      auto* b = spsc::attach_in_shm<ShmBlock>(r);
      pin_this_thread(c.cpu_b);
      b->sync.ready.store(1, std::memory_order_release);
      while (!b->sync.go.load(std::memory_order_acquire)) cpu_relax();
      std::uint64_t expect = 0, v;
      bool good = true;
      while (expect < n) {
        if (b->q.try_pop(v)) {
          if (v != expect) { good = false; break; }
          ++expect;
        } else {
          cpu_relax();
        }
      }
      b->sync.t1.store(now_ns(), std::memory_order_relaxed);
      b->sync.ok.store(good ? 1 : 0, std::memory_order_relaxed);
      ::_exit(0);
    } catch (...) {
      ::_exit(3);
    }
  }
  ::alarm(300);
  pin_this_thread(c.cpu_a);
  while (!blk->sync.ready.load(std::memory_order_acquire)) cpu_relax();
  const std::uint64_t t0 = now_ns();
  blk->sync.go.store(1, std::memory_order_release);
  for (std::uint64_t i = 0; i < n; ++i)
    while (!blk->q.try_push(i)) cpu_relax();
  int st = 0;
  ::waitpid(pid, &st, 0);
  ::alarm(0);
  ok = ok && WIFEXITED(st) && WEXITSTATUS(st) == 0 && blk->sync.ok.load() == 1;
  return static_cast<double>(n) / (static_cast<double>(blk->sync.t1.load() - t0) * 1e-3);
}

// -------------------------------------------------------------------- printing
struct LatResult {
  std::string name;
  std::vector<std::uint64_t> raw;  // picoseconds
};

std::string sanitize(const std::string& s) {
  std::string o;
  for (char ch : s) o += std::isalnum(static_cast<unsigned char>(ch)) ? ch : '_';
  return o;
}

// `sorted_ps` must already be sorted (summarize() sorts in place).
void maybe_write_csv(const Config& c, const char* tag, const std::string& name,
                     const std::vector<std::uint64_t>& sorted_ps, double ps_per_unit) {
  if (c.csv_dir.empty()) return;
  std::filesystem::create_directories(c.csv_dir);
  const std::string path = c.csv_dir + "/" + tag + "_" + sanitize(name) + ".csv";
  if (write_percentile_csv(path, sorted_ps, ps_per_unit)) std::printf("    wrote %s\n", path.c_str());
  else std::printf("    WARNING: could not write %s\n", path.c_str());
}

void print_lat_table(const Config& c, const char* tag, const char* title, std::vector<LatResult>& rows,
                     double ps_per_unit, bool hist) {
  std::printf("\n%s\n", title);
  std::printf("  %-26s %9s %9s %9s %9s %9s %10s %9s\n", "queue (ns)", "p50", "p90", "p99", "p99.9",
              "p99.99", "max", "mean");
  for (auto& r : rows) {
    Summary s = summarize(r.raw);
    std::printf("  %-26s %9.1f %9.1f %9.1f %9.1f %9.1f %10.1f %9.1f\n", r.name.c_str(), s.p50 / ps_per_unit,
                s.p90 / ps_per_unit, s.p99 / ps_per_unit, s.p999 / ps_per_unit, s.p9999 / ps_per_unit,
                s.max / ps_per_unit, s.mean / ps_per_unit);
  }
  for (auto& r : rows) maybe_write_csv(c, tag, r.name, r.raw, ps_per_unit);  // raw is sorted by now
  if (hist)
    for (auto& r : rows) {
      std::printf("\n    histogram: %s\n", r.name.c_str());
      print_histogram(r.raw, ps_per_unit);
    }
}

void print_tp_table(const char* title, const std::vector<TpResult>& rows, const char* unit = "items/s") {
  if (*title) std::printf("\n%s\n", title);
  std::printf("  %-26s %10s   %-19s %6s %9s\n", "", "median", "95% CI of median", "CV", "vs first");
  for (std::size_t i = 0; i < rows.size(); ++i) {
    const auto& r = rows[i];
    const auto& f = rows.front();
    const bool overlap = i > 0 && !(r.ci_lo > f.ci_hi || r.ci_hi < f.ci_lo);
    std::printf("  %-26s %8.1f M   [%7.1f, %7.1f] %5.1f%% %7.2fx%s%s\n", r.name.c_str(), r.median, r.ci_lo,
                r.ci_hi, r.cv, r.median / f.median, overlap ? " ~" : "",
                r.ok ? "" : "   ** ORDER CHECK FAILED **");
  }
  std::printf("  (%s, millions; higher is better.  ~ = CI overlaps the first row: not clearly different.\n"
              "   CIs come from few repetitions; treat them as a spread indicator.)\n", unit);
}

struct Results {
  std::vector<TpResult> tp;
  std::vector<LatResult> pp, ow;
};

template <class Q>
void run_queue(const std::string& name, const Config& c, Results& res) {
  if (c.wants("throughput")) res.tp.push_back(run_throughput<Q>(name, c));
  if (c.wants("latency")) {
    std::fprintf(stderr, "  [%s] ping-pong...\n", name.c_str());
    res.pp.push_back({name, pingpong<Q>(c)});
    std::fprintf(stderr, "  [%s] one-way...\n", name.c_str());
    res.ow.push_back({name, oneway<Q>(c)});
  }
}

template <std::size_t N>
void payload_row(const Config& c) {
  const int reps = std::min(c.reps, 3);
  bool ok = true;
  double r[3];
  for (int v = 0; v < 3; ++v) {
    payload_once<N>(c, v, ok);
    std::vector<double> x;
    for (int i = 0; i < reps; ++i) x.push_back(payload_once<N>(c, v, ok));
    r[v] = median_of(x);
  }
  std::printf("  %5zu B %12.1f M %12.1f M %12.1f M %8.2fx   (%.1f GB/s zero-copy)%s\n", N, r[0], r[1], r[2],
              r[2] / r[0], r[2] * 1e6 * N / 1e9, ok ? "" : "  ** CHECK FAILED **");
}

void run_mpmc(const Config& c, bool mpsc) {
  using M = spsc::MpmcQueue<std::uint64_t, kCap>;
  using X = MutexQueue<std::uint64_t, kCap>;
  struct Col {
    const char* name;
    std::function<double(const Config&, int, int, bool&)> run;
  };
  auto med = [](auto tag) {
    using Q = typename decltype(tag)::type;
    return [](const Config& c, int P, int C, bool& ok) {
      mpmc_once<Q>(c, P, C, ok);  // warm-up
      std::vector<double> r;
      for (int i = 0; i < c.reps; ++i) r.push_back(mpmc_once<Q>(c, P, C, ok));
      return median_of(r);
    };
  };
  struct Tag_M { using type = M; };
  struct Tag_X { using type = X; };
  struct Tag_F { using type = FanInAdapter<std::uint64_t, kCap>; };
  std::vector<Col> cols;
  if (mpsc) cols.push_back({"FanInMpsc (per-prod rings)", med(Tag_F{})});
  cols.push_back({"MpmcQueue (Vyukov)", med(Tag_M{})});
  cols.push_back({"std::mutex ring", med(Tag_X{})});
#if BENCH_HAVE_MOODYCAMEL
  struct Tag_C { using type = MoodycamelQueue<std::uint64_t, kCap>; };
  cols.push_back({"moodycamel (unbounded)", med(Tag_C{})});
#endif
  const int ncpu = static_cast<int>(allowed_cpus().size());
  std::size_t base = 0;  // index of the mutex column: the baseline for "best vs mutex"
  for (std::size_t i = 0; i < cols.size(); ++i)
    if (std::strstr(cols[i].name, "mutex")) base = i;
  std::printf("\n%s THROUGHPUT (P producers x C consumers; M items/s, median of %d; %d CPUs available)\n",
              mpsc ? "MPSC" : "MPMC", c.reps, ncpu);
  std::printf("  %-7s", "P x C");
  for (auto& col : cols) std::printf(" %24s", col.name);
  std::printf("   best vs mutex\n");
  const std::vector<std::pair<int, int>> cfgs = mpsc ? std::vector<std::pair<int, int>>{{1, 1}, {2, 1}, {4, 1}, {8, 1}}
                                                       : std::vector<std::pair<int, int>>{{1, 1}, {2, 2}, {4, 4}};
  for (auto [P, C] : cfgs) {
    if (P + C > ncpu && !c.force) {
      std::printf("  %dx%-5d (skipped: needs %d CPUs, have %d; use --force)\n", P, C, P + C, ncpu);
      continue;
    }
    bool ok = true;
    std::printf("  %dx%-5d", P, C);
    std::vector<double> v;
    for (auto& col : cols) { v.push_back(col.run(c, P, C, ok)); std::printf(" %22.1f M", v.back()); }
    const double best = *std::max_element(v.begin(), v.end());
    std::printf("   %6.2fx%s\n", best / v[base], ok ? "" : "   ** VERIFY FAILED **");
  }
#if !BENCH_HAVE_MOODYCAMEL
  std::printf("  (moodycamel column skipped: concurrentqueue.h not found; see README)\n");
#endif
}

void usage() {
  std::puts(
      "usage: spsc_bench [--mode all|throughput|latency|falsesharing|batch|payload|idle|mpmc|mpsc|varlen|shm]\n"
      "                  [--items N] [--reps N] [--pp-iters N] [--ow-msgs N] [--gap-ns N]\n"
      "                  [--idle-msgs N] [--idle-gap-us N] [--cpu-a N --cpu-b N]\n"
      "                  [--layout packed|padded|cached|all] [--clock auto|tsc|steady]\n"
      "                  [--csv DIR] [--co] [--hist] [--force]");
}

}  // namespace

int main(int argc, char** argv) {
  Config c;
  for (int i = 1; i < argc; ++i) {
    auto is = [&](const char* f) { return std::strcmp(argv[i], f) == 0; };
    auto next = [&]() -> const char* {
      if (i + 1 >= argc) { usage(); std::exit(2); }
      return argv[++i];
    };
    if (is("--mode")) c.mode = next();
    else if (is("--items")) c.items = std::strtoull(next(), nullptr, 10);
    else if (is("--reps")) c.reps = std::atoi(next());
    else if (is("--pp-iters")) c.pp_iters = std::strtoull(next(), nullptr, 10);
    else if (is("--ow-msgs")) c.ow_msgs = std::strtoull(next(), nullptr, 10);
    else if (is("--gap-ns")) c.gap_ns = std::strtoull(next(), nullptr, 10);
    else if (is("--idle-msgs")) c.idle_msgs = std::strtoull(next(), nullptr, 10);
    else if (is("--idle-gap-us")) c.idle_gap_us = std::strtoull(next(), nullptr, 10);
    else if (is("--cpu-a")) c.cpu_a = std::atoi(next());
    else if (is("--cpu-b")) c.cpu_b = std::atoi(next());
    else if (is("--layout")) c.layout = next();
    else if (is("--clock")) c.clock = next();
    else if (is("--csv")) c.csv_dir = next();
    else if (is("--co")) c.co = true;
    else if (is("--hist")) c.hist = true;
    else if (is("--force")) c.force = true;
    else { usage(); return 2; }
  }

  // ---- core selection
  CorePair cp = pick_core_pair();
  if (c.cpu_a < 0 || c.cpu_b < 0) { c.cpu_a = cp.a; c.cpu_b = cp.b; }
  else {
    cp.usable = c.cpu_a != c.cpu_b;
    cp.distinct_physical = cp.usable;
  }
  if (!cp.usable && !c.force) {
    std::fprintf(stderr,
                 "error: need two CPUs in the affinity mask (found %zu). Spin-waiting threads on a\n"
                 "single CPU only measure scheduler time slices. Use --cpu-a/--cpu-b, or --force.\n",
                 allowed_cpus().size());
    return 1;
  }
  if (pinning_supported()) {
    const bool pin_ok = pin_this_thread(c.cpu_a);  // sanity: affinity syscall works at all
    std::printf("SPSC benchmark   producer -> cpu%d, consumer -> cpu%d%s\n", c.cpu_a, c.cpu_b,
                cp.distinct_physical ? " (different physical cores)"
                                     : " (WARNING: SMT siblings / same CPU — numbers not comparable)");
    if (!pin_ok) std::printf("WARNING: pthread_setaffinity_np failed; threads are not pinned\n");
  } else {
    std::printf("SPSC benchmark   WARNING: this OS has no thread pinning (macOS). Threads float across\n"
                "cores (QoS user-interactive requested). Results are indicative, not pinned-core numbers.\n");
  }

  // ---- clock
  bool tsc = false;
  if (c.clock != "steady") tsc = try_enable_tsc();
  if (c.clock == "tsc" && !tsc)
    std::printf("WARNING: --clock tsc requested but no invariant TSC / not x86 Linux; using steady_clock\n");
#ifdef NDEBUG
  std::printf("build: optimised   cache line: %zu B   queue capacity: %zu x 8 B\n", spsc::kCacheLine, kCap);
  {
    const double cost = timer_floor_ns(), step = clock_granularity_ns();
    std::printf("clock: %s%s   read cost: %.1f ns   ", Clock::name(),
                tsc ? (" @ " + std::to_string(1000.0 / Clock::ps_per_tick).substr(0, 5) + " GHz").c_str() : "",
                cost);
    if (step > 1.5 * cost)
      std::printf("resolution: %.1f ns  (coarse: latencies below are quantised to this)\n", step);
    else
      std::printf("resolution: finer than one read\n");
  }
#else
  std::printf("WARNING: built without NDEBUG/-O2 — do not trust these numbers\n");
#endif

  using Ours = spsc::SpscQueue<std::uint64_t, kCap, Layout::PaddedCached>;
  using Mtx = MutexQueue<std::uint64_t, kCap>;
  using Mpmc = spsc::MpmcQueue<std::uint64_t, kCap>;
#if BENCH_HAVE_BOOST
  using Bst = BoostQueue<std::uint64_t, kCap>;
#endif

  if (c.wants("throughput") || c.wants("latency")) {
    Results res;
    run_queue<Ours>("spsc::SpscQueue (ours)", c, res);
    run_queue<Mpmc>("MpmcQueue (CAS, MPMC)", c, res);
    run_queue<Mtx>("std::mutex ring", c, res);
#if BENCH_HAVE_BOOST
    run_queue<Bst>("boost::lockfree::spsc", c, res);
#else
    std::printf("\n(boost/lockfree not found at compile time — Boost column skipped)\n");
#endif
    if (!res.tp.empty()) print_tp_table("THROUGHPUT", res.tp);
    if (!res.pp.empty()) {
      print_lat_table(c, "pingpong", "PING-PONG one-way latency = RTT/2 (includes ~half the clock read cost)",
                      res.pp, 2000.0, c.hist);
      print_lat_table(c, "oneway",
                      c.co ? "ONE-WAY latency, coordinated-omission-correct (stamp = intended send time)"
                           : "ONE-WAY latency, producer stamps / consumer reads (paced; queue ~empty)",
                      res.ow, 1000.0, c.hist);
    }
  }

  if (c.wants("falsesharing")) {
    using P = spsc::SpscQueue<std::uint64_t, kCap, Layout::Packed>;
    using Pd = spsc::SpscQueue<std::uint64_t, kCap, Layout::Padded>;
    using Pc = spsc::SpscQueue<std::uint64_t, kCap, Layout::PaddedCached>;
    std::printf("\nFALSE SHARING EXPERIMENT (identical algorithm, only memory layout differs)\n");
    {
      P a; Pd b; Pc d;
      std::printf("  head->tail distance: packed=%td B   padded=%td B   padded+cached=%td B  (line=%zu B)\n",
                  a.index_distance_bytes(), b.index_distance_bytes(), d.index_distance_bytes(),
                  spsc::kCacheLine);
    }
    std::vector<TpResult> rows;
    const bool all = c.layout == "all";
    if (all || c.layout == "packed") rows.push_back(run_throughput<P>(spsc::to_string(Layout::Packed), c));
    if (all || c.layout == "padded") rows.push_back(run_throughput<Pd>(spsc::to_string(Layout::Padded), c));
    if (all || c.layout == "cached") rows.push_back(run_throughput<Pc>(spsc::to_string(Layout::PaddedCached), c));
    print_tp_table("", rows);
  }

  if (c.wants("batch")) {
    std::vector<TpResult> rows;
    for (std::size_t b : {std::size_t(1), std::size_t(8), std::size_t(32), std::size_t(128)})
      rows.push_back(measure(b == 1 ? "single try_push/try_pop" : "bulk n=" + std::to_string(b), c.reps,
                             [&](bool& ok) { return batch_once(c, b, ok); }));
    print_tp_table("BATCH API (one release store per batch; 8 B items)", rows);
  }

  if (c.wants("payload")) {
    std::printf("\nPAYLOAD SIZE (M msgs/s, median of %d)   producer fills only the 8 B header\n",
                std::min(c.reps, 3));
    std::printf("  %7s %14s %14s %14s %9s\n", "size", "copy", "bulk-32 copy", "zero-copy", "zc/copy");
    payload_row<8>(c);
    payload_row<64>(c);
    payload_row<256>(c);
    payload_row<1024>(c);
  }

  if (c.wants("idle")) {
    std::vector<IdleRow> rows;
    rows.push_back(idle_run<false>(c));
    rows.push_back(idle_run<true>(c));
    std::printf("\nIDLE WAKE-UP (%zu msgs, %llu us apart: consumer is idle when each arrives)\n", c.idle_msgs,
                static_cast<unsigned long long>(c.idle_gap_us));
    std::printf("  %-26s %10s %10s %10s %14s\n", "consumer wait strategy", "p50 (us)", "p99 (us)", "max (us)",
                "consumer CPU");
    for (auto& r : rows) {
      Summary s = summarize(r.raw_ps);
      std::printf("  %-26s %10.2f %10.2f %10.2f %13.1f%%\n", r.name.c_str(), s.p50 / 1e6, s.p99 / 1e6,
                  s.max / 1e6, r.cpu_pct);
    }
    for (auto& r : rows) maybe_write_csv(c, "idle", r.name, r.raw_ps, 1000.0);  // sorted by summarize
  }

  if (c.wants("varlen")) {
    const auto& sz = var_sizes();
    std::vector<TpResult> rows;
    rows.push_back(measure("ByteRing (variable-length)", std::min(c.reps, 5),
                           [&](bool& ok) { return varlen_once(c, 0, ok); }));
    rows.push_back(measure("fixed 256 B slots", std::min(c.reps, 5), [&](bool& ok) { return varlen_once(c, 1, ok); }));
    print_tp_table("VARIABLE-LENGTH MESSAGES (8..240 B payload, 64 KiB of ring memory each)", rows, "messages/s");
    std::printf("  payload throughput: ByteRing %.2f GB/s, fixed slots %.2f GB/s (mean payload %.0f B)\n",
                rows[0].median * 1e6 * sz.mean_len / 1e9, rows[1].median * 1e6 * sz.mean_len / 1e9, sz.mean_len);
    std::printf("  capacity at equal memory: ByteRing ~%.0f messages, fixed slots %zu messages\n",
                static_cast<double>(kVarRingBytes) / sz.mean_record, kVarRingBytes / sizeof(FixedSlot));
  }

  if (c.wants("shm")) {
    std::vector<TpResult> rows;
    rows.push_back(measure("two threads (in-process)", c.reps, [&](bool& ok) { return throughput_once<BatchQ>(c, ok); }));
    rows.push_back(measure("two processes (shm)", c.reps, [&](bool& ok) { return shm_once(c, ok); }));
    print_tp_table("SHARED MEMORY (same SpscQueue, 8 B items; fork + POSIX shm, child attaches by name)", rows);
  }

  if (c.wants("mpmc")) run_mpmc(c, /*mpsc=*/false);
  if (c.wants("mpsc")) run_mpmc(c, /*mpsc=*/true);
  return 0;
}
