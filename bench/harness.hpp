// SPDX-License-Identifier: MIT
// harness.hpp — thread pinning, core selection, timing and percentile helpers.
#pragma once

#include <pthread.h>
#include <sched.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <fstream>
#include <utility>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#if defined(__x86_64__) || defined(__i386__)
#include <immintrin.h>
#include <x86intrin.h>
#endif
#include <time.h>

namespace harness {

// Spin-wait hint: PAUSE on x86 (saves power, avoids memory-order machine clears
// on loop exit, yields to the SMT sibling), YIELD on ARM.
inline void cpu_relax() noexcept {
#if defined(__x86_64__) || defined(__i386__)
  _mm_pause();
#elif defined(__aarch64__)
  asm volatile("yield" ::: "memory");
#else
  std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
}

// CLOCK_MONOTONIC via the vDSO (~20 ns). Consistent across cores on any modern
// Linux box with an invariant TSC, which is what makes one-way timestamps valid.
inline std::uint64_t now_ns() noexcept {
  return static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

// ----------------------------------------------------------------- clock
// Latency clock. Default: steady_clock (ns). On x86 Linux with an invariant TSC we can use
// rdtsc instead, which has ~0.5 ns resolution. (Read cost is NOT necessarily lower: with the
// lfence pair that keeps rdtsc from being reordered it was ~27 ns vs ~25 ns for steady_clock
// in a VM; the startup banner prints the measured cost.) Ticks are converted to PICOSECONDS
// so sub-ns resolution survives (RTT/2 stays exact too).
// NOTE: Apple silicon's timer ticks at 24 MHz (41.7 ns); that quantisation cannot be
// improved from user space, so Mac latency numbers are multiples of ~41.7 ns.
struct Clock {
  inline static bool use_tsc = false;
  inline static double ps_per_tick = 1000.0;  // steady_clock: 1 tick = 1 ns

  static inline std::uint64_t ticks() noexcept {
#if defined(__x86_64__) || defined(__i386__)
    if (use_tsc) {
      _mm_lfence();  // keep rdtsc from being reordered with the code being timed
      const std::uint64_t t = __rdtsc();
      _mm_lfence();
      return t;
    }
#endif
    return now_ns();
  }
  static std::uint64_t to_ps(std::uint64_t dticks) noexcept {
    return static_cast<std::uint64_t>(static_cast<double>(dticks) * ps_per_tick + 0.5);
  }
  static std::uint64_t ns_to_ticks(std::uint64_t ns) noexcept {
    return static_cast<std::uint64_t>(static_cast<double>(ns) * 1000.0 / ps_per_tick);
  }
  static const char* name() noexcept { return use_tsc ? "rdtsc (calibrated)" : "steady_clock"; }
};

// Enables the TSC clock if the CPU advertises a constant, non-stopping TSC (Linux/x86 only),
// then calibrates ticks->time against steady_clock for ~100 ms. Returns true if enabled.
inline bool try_enable_tsc() {
#if defined(__x86_64__) && defined(__linux__)
  std::ifstream f("/proc/cpuinfo");
  std::string line;
  bool constant = false, nonstop = false;
  while (std::getline(f, line)) {
    if (line.rfind("flags", 0) == 0) {
      constant = line.find(" constant_tsc") != std::string::npos;
      nonstop = line.find(" nonstop_tsc") != std::string::npos;
      break;
    }
  }
  if (!(constant && nonstop)) return false;
  const std::uint64_t n0 = now_ns();
  const std::uint64_t c0 = __rdtsc();
  while (now_ns() - n0 < 100'000'000ull) {}
  const std::uint64_t c1 = __rdtsc();
  const std::uint64_t n1 = now_ns();
  Clock::ps_per_tick = static_cast<double>(n1 - n0) * 1000.0 / static_cast<double>(c1 - c0);
  Clock::use_tsc = true;
  return true;
#else
  return false;
#endif
}

// CPU time consumed by the calling thread (for the idle/hybrid-wait experiment).
inline std::uint64_t thread_cpu_ns() noexcept {
  timespec ts;
  clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts);
  return static_cast<std::uint64_t>(ts.tv_sec) * 1'000'000'000ull + static_cast<std::uint64_t>(ts.tv_nsec);
}

// ------------------------------------------------------------------ affinity
// Hard affinity exists only on Linux. macOS offers no equivalent (and Apple silicon ignores
// affinity hints), so there we only request the highest QoS class, which biases the
// scheduler toward performance cores, and report that pinning is NOT in effect.
constexpr bool pinning_supported() {
#ifdef __linux__
  return true;
#else
  return false;
#endif
}

inline bool pin_this_thread(int cpu) {
#ifdef __linux__
  if (cpu < 0) return false;
  cpu_set_t set;
  CPU_ZERO(&set);
  CPU_SET(cpu, &set);
  return pthread_setaffinity_np(pthread_self(), sizeof(set), &set) == 0;
#else
  (void)cpu;
#ifdef __APPLE__
  pthread_set_qos_class_self_np(QOS_CLASS_USER_INTERACTIVE, 0);
#endif
  return false;
#endif
}

inline std::vector<int> allowed_cpus() {
  std::vector<int> v;
#ifdef __linux__
  cpu_set_t set;
  CPU_ZERO(&set);
  if (sched_getaffinity(0, sizeof(set), &set) == 0)
    for (int i = 0; i < CPU_SETSIZE; ++i)
      if (CPU_ISSET(i, &set)) v.push_back(i);
#else
  unsigned n = std::thread::hardware_concurrency();
  for (unsigned i = 0; i < n; ++i) v.push_back(static_cast<int>(i));
#endif
  return v;
}

// Parses "0,4" / "0-3" / "0-1,8-9" (the sysfs cpulist format).
inline std::vector<int> parse_cpu_list(const std::string& s) {
  std::vector<int> out;
  std::stringstream ss(s);
  std::string tok;
  while (std::getline(ss, tok, ',')) {
    auto dash = tok.find('-');
    if (dash == std::string::npos) {
      out.push_back(std::atoi(tok.c_str()));
    } else {
      int lo = std::atoi(tok.substr(0, dash).c_str());
      int hi = std::atoi(tok.substr(dash + 1).c_str());
      for (int i = lo; i <= hi; ++i) out.push_back(i);
    }
  }
  return out;
}

inline std::vector<int> smt_siblings(int cpu) {
#ifndef __linux__
  return {cpu};
#endif
  std::ifstream f("/sys/devices/system/cpu/cpu" + std::to_string(cpu) +
                  "/topology/thread_siblings_list");
  std::string line;
  if (f && std::getline(f, line)) return parse_cpu_list(line);
  return {cpu};
}

struct CorePair {
  int a = -1, b = -1;
  bool distinct_physical = false;  // false => SMT siblings or same CPU (numbers will differ!)
  bool usable = false;             // false => fewer than 2 CPUs available
};

// Pick two allowed CPUs that live on *different physical cores* so we measure true
// cross-core cache-line transfer rather than SMT-sibling L1 sharing.
inline CorePair pick_core_pair() {
  CorePair p;
  auto cpus = allowed_cpus();
  if (cpus.size() < 2) {
    if (!cpus.empty()) p.a = p.b = cpus[0];
    return p;
  }
  p.usable = true;
  p.a = cpus[0];
  auto sib = smt_siblings(p.a);
  for (std::size_t i = 1; i < cpus.size(); ++i) {
    if (std::find(sib.begin(), sib.end(), cpus[i]) == sib.end()) {
      p.b = cpus[i];
      p.distinct_physical = true;
      return p;
    }
  }
  p.b = cpus[1];
  return p;
}

// ------------------------------------------------------------------- sync
// Both worker threads pin themselves, arrive, then spin until released together.
struct StartGate {
  std::atomic<int> ready{0};
  std::atomic<bool> go{false};
  void arrive_and_wait() {
    ready.fetch_add(1, std::memory_order_acq_rel);
    while (!go.load(std::memory_order_acquire)) cpu_relax();
  }
  void wait_all(int n) {
    while (ready.load(std::memory_order_acquire) < n) cpu_relax();
  }
  void release() { go.store(true, std::memory_order_release); }
};

// ------------------------------------------------------------------ stats
struct Summary {
  std::size_t n = 0;
  double mean = 0;
  std::uint64_t min = 0, p50 = 0, p90 = 0, p99 = 0, p999 = 0, p9999 = 0, max = 0;
};

// Sorts `v` in place. Nearest-rank percentiles.
inline Summary summarize(std::vector<std::uint64_t>& v) {
  Summary s;
  s.n = v.size();
  if (v.empty()) return s;
  std::sort(v.begin(), v.end());
  auto pct = [&](double q) {
    std::size_t idx = static_cast<std::size_t>(std::ceil(q * static_cast<double>(v.size())));
    idx = idx == 0 ? 0 : idx - 1;
    return v[std::min(idx, v.size() - 1)];
  };
  long double sum = 0;
  for (auto x : v) sum += x;
  s.mean = static_cast<double>(sum / v.size());
  s.min = v.front();
  s.max = v.back();
  s.p50 = pct(0.50);
  s.p90 = pct(0.90);
  s.p99 = pct(0.99);
  s.p999 = pct(0.999);
  s.p9999 = pct(0.9999);
  return s;
}

// ----------------------------------------------------------- statistics helpers
inline double median_sorted(const std::vector<double>& v) {  // v must be sorted, non-empty
  const std::size_t n = v.size();
  return n % 2 ? v[n / 2] : 0.5 * (v[n / 2 - 1] + v[n / 2]);
}

// Percentile-bootstrap 95 % confidence interval for the MEDIAN of `v`. Deterministic (fixed
// seed). With the handful of repetitions a benchmark run has, treat it as a coarse spread
// indicator, not a precise statistic.
inline std::pair<double, double> bootstrap_median_ci(const std::vector<double>& v, int iters = 4000,
                                                     double alpha = 0.05) {
  if (v.empty()) return {0, 0};
  if (v.size() == 1) return {v[0], v[0]};
  std::uint64_t s = 0x9E3779B97F4A7C15ull;
  auto rnd = [&s]() { s ^= s >> 12; s ^= s << 25; s ^= s >> 27; return s * 2685821657736338717ull; };
  std::vector<double> meds, sample(v.size());
  meds.reserve(iters);
  for (int i = 0; i < iters; ++i) {
    for (auto& x : sample) x = v[rnd() % v.size()];
    std::sort(sample.begin(), sample.end());
    meds.push_back(median_sorted(sample));
  }
  std::sort(meds.begin(), meds.end());
  const auto idx = [&](double q) {
    return std::min<std::size_t>(meds.size() - 1, static_cast<std::size_t>(q * static_cast<double>(meds.size())));
  };
  return {meds[idx(alpha / 2)], meds[idx(1 - alpha / 2)]};
}

// Coefficient of variation in percent (sample stddev / mean).
inline double cv_percent(const std::vector<double>& v) {
  if (v.size() < 2) return 0;
  double m = 0;
  for (double x : v) m += x;
  m /= static_cast<double>(v.size());
  double ss = 0;
  for (double x : v) ss += (x - m) * (x - m);
  return m == 0 ? 0 : 100.0 * std::sqrt(ss / static_cast<double>(v.size() - 1)) / m;
}

// Writes the latency distribution as an HdrHistogram-style percentile curve:
//   percentile,latency_ns      (0..90 by 10, then 1-2^-k so the tail is densely sampled)
// `sorted_ps` must be sorted ascending, in picoseconds; `ps_per_unit` converts to ns
// (1000 for one-way, 2000 for RTT/2). Plot with scripts/plot_latency.py.
inline bool write_percentile_csv(const std::string& path, const std::vector<std::uint64_t>& sorted_ps,
                                 double ps_per_unit) {
  if (sorted_ps.empty()) return false;
  std::ofstream f(path);
  if (!f) return false;
  f << "percentile,latency_ns\n" << std::fixed;
  const double n = static_cast<double>(sorted_ps.size());
  auto at = [&](double p) {
    std::size_t idx = static_cast<std::size_t>(std::ceil(p * n));
    idx = idx == 0 ? 0 : idx - 1;
    return static_cast<double>(sorted_ps[std::min(idx, sorted_ps.size() - 1)]) / ps_per_unit;
  };
  std::vector<double> ps;
  for (int i = 0; i < 10; ++i) ps.push_back(i / 10.0);
  for (int k = 4; k < 40; ++k) {
    const double p = 1.0 - std::ldexp(1.0, -k);
    if (1.0 - p < 1.0 / n) break;
    ps.push_back(p);
  }
  ps.push_back(1.0);
  for (double p : ps) {
    char line[96];
    std::snprintf(line, sizeof line, "%.6f,%.3f\n", p * 100.0, at(p));  // plain decimals, no sci-notation
    f << line;
  }
  return true;
}

// Cost of two back-to-back clock reads (ns): the floor under every latency number.
inline double timer_floor_ns() {
  std::vector<std::uint64_t> d(100000);
  for (auto& x : d) {
    auto a = Clock::ticks();
    auto b = Clock::ticks();
    x = b - a;
  }
  std::sort(d.begin(), d.end());
  return static_cast<double>(Clock::to_ps(d[d.size() / 2])) / 1000.0;
}

// Smallest non-zero step between consecutive reads (ns). Only equals the clock's resolution
// when that is coarser than one read (e.g. Apple's 24 MHz timer => ~41.7 ns); otherwise it
// just reflects the read cost.
inline double clock_granularity_ns() {
  std::uint64_t best = ~0ull;
  for (int i = 0; i < 200000; ++i) {
    auto a = Clock::ticks();
    auto b = Clock::ticks();
    while (b == a) b = Clock::ticks();
    best = std::min(best, b - a);
  }
  return static_cast<double>(Clock::to_ps(best)) / 1000.0;
}

// Log2-bucket ASCII histogram of sorted-or-unsorted samples (ns / scale).
inline void print_histogram(const std::vector<std::uint64_t>& v, double scale) {
  if (v.empty()) return;
  constexpr int kBuckets = 40;
  std::vector<std::size_t> h(kBuckets, 0);
  for (auto x : v) {
    double ns = static_cast<double>(x) / scale;
    int b = ns < 1 ? 0 : static_cast<int>(std::floor(std::log2(ns))) + 1;
    h[std::min(b, kBuckets - 1)]++;
  }
  std::size_t mx = *std::max_element(h.begin(), h.end());
  for (int b = 0; b < kBuckets; ++b) {
    if (!h[b]) continue;
    double lo = b == 0 ? 0 : std::ldexp(1.0, b - 1), hi = std::ldexp(1.0, b);
    int bar = std::max(1, static_cast<int>(40.0 * std::log10(1.0 + h[b]) / std::log10(1.0 + mx)));
    std::printf("      %7.0f-%-7.0f ns | %-40s %zu\n", lo, hi, std::string(bar, '#').c_str(), h[b]);
  }
}

}  // namespace harness
