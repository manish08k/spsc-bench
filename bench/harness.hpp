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
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#if defined(__x86_64__) || defined(__i386__)
#include <immintrin.h>
#endif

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

// ------------------------------------------------------------------ affinity
inline bool pin_this_thread(int cpu) {
#ifdef __linux__
  if (cpu < 0) return false;
  cpu_set_t set;
  CPU_ZERO(&set);
  CPU_SET(cpu, &set);
  return pthread_setaffinity_np(pthread_self(), sizeof(set), &set) == 0;
#else
  (void)cpu;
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

// Cost of two back-to-back now_ns() calls: the floor under every latency number.
inline std::uint64_t timer_floor_ns() {
  std::vector<std::uint64_t> d(100000);
  for (auto& x : d) {
    auto a = now_ns();
    auto b = now_ns();
    x = b - a;
  }
  std::sort(d.begin(), d.end());
  return d[d.size() / 2];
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
