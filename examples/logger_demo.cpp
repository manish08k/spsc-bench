// SPDX-License-Identifier: MIT
// logger_demo.cpp — what does a log() call cost the APPLICATION thread?
//
//   async : AsyncLogger (per-thread ByteRing, formatting + file I/O on a backend thread)
//   sync  : the conventional logger — one mutex, vsnprintf + fwrite to the same file in the caller
//
// Each thread logs --msgs messages and times every call. The async logger's call latency is what the
// application sees; the file writing happens elsewhere. Output verifies delivered + dropped == logged.
//
//   ./logger_demo [--threads 4] [--msgs 100000] [--out /tmp/spsc_logger_demo.log] [--drop|--block]
//
// NOTE: numbers are only meaningful with at least threads+1 free cores (the backend needs one), and the
// sandbox this was written in had one CPU, so a warning is printed in that case. Run it on your machine.
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "async_logger.hpp"

using namespace spsc::example;
using Clock = std::chrono::steady_clock;

namespace {

struct Stats {
  double p50, p99, p999, max, mean;
};
Stats summarize(std::vector<std::uint32_t>& v) {
  std::sort(v.begin(), v.end());
  auto at = [&](double q) { return static_cast<double>(v[std::min(v.size() - 1, static_cast<std::size_t>(q * v.size()))]); };
  double sum = 0;
  for (auto x : v) sum += x;
  return {at(0.50), at(0.99), at(0.999), static_cast<double>(v.back()), sum / static_cast<double>(v.size())};
}

// Run `body(thread_index, samples)` on `threads` threads; returns merged per-call latencies in ns and wall time.
template <typename Body>
std::pair<std::vector<std::uint32_t>, double> run_threads(int threads, int msgs, Body&& body) {
  std::vector<std::vector<std::uint32_t>> per(threads);
  for (auto& p : per) p.reserve(static_cast<std::size_t>(msgs));
  std::atomic<int> ready{0};
  std::atomic<bool> go{false};
  std::vector<std::thread> th;
  for (int t = 0; t < threads; ++t)
    th.emplace_back([&, t] {
      ready.fetch_add(1);
      while (!go.load(std::memory_order_acquire)) std::this_thread::yield();
      body(t, per[t]);
    });
  while (ready.load() < threads) std::this_thread::yield();
  const auto t0 = Clock::now();
  go.store(true, std::memory_order_release);
  for (auto& x : th) x.join();
  const double wall_ms = std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
  std::vector<std::uint32_t> all;
  for (auto& p : per) all.insert(all.end(), p.begin(), p.end());
  return {std::move(all), wall_ms};
}

void print_row(const char* name, Stats s, double wall_ms) {
  std::printf("  %-34s %8.0f %8.0f %9.0f %10.0f %8.0f %10.1f\n", name, s.p50, s.p99, s.p999, s.max, s.mean, wall_ms);
}

}  // namespace

int main(int argc, char** argv) {
  int threads = 4, msgs = 100000;
  std::string out = "/tmp/spsc_logger_demo.log";
  Overflow policy = Overflow::Drop;
  for (int i = 1; i < argc; ++i) {
    if (!std::strcmp(argv[i], "--threads") && i + 1 < argc) threads = std::atoi(argv[++i]);
    else if (!std::strcmp(argv[i], "--msgs") && i + 1 < argc) msgs = std::atoi(argv[++i]);
    else if (!std::strcmp(argv[i], "--out") && i + 1 < argc) out = argv[++i];
    else if (!std::strcmp(argv[i], "--block")) policy = Overflow::Block;
    else if (!std::strcmp(argv[i], "--drop")) policy = Overflow::Drop;
    else { std::puts("usage: logger_demo [--threads N] [--msgs N] [--out FILE] [--drop|--block]"); return 2; }
  }
  if (threads < 1 || msgs < 1) return 2;
  const unsigned hw = std::thread::hardware_concurrency();
  std::printf("logger demo: %d threads x %d messages, file %s, async overflow policy: %s\n", threads, msgs,
              out.c_str(), policy == Overflow::Block ? "Block" : "Drop");
  if (hw < static_cast<unsigned>(threads) + 1)
    std::printf("WARNING: %u hardware thread(s) for %d producers + 1 backend: latencies below are dominated by "
                "scheduling, not the logger. Run with more cores.\n", hw, threads);
  const std::uint64_t total = static_cast<std::uint64_t>(threads) * static_cast<std::uint64_t>(msgs);

  std::printf("\n  %-34s %8s %8s %9s %10s %8s %10s\n", "producer-side cost per log() call (ns)", "p50", "p99", "p99.9",
              "max", "mean", "wall ms");

  // ------------------------------------------------------------------ async
  std::uint64_t delivered = 0, notes = 0;
  std::uint64_t dropped = 0;
  {
    std::FILE* f = std::fopen(out.c_str(), "w");
    if (!f) { std::perror("fopen"); return 1; }
    auto sink = [&](std::uint64_t ts, Level lv, std::uint32_t tid, std::string_view m) {
      std::fprintf(f, "%llu %s t%u %.*s\n", static_cast<unsigned long long>(ts), to_string(lv), tid,
                   static_cast<int>(m.size()), m.data());
      if (lv == Level::Warn && m.rfind("dropped ", 0) == 0) ++notes; else ++delivered;
    };
    AsyncLogger<> logger(sink, policy);
    auto [lat, wall] = run_threads(threads, msgs, [&](int t, std::vector<std::uint32_t>& samples) {
      for (int i = 0; i < msgs; ++i) {
        const auto a = Clock::now();
        logger.log(Level::Info, "thread %d message %d value=%d status=ok", t, i, i * 3 + t);
        const auto b = Clock::now();
        samples.push_back(static_cast<std::uint32_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(b - a).count()));
      }
    });
    const auto w0 = Clock::now();
    logger.shutdown();  // drains the backlog
    const double drain_ms = std::chrono::duration<double, std::milli>(Clock::now() - w0).count();
    dropped = logger.dropped();
    std::fclose(f);
    print_row("async (AsyncLogger)", summarize(lat), wall);
    std::printf("      backend drained its backlog in a further %.1f ms\n", drain_ms);
  }

  // ------------------------------------------------------------------ sync baseline
  {
    std::FILE* f = std::fopen((out + ".sync").c_str(), "w");
    if (!f) { std::perror("fopen"); return 1; }
    std::mutex m;
    auto [lat, wall] = run_threads(threads, msgs, [&](int t, std::vector<std::uint32_t>& samples) {
      for (int i = 0; i < msgs; ++i) {
        const auto a = Clock::now();
        char buf[256];
        const int n = std::snprintf(buf, sizeof buf, "thread %d message %d value=%d status=ok", t, i, i * 3 + t);
        {
          std::lock_guard<std::mutex> g(m);
          std::fprintf(f, "%llu INFO t%d %.*s\n", static_cast<unsigned long long>(a.time_since_epoch().count()), t, n, buf);
        }
        const auto b = Clock::now();
        samples.push_back(static_cast<std::uint32_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(b - a).count()));
      }
    });
    std::fclose(f);
    print_row("sync (mutex + fprintf)", summarize(lat), wall);
  }

  std::printf("\nasync accounting: logged %llu = delivered %llu + dropped %llu  [%s]; drop notices to sink: %llu\n",
              static_cast<unsigned long long>(total), static_cast<unsigned long long>(delivered),
              static_cast<unsigned long long>(dropped), delivered + dropped == total ? "ok" : "MISMATCH",
              static_cast<unsigned long long>(notes));
  return delivered + dropped == total ? 0 : 1;
}
