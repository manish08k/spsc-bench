// bench.cpp — SPSC queue benchmark suite.
//
//   throughput     producer -> consumer as fast as possible, order verified
//   pingpong       RTT through two queues; reports RTT/2 (no cross-core clock needed)
//   oneway         producer stamps each message, consumer computes now - stamp;
//                  producer is paced so the queue stays ~empty => pure hand-off latency
//   falsesharing   same queue, three memory layouts => the "padding" speed-up
//
// Producer and consumer are pinned to two different *physical* cores.

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "harness.hpp"
#include "queues.hpp"
#include "spsc/spsc_queue.hpp"

using namespace harness;
using spsc::Layout;

namespace {

constexpr std::size_t kCap = 1 << 12;  // 4096 x 8 B = 32 KiB: fits L1d, same for every queue

struct Config {
  std::size_t items = 10'000'000;   // throughput items per run
  int reps = 7;                     // throughput repetitions (median reported)
  std::size_t pp_iters = 500'000;   // ping-pong round trips
  std::size_t ow_msgs = 500'000;    // one-way messages
  std::uint64_t gap_ns = 2000;      // producer pacing for one-way latency
  int cpu_a = -1, cpu_b = -1;
  std::string mode = "all";
  bool hist = false;
  bool force = false;
};

// --------------------------------------------------------------- throughput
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
        if (v != expect) {  // FIFO / no-loss / no-dup check
          good.store(false, std::memory_order_relaxed);
          break;
        }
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

struct TpResult {
  std::string name;
  double median, best, worst;
  bool ok;
};

template <class Q>
TpResult run_throughput(const std::string& name, const Config& c) {
  bool ok = true;
  throughput_once<Q>(c, ok);  // warm-up (page faults, frequency ramp)
  std::vector<double> r;
  for (int i = 0; i < c.reps; ++i) r.push_back(throughput_once<Q>(c, ok));
  std::sort(r.begin(), r.end());
  return {name, r[r.size() / 2], r.back(), r.front(), ok};
}

// ---------------------------------------------------------------- ping-pong
template <class Q>
std::vector<std::uint64_t> pingpong(const Config& c) {
  auto req = std::make_unique<Q>();
  auto rsp = std::make_unique<Q>();
  constexpr std::uint64_t kStop = ~0ull;
  const std::size_t warm = std::min<std::size_t>(20000, c.pp_iters / 5);
  std::vector<std::uint64_t> rtt;
  rtt.reserve(c.pp_iters);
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
      const std::uint64_t t0 = now_ns();
      while (!req->try_push(i)) cpu_relax();
      while (!rsp->try_pop(v)) cpu_relax();
      const std::uint64_t t1 = now_ns();
      if (i >= warm) rtt.push_back(t1 - t0);
    }
    while (!req->try_push(kStop)) cpu_relax();
  });

  gate.wait_all(2);
  gate.release();
  pinger.join();
  ponger.join();
  return rtt;
}

// ------------------------------------------------------------------ one-way
template <class Q>
std::vector<std::uint64_t> oneway(const Config& c) {
  auto q = std::make_unique<Q>();
  const std::size_t n = c.ow_msgs;
  std::vector<std::uint64_t> lat(n);
  StartGate gate;

  std::thread cons([&] {
    pin_this_thread(c.cpu_b);
    gate.arrive_and_wait();
    std::uint64_t ts;
    for (std::size_t i = 0; i < n; ++i) {
      while (!q->try_pop(ts)) cpu_relax();
      const std::uint64_t t = now_ns();
      lat[i] = t > ts ? t - ts : 0;
    }
  });
  std::thread prod([&] {
    pin_this_thread(c.cpu_a);
    gate.arrive_and_wait();
    std::uint64_t next = now_ns();
    for (std::size_t i = 0; i < n; ++i) {
      next += c.gap_ns;                        // absolute schedule => no drift
      while (now_ns() < next) cpu_relax();
      const std::uint64_t ts = now_ns();       // stamp as late as possible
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

// ----------------------------------------------------------------- printing
struct LatResult {
  std::string name;
  std::vector<std::uint64_t> raw;
};

void print_lat_table(const char* title, std::vector<LatResult>& rows, double scale, bool hist) {
  std::printf("\n%s\n", title);
  std::printf("  %-26s %9s %9s %9s %9s %9s %10s %9s\n", "queue (ns)", "p50", "p90", "p99", "p99.9",
              "p99.99", "max", "mean");
  for (auto& r : rows) {
    Summary s = summarize(r.raw);
    std::printf("  %-26s %9.1f %9.1f %9.1f %9.1f %9.1f %10.1f %9.1f\n", r.name.c_str(), s.p50 / scale,
                s.p90 / scale, s.p99 / scale, s.p999 / scale, s.p9999 / scale, s.max / scale,
                s.mean / scale);
  }
  if (hist)
    for (auto& r : rows) {
      std::printf("\n    histogram: %s\n", r.name.c_str());
      print_histogram(r.raw, scale);
    }
}

struct Results {
  std::vector<TpResult> tp;
  std::vector<LatResult> pp, ow;
};

template <class Q>
void run_queue(const std::string& name, const Config& c, Results& res) {
  const bool all = c.mode == "all";
  if (all || c.mode == "throughput") res.tp.push_back(run_throughput<Q>(name, c));
  if (all || c.mode == "latency") {
    std::fprintf(stderr, "  [%s] ping-pong...\n", name.c_str());
    res.pp.push_back({name, pingpong<Q>(c)});
    std::fprintf(stderr, "  [%s] one-way...\n", name.c_str());
    res.ow.push_back({name, oneway<Q>(c)});
  }
}

void print_tp_table(const char* title, const std::vector<TpResult>& rows, bool relative) {
  if (*title) std::printf("\n%s\n", title);
  std::printf("  %-26s %10s %10s %10s %10s %s\n", "queue", "median", "best", "worst",
              relative ? "vs first" : "", "");
  for (auto& r : rows) {
    std::printf("  %-26s %8.1f M %8.1f M %8.1f M", r.name.c_str(), r.median, r.best, r.worst);
    if (relative) std::printf(" %8.2fx", r.median / rows.front().median);
    std::printf("%s\n", r.ok ? "" : "   ** ORDER CHECK FAILED **");
  }
  std::printf("  (items/s, millions; %s)\n", "higher is better");
}

void usage() {
  std::puts(
      "usage: spsc_bench [--mode all|throughput|latency|falsesharing] [--items N] [--reps N]\n"
      "                  [--pp-iters N] [--ow-msgs N] [--gap-ns N] [--cpu-a N --cpu-b N]\n"
      "                  [--hist] [--force]");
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
    else if (is("--cpu-a")) c.cpu_a = std::atoi(next());
    else if (is("--cpu-b")) c.cpu_b = std::atoi(next());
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
  const bool pin_ok = pin_this_thread(c.cpu_a);  // sanity: affinity syscall works at all

  std::printf("SPSC benchmark   producer -> cpu%d, consumer -> cpu%d%s\n", c.cpu_a, c.cpu_b,
              cp.distinct_physical ? " (different physical cores)"
                                   : " (WARNING: SMT siblings / same CPU — numbers not comparable)");
  if (!pin_ok) std::printf("WARNING: pthread_setaffinity_np failed; threads are not pinned\n");
#ifdef NDEBUG
  std::printf("build: optimised   queue capacity: %zu x 8 B   timer floor (2x now): %llu ns\n", kCap,
              static_cast<unsigned long long>(timer_floor_ns()));
#else
  std::printf("WARNING: built without NDEBUG/-O2 — do not trust these numbers\n");
#endif

  using Ours = spsc::SpscQueue<std::uint64_t, kCap, Layout::PaddedCached>;
  using Mtx = MutexQueue<std::uint64_t, kCap>;
#if BENCH_HAVE_BOOST
  using Bst = BoostQueue<std::uint64_t, kCap>;
#endif

  if (c.mode == "all" || c.mode == "throughput" || c.mode == "latency") {
    Results res;
    run_queue<Ours>("spsc::SpscQueue (ours)", c, res);
    run_queue<Mtx>("std::mutex ring", c, res);
#if BENCH_HAVE_BOOST
    run_queue<Bst>("boost::lockfree::spsc", c, res);
#else
    std::printf("\n(boost/lockfree not found at compile time — Boost column skipped)\n");
#endif
    if (!res.tp.empty()) print_tp_table("THROUGHPUT", res.tp, true);
    if (!res.pp.empty()) {
      print_lat_table("PING-PONG one-way latency = RTT/2 (includes ~half a timer floor)", res.pp, 2.0,
                      c.hist);
      print_lat_table("ONE-WAY latency, producer stamps / consumer reads (paced; queue ~empty)",
                      res.ow, 1.0, c.hist);
    }
  }

  if (c.mode == "all" || c.mode == "falsesharing") {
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
    rows.push_back(run_throughput<P>(spsc::to_string(Layout::Packed), c));
    rows.push_back(run_throughput<Pd>(spsc::to_string(Layout::Padded), c));
    rows.push_back(run_throughput<Pc>(spsc::to_string(Layout::PaddedCached), c));
    print_tp_table("", rows, true);
  }
  return 0;
}
