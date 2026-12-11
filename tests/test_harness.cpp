// SPDX-License-Identifier: MIT
// test_harness.cpp — the benchmark's own statistics/parsing code is tested too: a benchmark
// that mis-computes percentiles or confidence intervals is worse than none.
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>

#include "harness.hpp"

#define CHECK(cond)                                                                   \
  do {                                                                                \
    if (!(cond)) {                                                                    \
      std::fprintf(stderr, "CHECK failed: %s  (%s:%d)\n", #cond, __FILE__, __LINE__); \
      std::abort();                                                                   \
    }                                                                                 \
  } while (0)

using namespace harness;

static bool near(double a, double b, double eps = 1e-9) { return std::fabs(a - b) <= eps; }

int main() {
  // --- sysfs cpulist parsing
  CHECK((parse_cpu_list("0,4") == std::vector<int>{0, 4}));
  CHECK((parse_cpu_list("0-3") == std::vector<int>{0, 1, 2, 3}));
  CHECK((parse_cpu_list("0-1,8-9") == std::vector<int>{0, 1, 8, 9}));
  CHECK((parse_cpu_list("5") == std::vector<int>{5}));

  // --- percentiles (nearest-rank) on 1..100
  {
    std::vector<std::uint64_t> v;
    for (int i = 1; i <= 100; ++i) v.push_back(i);
    std::vector<std::uint64_t> shuffled(v.rbegin(), v.rend());  // summarize must sort
    Summary s = summarize(shuffled);
    CHECK(s.n == 100 && s.min == 1 && s.max == 100);
    CHECK(s.p50 == 50 && s.p90 == 90 && s.p99 == 99 && s.p999 == 100 && s.p9999 == 100);
    CHECK(near(s.mean, 50.5));
    std::vector<std::uint64_t> one{42};
    Summary s1 = summarize(one);
    CHECK(s1.p50 == 42 && s1.p9999 == 42 && s1.max == 42);
    std::vector<std::uint64_t> none;
    CHECK(summarize(none).n == 0);
  }

  // --- median / CV / bootstrap CI
  CHECK(near(median_sorted({1, 2, 3}), 2));
  CHECK(near(median_sorted({1, 2, 3, 10}), 2.5));
  CHECK(near(cv_percent({10, 10, 10}), 0));
  CHECK(near(cv_percent({1, 3}), 100.0 * std::sqrt(2.0) / 2.0, 1e-9));
  {
    auto ci = bootstrap_median_ci({10, 10, 10, 10, 10});
    CHECK(near(ci.first, 10) && near(ci.second, 10));
    std::vector<double> d{9, 10, 11, 10, 10, 9, 11, 10, 12, 8};
    std::sort(d.begin(), d.end());
    auto c2 = bootstrap_median_ci(d);
    const double m = median_sorted(d);
    CHECK(c2.first <= m && m <= c2.second);
    CHECK(c2.second - c2.first < 3.0);  // data span is 8..12: interval must be much tighter
    auto c3 = bootstrap_median_ci(d);   // deterministic
    CHECK(c3 == c2);
    // a clearly separated pair of samples must give disjoint intervals
    std::vector<double> lo{1.0, 1.1, 0.9, 1.0, 1.05, 0.95, 1.0}, hi{5.0, 5.1, 4.9, 5.0, 5.05, 4.95, 5.0};
    std::sort(lo.begin(), lo.end()); std::sort(hi.begin(), hi.end());
    CHECK(bootstrap_median_ci(lo).second < bootstrap_median_ci(hi).first);
  }

  // --- clock conversions (steady mode, then a pretend 2 GHz TSC)
  CHECK(Clock::to_ps(5) == 5000 && Clock::ns_to_ticks(1000) == 1000);
  {
    const double saved = Clock::ps_per_tick;
    Clock::ps_per_tick = 500.0;  // 2 GHz => 0.5 ns per tick
    CHECK(Clock::to_ps(2) == 1000);
    CHECK(Clock::ns_to_ticks(1000) == 2000);
    Clock::ps_per_tick = saved;
  }
  CHECK(Clock::ticks() > 0);
  { auto a = Clock::ticks(), b = Clock::ticks(); CHECK(b >= a); }

  // --- percentile CSV: monotone, starts at 0 %, ends at 100 % == max
  {
    std::vector<std::uint64_t> v;
    for (int i = 1; i <= 100000; ++i) v.push_back(static_cast<std::uint64_t>(i) * 1000);  // 1..100000 ns in ps
    const std::string path = "/tmp/spsc_test_pct.csv";
    CHECK(write_percentile_csv(path, v, 1000.0));
    std::ifstream f(path);
    std::string line;
    std::getline(f, line);
    CHECK(line == "percentile,latency_ns");
    double prev_p = -1, prev_v = -1, last_p = 0, last_v = 0;
    int rows = 0;
    while (std::getline(f, line)) {
      double p, val;
      char comma;
      std::istringstream ss(line);
      ss >> p >> comma >> val;
      CHECK(p > prev_p && val >= prev_v);
      prev_p = last_p = p; prev_v = last_v = val;
      ++rows;
    }
    CHECK(rows > 10 && near(last_p, 100.0) && near(last_v, 100000.0));
    CHECK(!write_percentile_csv("/nonexistent-dir/x.csv", v, 1000.0));
    std::remove(path.c_str());
  }

  std::puts("HARNESS TESTS PASSED");
  return 0;
}
