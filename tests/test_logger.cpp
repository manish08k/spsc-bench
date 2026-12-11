// SPDX-License-Identifier: MIT
// test_logger.cpp — tests for examples/async_logger.hpp (per-thread ByteRings + one backend thread).
// Run under TSan and ASan+UBSan in CI: the logger is real multi-threaded code.
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <thread>
#include <vector>

#include "async_logger.hpp"

#define CHECK(cond)                                                                   \
  do {                                                                                \
    if (!(cond)) {                                                                    \
      std::fprintf(stderr, "CHECK failed: %s  (%s:%d)\n", #cond, __FILE__, __LINE__); \
      std::abort();                                                                   \
    }                                                                                 \
  } while (0)

using namespace spsc::example;

namespace {

struct Rec {
  std::uint64_t ts;
  Level level;
  std::uint32_t thread_idx;
  std::string msg;
};

// Collects records. The sink runs on the logger's single backend thread, so no locking is needed as long as
// the vector is only read after shutdown() (the join gives the happens-before).
struct Collector {
  std::vector<Rec> recs;
  AsyncLogger<>::Sink sink() {
    return [this](std::uint64_t ts, Level l, std::uint32_t t, std::string_view m) { recs.push_back({ts, l, t, std::string(m)}); };
  }
};

// Aborts the process instead of hanging CI if a blocking path deadlocks.
struct Watchdog {
  std::atomic<bool> done{false};
  std::thread t;
  Watchdog(int seconds, const char* what) {
    t = std::thread([this, seconds, what] {
      for (int i = 0; i < seconds * 20; ++i) {
        if (done.load()) return;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
      }
      std::fprintf(stderr, "WATCHDOG: %s did not finish\n", what);
      std::abort();
    });
  }
  ~Watchdog() { done = true; t.join(); }
};

bool is_drop_note(const std::string& m) { return m.rfind("dropped ", 0) == 0; }

// ---------------------------------------------------------------------------------------------
void test_single_thread_block() {
  Collector c;
  {
    AsyncLogger<> log(c.sink(), Overflow::Block);
    for (int i = 0; i < 10000; ++i) log.log(Level::Info, "m%d", i);
    log.shutdown();
    log.shutdown();  // idempotent
  }
  CHECK(c.recs.size() == 10000);
  std::uint64_t prev_ts = 0;
  for (int i = 0; i < 10000; ++i) {
    CHECK(c.recs[i].msg == "m" + std::to_string(i));
    CHECK(c.recs[i].level == Level::Info);
    CHECK(c.recs[i].thread_idx == c.recs[0].thread_idx);
    CHECK(c.recs[i].ts >= prev_ts);  // one thread: timestamps never go backwards
    prev_ts = c.recs[i].ts;
  }
}

void test_format_and_levels() {
  Collector c;
  {
    AsyncLogger<> log(c.sink(), Overflow::Block);
    log.log(Level::Debug, "%d %s %.2f %c", 42, "str", 3.14159, 'z');
    log.log(Level::Error, "plain");
    log.log(Level::Warn, "%s", "");
  }
  CHECK(c.recs.size() == 3);
  CHECK(c.recs[0].msg == "42 str 3.14 z" && c.recs[0].level == Level::Debug);
  CHECK(c.recs[1].msg == "plain" && c.recs[1].level == Level::Error);
  CHECK(c.recs[2].msg.empty() && c.recs[2].level == Level::Warn);  // zero-length payload is legal
  CHECK(std::string(to_string(Level::Info)) == "INFO");
}

void test_many_threads_block() {
  constexpr int kThreads = 4, kPer = 20000;
  Collector c;
  {
    AsyncLogger<> log(c.sink(), Overflow::Block);
    std::vector<std::thread> th;
    for (int t = 0; t < kThreads; ++t)
      th.emplace_back([&log, t] {
        for (int s = 0; s < kPer; ++s) log.log(Level::Info, "t%d s%d pad=%d", t, s, s * 7 + t);
      });
    for (auto& x : th) x.join();  // producers are finished before the destructor drains
  }
  CHECK(c.recs.size() == static_cast<std::size_t>(kThreads) * kPer);
  int next[kThreads] = {};
  std::uint32_t idx_of[kThreads];
  bool seen[kThreads] = {};
  for (const auto& r : c.recs) {
    int t = -1, s = -1, pad = -1;
    CHECK(std::sscanf(r.msg.c_str(), "t%d s%d pad=%d", &t, &s, &pad) == 3);
    CHECK(t >= 0 && t < kThreads);
    CHECK(s == next[t]++);               // per-thread order preserved, nothing lost or duplicated
    CHECK(pad == s * 7 + t);             // payload intact
    if (!seen[t]) { seen[t] = true; idx_of[t] = r.thread_idx; }
    CHECK(r.thread_idx == idx_of[t]);    // each OS thread keeps its own ring/index
  }
  for (int t = 0; t < kThreads; ++t) CHECK(next[t] == kPer);
  for (int a = 0; a < kThreads; ++a)
    for (int b = a + 1; b < kThreads; ++b) CHECK(idx_of[a] != idx_of[b]);
}

// Tiny ring + slow sink + Block: forces the producer into the "wait for the backend" path.
void test_block_backpressure() {
  Watchdog wd(120, "block back-pressure test");
  std::size_t got = 0;
  AsyncLogger<512>::Sink sink = [&got](std::uint64_t, Level, std::uint32_t, std::string_view) {
    ++got;
    if (got % 50 == 0) std::this_thread::sleep_for(std::chrono::microseconds(200));
  };
  {
    AsyncLogger<512> log(std::move(sink), Overflow::Block);
    for (int i = 0; i < 3000; ++i) log.log(Level::Info, "backpressure message number %d with some padding to fill the ring", i);
  }
  CHECK(got == 3000);
}

// Drop policy: every message is either delivered or counted, exactly once.
void test_drop_accounting() {
  constexpr int kTotal = 5000;
  std::size_t delivered = 0, notes = 0, noted = 0;
  AsyncLogger<1024>::Sink sink = [&](std::uint64_t, Level lv, std::uint32_t, std::string_view m) {
    std::this_thread::sleep_for(std::chrono::microseconds(20));  // slow sink => the ring fills
    const std::string s(m);
    if (lv == Level::Warn && is_drop_note(s)) {
      ++notes;
      noted += std::stoull(s.substr(8));  // "dropped N messages (ring full)"
    } else {
      ++delivered;
    }
  };
  std::uint64_t dropped = 0;
  {
    AsyncLogger<1024> log(std::move(sink), Overflow::Drop);
    for (int i = 0; i < kTotal; ++i) log.log(Level::Info, "drop-test message %d xxxxxxxxxxxxxxxxxxxxxxxx", i);
    log.shutdown();
    dropped = log.dropped();
  }
  CHECK(dropped > 0);                              // the scenario really overflowed
  CHECK(delivered + dropped == kTotal);            // nothing vanished, nothing counted twice
  CHECK(notes >= 1 && noted == dropped);           // the backend told the sink about every drop
}

void test_truncation() {
  using L = AsyncLogger<>;
  constexpr std::size_t kMax = L::max_message_bytes();
  CHECK(kMax == 1023);
  Collector c;
  {
    L log(c.sink(), Overflow::Block);
    log.log(Level::Info, "%s", std::string(kMax, 'a').c_str());        // exactly the limit: intact
    log.log(Level::Info, "%s", std::string(kMax + 1, 'b').c_str());    // one over: truncated
    log.log(Level::Info, "%s", std::string(5000, 'c').c_str());        // far over: truncated, no overflow
  }
  CHECK(c.recs.size() == 3);
  CHECK(c.recs[0].msg == std::string(kMax, 'a'));
  CHECK(c.recs[1].msg == std::string(kMax, 'b'));
  CHECK(c.recs[2].msg == std::string(kMax, 'c'));
  // a small ring has a smaller limit (the record must fit max_payload): still safe
  using S = AsyncLogger<1024>;
  CHECK(S::max_message_bytes() == 1024 / 2 - 8 - 12);
  std::string got;
  {
    S::Sink sink = [&got](std::uint64_t, Level, std::uint32_t, std::string_view m) { got = std::string(m); };
    S log(std::move(sink), Overflow::Block);
    log.log(Level::Info, "%s", std::string(4000, 'z').c_str());
  }
  CHECK(got == std::string(S::max_message_bytes(), 'z'));
}

// More distinct threads than slots: the extra threads' messages are counted, nothing crashes.
void test_out_of_slots() {
  constexpr int kThreads = 8, kPer = 10;
  std::size_t delivered = 0;
  AsyncLogger<4096, 4>::Sink sink = [&delivered](std::uint64_t, Level, std::uint32_t, std::string_view) { ++delivered; };
  std::uint64_t dropped = 0;
  {
    AsyncLogger<4096, 4> log(std::move(sink), Overflow::Block);
    for (int t = 0; t < kThreads; ++t) {  // sequential, so the first 4 threads get the 4 slots deterministically
      std::thread th([&log] { for (int i = 0; i < kPer; ++i) log.log(Level::Info, "x%d", i); });
      th.join();
    }
    log.shutdown();
    dropped = log.dropped();
  }
  CHECK(delivered == 4 * kPer);
  CHECK(dropped == static_cast<std::uint64_t>(4 * kPer));
}

// A logger created and destroyed repeatedly must not confuse the per-thread slot cache.
void test_logger_reuse_on_same_thread() {
  for (int round = 0; round < 20; ++round) {
    Collector c;
    {
      AsyncLogger<> log(c.sink(), Overflow::Block);
      for (int i = 0; i < 100; ++i) log.log(Level::Info, "r%d i%d", round, i);
    }
    CHECK(c.recs.size() == 100);
    CHECK(c.recs[99].msg == "r" + std::to_string(round) + " i99");
  }
}

}  // namespace

int main() {
  std::puts("async logger tests");
  test_single_thread_block();       std::puts("  single thread, Block: ok");
  test_format_and_levels();         std::puts("  printf formatting, levels, empty message: ok");
  test_many_threads_block();        std::puts("  4 threads x 20000, Block: per-thread order, no loss: ok");
  test_block_backpressure();        std::puts("  Block back-pressure (tiny ring, slow sink): ok");
  test_drop_accounting();           std::puts("  Drop: delivered + dropped == logged, drops reported: ok");
  test_truncation();                std::puts("  truncation at the limit, far beyond, small ring: ok");
  test_out_of_slots();              std::puts("  more threads than slots: counted, no crash: ok");
  test_logger_reuse_on_same_thread(); std::puts("  logger recreated on one thread: ok");
  std::puts("ALL LOGGER TESTS PASSED");
  return 0;
}
