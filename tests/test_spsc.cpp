// test_spsc.cpp — correctness tests. Build with -fsanitize=thread (see CMake option
// SPSC_TSAN) to have ThreadSanitizer *prove* the acquire/release pairs are sufficient:
// weaken any ordering in the queue and TSan reports a data race on the slot.
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <thread>

#include "spsc/spsc_queue.hpp"

#define CHECK(cond)                                                              \
  do {                                                                           \
    if (!(cond)) {                                                               \
      std::fprintf(stderr, "CHECK failed: %s  (%s:%d)\n", #cond, __FILE__, __LINE__); \
      std::abort();                                                              \
    }                                                                            \
  } while (0)

using spsc::Layout;

template <Layout L>
void test_basic_and_wraparound() {
  auto q = std::make_unique<spsc::SpscQueue<int, 8, L>>();
  int x = -1;
  CHECK(!q->try_pop(x));
  CHECK(q->empty_approx());
  for (int i = 0; i < 8; ++i) CHECK(q->try_push(i));
  CHECK(!q->try_push(99));  // full: all 8 slots usable
  CHECK(q->size_approx() == 8);
  for (int i = 0; i < 8; ++i) { CHECK(q->try_pop(x)); CHECK(x == i); }
  CHECK(!q->try_pop(x));
  // Wrap the free-running counters around the mask many times, with varying fill levels.
  int next_in = 0, next_out = 0;
  for (int round = 0; round < 5000; ++round) {
    int burst = 1 + round % 8;
    for (int k = 0; k < burst; ++k) CHECK(q->try_push(next_in++));
    for (int k = 0; k < burst; ++k) { CHECK(q->try_pop(x)); CHECK(x == next_out++); }
  }
}

struct Tracked {
  static inline std::atomic<int> live{0};
  int v;
  explicit Tracked(int x = 0) : v(x) { ++live; }
  Tracked(const Tracked& o) : v(o.v) { ++live; }
  Tracked(Tracked&& o) noexcept : v(o.v) { ++live; }
  Tracked& operator=(const Tracked&) = default;
  ~Tracked() { --live; }
};

template <Layout L>
void test_lifetime() {
  CHECK(Tracked::live == 0);
  {
    spsc::SpscQueue<Tracked, 16, L> q;
    Tracked out;
    for (int i = 0; i < 10; ++i) CHECK(q.try_emplace(i));
    for (int i = 0; i < 4; ++i) { CHECK(q.try_pop(out)); CHECK(out.v == i); }
    // 6 elements still queued; destructor must destroy exactly those.
  }
  CHECK(Tracked::live == 0);
}

template <Layout L>
void test_move_only_and_strings() {
  spsc::SpscQueue<std::unique_ptr<int>, 4, L> q;
  CHECK(q.try_emplace(new int(42)));
  CHECK(q.try_push(std::make_unique<int>(7)));
  std::unique_ptr<int> p;
  CHECK(q.try_pop(p) && *p == 42);
  CHECK(q.try_pop(p) && *p == 7);

  spsc::SpscQueue<std::string, 4, L> s;
  CHECK(s.try_push(std::string(100, 'x')));  // heap-allocated string
  std::string out;
  CHECK(s.try_pop(out) && out.size() == 100);
}

// 64-byte payload whose words are all derived from seq: any torn / stale read
// (missing release/acquire) makes the words disagree.
struct Payload {
  std::uint64_t w[8];
  static Payload make(std::uint64_t seq) {
    Payload p;
    for (int i = 0; i < 8; ++i) p.w[i] = seq * 0x9E3779B97F4A7C15ull + i;
    return p;
  }
  bool valid(std::uint64_t seq) const {
    for (int i = 0; i < 8; ++i)
      if (w[i] != seq * 0x9E3779B97F4A7C15ull + i) return false;
    return true;
  }
};

template <Layout L>
void test_two_thread_stress(std::uint64_t n) {
  auto q = std::make_unique<spsc::SpscQueue<Payload, 64, L>>();  // tiny ring => constant full/empty
  std::atomic<bool> ok{true};
  std::thread cons([&] {
    Payload p;
    for (std::uint64_t i = 0; i < n; ++i) {
      while (!q->try_pop(p)) std::this_thread::yield();
      if (!p.valid(i)) { ok = false; return; }
    }
  });
  std::thread prod([&] {
    for (std::uint64_t i = 0; i < n; ++i)
      while (!q->try_push(Payload::make(i))) {
        if (!ok.load(std::memory_order_relaxed)) return;
        std::this_thread::yield();
      }
  });
  prod.join();
  cons.join();
  CHECK(ok.load());
}

template <Layout L>
void run_all(std::uint64_t n) {
  std::printf("  layout: %s\n", spsc::to_string(L));
  test_basic_and_wraparound<L>();
  test_lifetime<L>();
  test_move_only_and_strings<L>();
  test_two_thread_stress<L>(n);
}

int main(int argc, char** argv) {
  const std::uint64_t n = argc > 1 ? std::strtoull(argv[1], nullptr, 10) : 2'000'000;
  std::printf("SPSC tests (stress items per layout: %llu)\n", static_cast<unsigned long long>(n));
  run_all<Layout::Packed>(n);
  run_all<Layout::Padded>(n);
  run_all<Layout::PaddedCached>(n);
  std::puts("ALL TESTS PASSED");
  return 0;
}
