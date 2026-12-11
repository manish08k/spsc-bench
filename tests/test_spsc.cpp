// SPDX-License-Identifier: MIT
// test_spsc.cpp — correctness tests. Build with -fsanitize=thread (see CMake option
// SPSC_TSAN) to have ThreadSanitizer *prove* the acquire/release pairs are sufficient:
// weaken any ordering in the queue and TSan reports a data race on the slot.
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <thread>

#include <unistd.h>

#include <cstring>
#include <vector>

#include <chrono>
#include <future>

#include "spsc/blocking_spsc.hpp"
#include "spsc/byte_ring.hpp"
#include "spsc/mpmc_queue.hpp"
#include "spsc/mpsc_fanin.hpp"
#include "spsc/shm.hpp"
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

// ------------------------------------------------- bulk + zero-copy API
template <Layout L>
void test_bulk_and_zero_copy() {
  auto q = std::make_unique<spsc::SpscQueue<int, 16, L>>();
  int buf[40], out[40];
  for (int i = 0; i < 40; ++i) buf[i] = i;
  CHECK(q->try_push_n(buf, 10) == 10);
  CHECK(q->try_push_n(buf + 10, 20) == 6);  // only 6 slots left: partial push
  CHECK(q->try_push_n(buf, 1) == 0);        // full
  CHECK(q->try_pop_n(out, 4) == 4);
  for (int i = 0; i < 4; ++i) CHECK(out[i] == i);
  CHECK(q->try_pop_n(out, 100) == 12);       // asks for more than available
  for (int i = 0; i < 12; ++i) CHECK(out[i] == 4 + i);
  CHECK(q->try_pop_n(out, 1) == 0);
  // batches that straddle the wrap point many times
  int in = 0, nxt = 0;
  for (int r = 0; r < 4000; ++r) {
    int k = 1 + r % 13;
    int src[16];
    for (int i = 0; i < k; ++i) src[i] = in + i;
    int pushed = static_cast<int>(q->try_push_n(src, k));
    CHECK(pushed == k);
    in += pushed;
    int dst[16];
    int got = static_cast<int>(q->try_pop_n(dst, 16));
    CHECK(got == k);
    for (int i = 0; i < got; ++i) CHECK(dst[i] == nxt++);
  }
  // zero-copy produce: construct in place
  struct Msg { int a, b; Msg(int x, int y) : a(x), b(y) {} };
  spsc::SpscQueue<Msg, 4, L> mq;
  for (int i = 0; i < 4; ++i) {
    void* p = mq.try_reserve();
    CHECK(p != nullptr);
    ::new (p) Msg(i, i * 10);
    mq.commit();
  }
  CHECK(mq.try_reserve() == nullptr);  // full
  // zero-copy consume: peek, then pop_front
  for (int i = 0; i < 2; ++i) {
    Msg* m = mq.front();
    CHECK(m && m->a == i && m->b == i * 10);
    mq.pop_front();
  }
  // consume_n visits the remaining two in place
  int sum = 0;
  CHECK(mq.consume_n([&](Msg& m) { sum += m.a; }, 10) == 2);
  CHECK(sum == 2 + 3);
  CHECK(mq.front() == nullptr);
  // lifetime: bulk paths must destroy exactly what they construct
  {
    spsc::SpscQueue<Tracked, 16, L> tq;
    Tracked src[10], dst[10];
    CHECK(tq.try_push_n(src, 10) == 10);
    CHECK(tq.try_pop_n(dst, 3) == 3);
  }
  CHECK(Tracked::live == 0);
}

template <Layout L>
void test_bulk_stress(std::uint64_t n) {
  auto q = std::make_unique<spsc::SpscQueue<std::uint64_t, 256, L>>();
  std::atomic<bool> ok{true};
  std::thread cons([&] {
    std::uint64_t expect = 0, buf[37];
    while (expect < n) {
      std::size_t k = q->try_pop_n(buf, 37);
      if (!k) { std::this_thread::yield(); continue; }
      for (std::size_t i = 0; i < k; ++i)
        if (buf[i] != expect++) { ok = false; return; }
    }
  });
  std::thread prod([&] {
    std::uint64_t next = 0, buf[29];
    while (next < n) {
      std::size_t want = std::min<std::uint64_t>(29, n - next);
      for (std::size_t i = 0; i < want; ++i) buf[i] = next + i;
      std::size_t k = q->try_push_n(buf, want);
      if (!k) { if (!ok.load()) return; std::this_thread::yield(); }
      next += k;
    }
  });
  prod.join();
  cons.join();
  CHECK(ok.load());
}

// ------------------------------------------------------- payload sizes
// Odd, non-power-of-two and large sizes: slot stride and alignment must stay correct.
template <std::size_t N>
struct Blob {
  unsigned char b[N];
  static Blob make(std::uint64_t s) {
    Blob x;
    for (std::size_t i = 0; i < N; ++i) x.b[i] = static_cast<unsigned char>((s * 131 + i * 7) & 0xFF);
    return x;
  }
  bool valid(std::uint64_t s) const {
    for (std::size_t i = 0; i < N; ++i)
      if (b[i] != static_cast<unsigned char>((s * 131 + i * 7) & 0xFF)) return false;
    return true;
  }
};

template <std::size_t N, Layout L>
void test_payload_size(std::uint64_t n) {
  auto q = std::make_unique<spsc::SpscQueue<Blob<N>, 32, L>>();
  std::atomic<bool> ok{true};
  std::thread cons([&] {
    Blob<N> p;
    for (std::uint64_t i = 0; i < n; ++i) {
      while (!q->try_pop(p)) std::this_thread::yield();
      if (!p.valid(i)) { ok = false; return; }
    }
  });
  std::thread prod([&] {
    for (std::uint64_t i = 0; i < n; ++i)
      while (!q->try_push(Blob<N>::make(i))) {
        if (!ok.load(std::memory_order_relaxed)) return;
        std::this_thread::yield();
      }
  });
  prod.join();
  cons.join();
  CHECK(ok.load());
  auto m = std::make_unique<spsc::MpmcQueue<Blob<N>, 32>>();  // same sizes through MPMC (1x1)
  Blob<N> o;
  for (std::uint64_t i = 0; i < 100; ++i) { CHECK(m->try_push(Blob<N>::make(i))); CHECK(m->try_pop(o)); CHECK(o.valid(i)); }
}

template <Layout L>
void test_payload_sizes(std::uint64_t n) {
  test_payload_size<1, L>(n);
  test_payload_size<3, L>(n);
  test_payload_size<12, L>(n);
  test_payload_size<64, L>(n);
  test_payload_size<100, L>(n);
  test_payload_size<1000, L>(n / 4 + 1);
}

// ----------------------------------------------------------- blocking
// Fails the whole test run (instead of hanging CI) if a lost wakeup deadlocks us.
struct Watchdog {
  std::atomic<bool> done{false};
  std::thread t;
  explicit Watchdog(int seconds, const char* what) {
    t = std::thread([this, seconds, what] {
      for (int i = 0; i < seconds * 20; ++i) {
        if (done.load()) return;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
      }
      std::fprintf(stderr, "WATCHDOG: %s did not finish (lost wakeup / deadlock)\n", what);
      std::abort();
    });
  }
  ~Watchdog() { done = true; t.join(); }
};

void test_blocking() {
  using BQ = spsc::BlockingSpsc<spsc::SpscQueue<int, 64>>;
  Watchdog wd(120, "blocking tests");
  {  // consumer really sleeps, then is woken by a push
    auto q = std::make_unique<BQ>(10, 2);
    std::atomic<int> got{-1};
    std::thread c([&] { int v; if (q->pop(v)) got = v; });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    CHECK(q->sleep_count() >= 1);
    q->try_push(42);
    c.join();
    CHECK(got == 42);
  }
  {  // close() wakes a sleeping consumer; remaining items are drained first
    auto q = std::make_unique<BQ>(10, 2);
    q->try_push(1);
    q->try_push(2);
    q->close();
    int v;
    CHECK(q->pop(v) && v == 1);
    CHECK(q->pop(v) && v == 2);
    CHECK(!q->pop(v));
    std::atomic<bool> returned{false};
    auto q2 = std::make_unique<BQ>(10, 2);
    std::thread c([&] { int x; returned = !q2->pop(x); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    q2->close();
    c.join();
    CHECK(returned.load());
  }
  {  // stress with bursty producer so the sleep/wake path is hit thousands of times
    auto q = std::make_unique<BQ>(20, 2);
    const int n = 200000;
    std::atomic<bool> ok{true};
    std::thread c([&] {
      int v;
      for (int i = 0; i < n; ++i) {
        if (!q->pop(v) || v != i) { ok = false; return; }
      }
    });
    for (int i = 0; i < n; ++i) {
      q->push(i);
      if (i % 2000 == 1999) std::this_thread::sleep_for(std::chrono::microseconds(300));
    }
    c.join();
    CHECK(ok.load());
    CHECK(q->sleep_count() > 0);
    std::printf("    (consumer slept %llu times)\n", static_cast<unsigned long long>(q->sleep_count()));
  }
}

// ------------------------------------------------------------ ByteRing
struct Rng {  // xorshift64*: deterministic, no <random> overhead
  std::uint64_t s;
  explicit Rng(std::uint64_t seed) : s(seed ? seed : 88172645463325252ull) {}
  std::uint64_t next() { s ^= s >> 12; s ^= s << 25; s ^= s >> 27; return s * 2685821657736338717ull; }
  std::size_t upto(std::size_t n) { return static_cast<std::size_t>(next() % n); }  // [0, n)
};

// message = 8-byte seq followed by pattern bytes derived from (seq, index)
inline void fill_msg(unsigned char* p, std::size_t len, std::uint64_t seq) {
  std::memcpy(p, &seq, 8);
  for (std::size_t i = 8; i < len; ++i) p[i] = static_cast<unsigned char>(seq * 31 + i * 17);
}
inline bool check_msg(const unsigned char* p, std::size_t len, std::uint64_t seq) {
  std::uint64_t got;
  if (len < 8) return false;
  std::memcpy(&got, p, 8);
  if (got != seq) return false;
  for (std::size_t i = 8; i < len; ++i)
    if (p[i] != static_cast<unsigned char>(seq * 31 + i * 17)) return false;
  return true;
}

void test_byte_ring_single_thread() {
  using R = spsc::ByteRing<256>;  // tiny: every wrap case (incl. 8-byte tail fragment) is hit
  auto r = std::make_unique<R>();
  CHECK(R::max_payload() == 120);
  CHECK(r->poll([](int, const void*, std::size_t) { CHECK(false); }) == 0);

  // max-size message fits in an empty ring, repeatedly (worst-case wrap bound)
  unsigned char big[R::max_payload()];
  for (int i = 0; i < 100; ++i) {
    fill_msg(big, sizeof big, i);
    CHECK(r->try_write(big, sizeof big, 7));
    int seen = 0;
    CHECK(r->poll([&](int type, const void* d, std::size_t n) {
            CHECK(type == 7 && n == sizeof big);
            CHECK(check_msg(static_cast<const unsigned char*>(d), n, i));
            ++seen;
          }) == 1);
    CHECK(seen == 1);
  }

  // fill until full with random sizes, drain, verify order/content; repeat (many wraps)
  Rng rng(12345);
  std::uint64_t seq_in = 0, seq_out = 0;
  std::vector<std::size_t> lens;  // lengths of messages currently in the ring (FIFO)
  for (int round = 0; round < 3000; ++round) {
    for (;;) {  // produce until the ring says full
      const std::size_t len = 8 + rng.upto(R::max_payload() - 8 + 1);
      void* p = r->try_claim(len, 1 + static_cast<int>(seq_in % 9));
      if (!p) break;
      fill_msg(static_cast<unsigned char*>(p), len, seq_in++);
      r->commit();
      lens.push_back(len);
    }
    CHECK(!lens.empty());
    // consume a random-sized batch (sometimes everything)
    const std::size_t take = rng.upto(3) == 0 ? lens.size() : 1 + rng.upto(lens.size());
    // poll() delivers what it saw at the start (cached tail), so loop like a real caller would.
    std::size_t got = 0;
    while (got < take) {
      const std::size_t k = r->poll(
          [&](int type, const void* d, std::size_t n) {
            CHECK(n == lens[seq_out - (seq_in - lens.size())]);
            CHECK(type == 1 + static_cast<int>(seq_out % 9));
            CHECK(check_msg(static_cast<const unsigned char*>(d), n, seq_out));
            ++seq_out;
          },
          take - got);
      CHECK(k > 0 && k <= take - got);  // messages exist, so a poll must make progress
      got += k;
    }
    lens.erase(lens.begin(), lens.begin() + static_cast<std::ptrdiff_t>(got));
  }
  // drain the rest
  while (r->poll([&](int, const void* d, std::size_t n) { CHECK(check_msg(static_cast<const unsigned char*>(d), n, seq_out++)); }) != 0) {}
  CHECK(seq_out == seq_in);
  CHECK(r->used_bytes_approx() == 0);

  // zero-length messages are legal
  CHECK(r->try_write(nullptr, 0, 3));
  CHECK(r->poll([](int type, const void*, std::size_t n) { CHECK(type == 3 && n == 0); }) == 1);
}

void test_byte_ring_stress(std::uint64_t n) {
  using R = spsc::ByteRing<1024>;
  auto r = std::make_unique<R>();
  std::atomic<bool> ok{true};
  std::thread cons([&] {
    std::uint64_t expect = 0;
    while (expect < n && ok.load(std::memory_order_relaxed)) {
      std::size_t got = r->poll([&](int type, const void* d, std::size_t len) {
        if (type != 1 + static_cast<int>(expect % 5) ||
            !check_msg(static_cast<const unsigned char*>(d), len, expect))
          ok.store(false, std::memory_order_relaxed);
        ++expect;
      });
      if (!got) std::this_thread::yield();
    }
  });
  std::thread prod([&] {
    Rng rng(777);
    for (std::uint64_t i = 0; i < n; ++i) {
      const std::size_t len = 8 + rng.upto(R::max_payload() - 8 + 1);
      void* p;
      while (!(p = r->try_claim(len, 1 + static_cast<int>(i % 5)))) {
        if (!ok.load(std::memory_order_relaxed)) return;
        std::this_thread::yield();
      }
      fill_msg(static_cast<unsigned char*>(p), len, i);
      r->commit();
    }
  });
  prod.join();
  cons.join();
  CHECK(ok.load());
}

// ------------------------------------------- shm-backed queues, two THREADS
// ThreadSanitizer cannot see synchronisation between processes, so the cross-process tests in
// test_shm.cpp prove integrity but not ordering. The ordering proof comes from running the very
// same code on shared-memory-backed storage with two threads in ONE process, where TSan does
// track every access. (The mapping type does not change the algorithm; this closes the gap.)
void test_shm_backed_two_threads(std::uint64_t n) {
  const std::string base = "/spsc_ip_" + std::to_string(::getpid() % 100000);
  {
    using Q = spsc::SpscQueue<Payload, 64>;
    auto region = spsc::ShmRegion::create(base + "q", sizeof(Q));
    Q* q = spsc::construct_in_shm<Q>(region);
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
  {
    using R = spsc::ByteRing<2048>;
    auto region = spsc::ShmRegion::create(base + "r", sizeof(R));
    R* r = spsc::construct_in_shm<R>(region);
    std::atomic<bool> ok{true};
    std::thread cons([&] {
      std::uint64_t expect = 0;
      while (expect < n && ok.load(std::memory_order_relaxed)) {
        std::size_t got = r->poll([&](int type, const void* d, std::size_t len) {
          if (type != 1 + static_cast<int>(expect % 5) || !check_msg(static_cast<const unsigned char*>(d), len, expect))
            ok.store(false, std::memory_order_relaxed);
          ++expect;
        });
        if (!got) std::this_thread::yield();
      }
    });
    std::thread prod([&] {
      Rng rng(4242);
      for (std::uint64_t i = 0; i < n; ++i) {
        const std::size_t len = 8 + rng.upto(R::max_payload() - 8 + 1);
        void* p;
        while (!(p = r->try_claim(len, 1 + static_cast<int>(i % 5)))) {
          if (!ok.load(std::memory_order_relaxed)) return;
          std::this_thread::yield();
        }
        fill_msg(static_cast<unsigned char*>(p), len, i);
        r->commit();
      }
    });
    prod.join();
    cons.join();
    CHECK(ok.load());
  }
}

// ------------------------------------------------------------ FanInMpsc
void test_fanin_basic() {
  using Q = spsc::FanInMpsc<std::uint64_t, 4, 8>;
  auto q = std::make_unique<Q>();
  std::uint64_t v;
  CHECK(!q->try_pop(v));  // nothing registered yet
  auto p0 = q->register_producer(), p1 = q->register_producer(), p2 = q->register_producer();
  CHECK(p0 && p1 && p2 && q->producers() == 3);
  CHECK(!q->try_pop(v));
  // each ring is bounded independently (capacity 8 per producer)
  for (std::uint64_t i = 0; i < 8; ++i) CHECK(p0.try_push(100 + i));
  CHECK(!p0.try_push(999));              // ring 0 full ...
  CHECK(p1.try_push(200));               // ... but ring 1 is unaffected
  CHECK(p2.try_push(300));
  // everything arrives exactly once, per-producer order preserved
  std::uint64_t next0 = 100, got1 = 0, got2 = 0, total = 0;
  while (q->try_pop(v)) {
    ++total;
    if (v >= 100 && v < 200) CHECK(v == next0++);
    else if (v == 200) ++got1;
    else if (v == 300) ++got2;
    else CHECK(false);
  }
  CHECK(total == 10 && next0 == 108 && got1 == 1 && got2 == 1);
  // registration limit
  auto p3 = q->register_producer();
  CHECK(p3);
  auto p4 = q->register_producer();
  CHECK(!p4);  // MaxProducers == 4: handle is empty
  // fairness: a producer with a long backlog must not starve a late, single message
  auto q2 = std::make_unique<spsc::FanInMpsc<std::uint64_t, 2, 1024>>();
  auto a = q2->register_producer(), b = q2->register_producer();
  for (std::uint64_t i = 0; i < 1000; ++i) CHECK(a.try_push(i));
  CHECK(b.try_push(1'000'000));
  bool seen_b = false;
  for (int i = 0; i < 200 && !seen_b; ++i) { CHECK(q2->try_pop(v)); seen_b = (v == 1'000'000); }
  CHECK(seen_b);  // delivered within one quota round, not after the whole 1000-message backlog
  // consume() helper
  std::uint64_t cnt = 0;
  CHECK(q2->consume([&](std::uint64_t&&) { ++cnt; }, 50) == 50 && cnt == 50);
  // lifetime / non-trivial type
  {
    spsc::FanInMpsc<Tracked, 2, 8> tq;
    auto tp = tq.register_producer();
    for (int i = 0; i < 5; ++i) CHECK(tp.try_emplace(i));
    Tracked out;
    CHECK(tq.try_pop(out));
  }
  CHECK(Tracked::live == 0);
}

void test_fanin_stress(int P, std::uint64_t per_producer) {
  using Q = spsc::FanInMpsc<std::uint64_t, 8, 64>;  // tiny rings: constant full/empty churn
  auto q = std::make_unique<Q>();
  const std::uint64_t total = per_producer * static_cast<std::uint64_t>(P);
  std::atomic<bool> ok{true};
  std::vector<std::uint64_t> next_seq(P, 0);  // consumer-private: last seq seen per producer
  std::uint64_t received = 0;

  std::thread cons([&] {
    std::uint64_t v;
    while (received < total && ok.load(std::memory_order_relaxed)) {
      if (!q->try_pop(v)) { std::this_thread::yield(); continue; }
      const std::uint64_t pid = v >> 40, seq = v & ((1ull << 40) - 1);
      if (pid >= static_cast<std::uint64_t>(P) || seq != next_seq[pid]) { ok = false; break; }  // per-producer FIFO, no loss/dup
      ++next_seq[pid];
      ++received;
    }
  });
  std::vector<std::thread> prod;
  for (int p = 0; p < P; ++p)
    prod.emplace_back([&, p] {
      auto h = q->register_producer();
      if (!h) { ok = false; return; }
      // The producer id is encoded in the message, so it does not depend on registration order.
      for (std::uint64_t s = 0; s < per_producer; ++s)
        while (!h.try_push((static_cast<std::uint64_t>(p) << 40) | s)) {
          if (!ok.load(std::memory_order_relaxed)) return;
          std::this_thread::yield();
        }
    });
  for (auto& t : prod) t.join();
  cons.join();
  CHECK(ok.load());
  CHECK(received == total);
  for (int p = 0; p < P; ++p) CHECK(next_seq[p] == per_producer);
}

// ---------------------------------------------------------------- MPMC
void test_mpmc_basic() {
  auto q = std::make_unique<spsc::MpmcQueue<int, 8>>();
  int x;
  CHECK(!q->try_pop(x));
  for (int i = 0; i < 8; ++i) CHECK(q->try_push(i));
  CHECK(!q->try_push(99));
  for (int i = 0; i < 8; ++i) { CHECK(q->try_pop(x)); CHECK(x == i); }
  CHECK(!q->try_pop(x));
  int in = 0, out = 0;
  for (int round = 0; round < 5000; ++round) {
    int burst = 1 + round % 8;
    for (int k = 0; k < burst; ++k) CHECK(q->try_push(in++));
    for (int k = 0; k < burst; ++k) { CHECK(q->try_pop(x)); CHECK(x == out++); }
  }
  // lifetime + move-only
  {
    spsc::MpmcQueue<Tracked, 16> tq;
    Tracked o;
    for (int i = 0; i < 10; ++i) CHECK(tq.try_emplace(i));
    for (int i = 0; i < 4; ++i) CHECK(tq.try_pop(o));
  }
  CHECK(Tracked::live == 0);
  spsc::MpmcQueue<std::unique_ptr<int>, 4> mq;
  CHECK(mq.try_emplace(new int(5)));
  std::unique_ptr<int> p;
  CHECK(mq.try_pop(p) && *p == 5);
}

// P producers x C consumers. Checks: every item delivered exactly once (no loss, no
// duplicate), payload never torn, and each consumer sees each producer's items in order.
void test_mpmc_stress(int P, int C, std::uint64_t per_producer) {
  auto q = std::make_unique<spsc::MpmcQueue<Payload, 64>>();
  const std::uint64_t total = per_producer * P;
  constexpr std::uint64_t kStop = ~0ull;
  std::vector<std::atomic<std::uint8_t>> seen(total);
  for (auto& s : seen) s.store(0, std::memory_order_relaxed);
  std::atomic<bool> ok{true};
  std::atomic<std::uint64_t> received{0};

  std::vector<std::thread> cons, prod;
  for (int c = 0; c < C; ++c)
    cons.emplace_back([&] {
      std::vector<std::uint64_t> last(P, 0);  // last seq seen per producer (+1)
      std::uint64_t got = 0;
      Payload p;
      for (;;) {
        while (!q->try_pop(p)) std::this_thread::yield();
        if (p.w[0] == kStop) break;
        const std::uint64_t id = p.w[0];                  // id = producer * per_producer + seq
        bool intact = true;  // words 1..7 must be derived from the id in word 0
        for (int i = 1; i < 8; ++i) intact &= (p.w[i] == id * 0x9E3779B97F4A7C15ull + i);
        if (!intact || id >= total) { ok = false; break; }
        if (seen[id].exchange(1) != 0) { ok = false; break; }  // duplicate
        const std::uint64_t prod_id = id / per_producer, seq = id % per_producer;
        if (seq + 1 <= last[prod_id]) { ok = false; break; }   // per-producer order
        last[prod_id] = seq + 1;
        ++got;
      }
      received.fetch_add(got);
    });
  for (int pi = 0; pi < P; ++pi)
    prod.emplace_back([&, pi] {
      for (std::uint64_t s = 0; s < per_producer; ++s) {
        const std::uint64_t id = pi * per_producer + s;
        Payload pl;
        pl.w[0] = id;
        for (int i = 1; i < 8; ++i) pl.w[i] = id * 0x9E3779B97F4A7C15ull + i;
        while (!q->try_push(pl)) std::this_thread::yield();
      }
    });
  for (auto& t : prod) t.join();
  for (int c = 0; c < C; ++c) {
    Payload stop{};
    stop.w[0] = kStop;
    while (!q->try_push(stop)) std::this_thread::yield();
  }
  for (auto& t : cons) t.join();
  CHECK(ok.load());
  CHECK(received.load() == total);
  for (auto& s : seen) CHECK(s.load() == 1);
}

template <Layout L>
void run_all(std::uint64_t n) {
  std::printf("  layout: %s\n", spsc::to_string(L));
  test_basic_and_wraparound<L>();
  test_lifetime<L>();
  test_move_only_and_strings<L>();
  test_two_thread_stress<L>(n);
  test_bulk_and_zero_copy<L>();
  test_bulk_stress<L>(n);
  test_payload_sizes<L>(n / 20 + 1);
}

int main(int argc, char** argv) {
  const std::uint64_t n = argc > 1 ? std::strtoull(argv[1], nullptr, 10) : 2'000'000;
  std::printf("SPSC tests (stress items per layout: %llu)\n", static_cast<unsigned long long>(n));
  run_all<Layout::Packed>(n);
  run_all<Layout::Padded>(n);
  run_all<Layout::PaddedCached>(n);
  std::printf("  byte ring (variable-length messages)\n");
  test_byte_ring_single_thread();
  test_byte_ring_stress(n);
  std::printf("  blocking wrapper\n");
  test_blocking();
  std::printf("  shared-memory-backed queues, two threads (TSan sees these accesses)\n");
  test_shm_backed_two_threads(n);
  std::printf("  fan-in MPSC (per-producer rings)\n");
  test_fanin_basic();
  for (int p : {1, 2, 4, 8}) test_fanin_stress(p, n / 8 + 1);
  std::printf("  MPMC queue\n");
  test_mpmc_basic();
  for (auto [p, c] : {std::pair{1, 1}, std::pair{2, 2}, std::pair{4, 1}, std::pair{1, 4}, std::pair{4, 4}})
    test_mpmc_stress(p, c, n / 8 + 1);
  std::puts("ALL TESTS PASSED");
  return 0;
}
