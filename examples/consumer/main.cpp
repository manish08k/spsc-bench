// SPDX-License-Identifier: MIT
// Uses every public queue through the installed package.
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>

#include "spsc/blocking_spsc.hpp"
#include "spsc/byte_ring.hpp"
#include "spsc/mpmc_queue.hpp"
#include "spsc/mpsc_fanin.hpp"
#include "spsc/shm.hpp"
#include "spsc/spsc_queue.hpp"

#define REQUIRE(c) do { if (!(c)) { std::fprintf(stderr, "FAILED: %s\n", #c); return 1; } } while (0)

int main() {
  auto q = std::make_unique<spsc::SpscQueue<int, 8>>();
  int v = 0;
  REQUIRE(q->try_push(41) && q->try_pop(v) && v == 41);

  auto r = std::make_unique<spsc::ByteRing<256>>();
  REQUIRE(r->try_write("hello", 5, 1));
  std::size_t seen = 0;
  bool match = false;  // (no REQUIRE inside the lambda: it `return`s an int and would change the lambda's type)
  REQUIRE(r->poll([&](int, const void* d, std::size_t n) { seen = n; match = std::memcmp(d, "hello", 5) == 0; }) == 1);
  REQUIRE(seen == 5 && match);

  auto m = std::make_unique<spsc::MpmcQueue<int, 8>>();
  REQUIRE(m->try_push(7) && m->try_pop(v) && v == 7);

  auto f = std::make_unique<spsc::FanInMpsc<int, 2, 8>>();
  auto p = f->register_producer();
  REQUIRE(p && p.try_push(9) && f->try_pop(v) && v == 9);

  auto b = std::make_unique<spsc::BlockingSpsc<spsc::SpscQueue<int, 8>>>();
  REQUIRE(b->try_push(5) && b->pop(v) && v == 5);

  std::puts("consumer: all queues work through the installed package");
  return 0;
}
