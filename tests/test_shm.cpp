// SPDX-License-Identifier: MIT
// test_shm.cpp — cross-PROCESS tests: SpscQueue and ByteRing living in POSIX shared memory.
// The child re-attaches by NAME (a separate mapping at a different address), which proves the
// structures are position-independent. Kept in its own binary so fork() happens before any
// threads exist.
#include <sched.h>
#include <sys/wait.h>
#include <unistd.h>

#include <csignal>
#include <limits>
#include <stdexcept>
#include <utility>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>

#include "spsc/byte_ring.hpp"
#include "spsc/shm.hpp"
#include "spsc/spsc_queue.hpp"

#define CHECK(cond)                                                                   \
  do {                                                                                \
    if (!(cond)) {                                                                    \
      std::fprintf(stderr, "CHECK failed: %s  (%s:%d)\n", #cond, __FILE__, __LINE__); \
      std::abort();                                                                   \
    }                                                                                 \
  } while (0)

namespace {

// Yield while waiting: spinning without yielding makes each hand-off cost a scheduler time slice
// on a 1-2 CPU CI box (a test that only passes on big machines is a flaky test).
inline void wait_a_bit() { ::sched_yield(); }

struct Item {  // trivially copyable, 24 bytes
  std::uint64_t seq, a, b;
};

std::string unique_name(const char* tag) {
  return std::string("/spsc_t_") + tag + std::to_string(::getpid() % 100000);  // < 31 chars (macOS)
}

int wait_child(pid_t pid) {
  int st = 0;
  CHECK(::waitpid(pid, &st, 0) == pid);
  return WIFEXITED(st) ? WEXITSTATUS(st) : 100 + WTERMSIG(st);
}

void test_spsc_cross_process(std::uint64_t n) {
  using Q = spsc::SpscQueue<Item, 1024>;
  const std::string name = unique_name("q");
  auto region = spsc::ShmRegion::create(name, sizeof(Q));
  Q* q = spsc::construct_in_shm<Q>(region);  // parent keeps this mapping; the child re-maps by name

  const pid_t pid = ::fork();
  CHECK(pid >= 0);
  if (pid == 0) {  // ---- child = consumer, attaches BY NAME
    ::alarm(300);
    try {
      auto r = spsc::ShmRegion::open(name, sizeof(Q));
      Q* cq = spsc::attach_in_shm<Q>(r);
      Item it;
      for (std::uint64_t i = 0; i < n; ++i) {
        while (!cq->try_pop(it)) wait_a_bit();
        if (it.seq != i || it.a != i * 3 || it.b != ~i) ::_exit(2);
      }
      ::_exit(0);
    } catch (...) {
      ::_exit(3);
    }
  }
  ::alarm(300);
  for (std::uint64_t i = 0; i < n; ++i) {
    const Item it{i, i * 3, ~i};
    while (!q->try_push(it)) wait_a_bit();
  }
  CHECK(wait_child(pid) == 0);
  ::alarm(0);
}

void test_byte_ring_cross_process(std::uint64_t n) {
  using R = spsc::ByteRing<4096>;
  const std::string name = unique_name("r");
  auto region = spsc::ShmRegion::create(name, sizeof(R));
  R* ring = spsc::construct_in_shm<R>(region);

  const pid_t pid = ::fork();
  CHECK(pid >= 0);
  if (pid == 0) {
    ::alarm(300);
    try {
      auto r = spsc::ShmRegion::open(name, sizeof(R));
      R* cr = spsc::attach_in_shm<R>(r);
      std::uint64_t expect = 0;
      bool bad = false;
      while (expect < n && !bad) {
        const std::size_t got = cr->poll([&](int type, const void* d, std::size_t len) {
          std::uint64_t seq;
          if (len < 8) { bad = true; return; }
          std::memcpy(&seq, d, 8);
          const std::size_t want = 8 + static_cast<std::size_t>(expect * 13 % 200);
          if (seq != expect || len != want || type != 1 + static_cast<int>(expect % 4)) bad = true;
          for (std::size_t i = 8; i < len; ++i)
            if (static_cast<const unsigned char*>(d)[i] != static_cast<unsigned char>(expect + i)) bad = true;
          ++expect;
        });
        if (!got) wait_a_bit();
      }
      ::_exit(bad ? 2 : 0);
    } catch (...) {
      ::_exit(3);
    }
  }
  ::alarm(300);
  for (std::uint64_t i = 0; i < n; ++i) {
    const std::size_t len = 8 + static_cast<std::size_t>(i * 13 % 200);
    void* p;
    while (!(p = ring->try_claim(len, 1 + static_cast<int>(i % 4)))) wait_a_bit();
    auto* b = static_cast<unsigned char*>(p);
    std::memcpy(b, &i, 8);
    for (std::size_t k = 8; k < len; ++k) b[k] = static_cast<unsigned char>(i + k);
    ring->commit();
  }
  CHECK(wait_child(pid) == 0);
  ::alarm(0);
}

void test_region_api() {
  const std::string name = unique_name("a");
  {
    auto r1 = spsc::ShmRegion::create(name, 4096);
    std::memset(r1.data(), 0xAB, 4096);
    {  // a second attach sees the same bytes
      auto r2 = spsc::ShmRegion::open(name, 4096);
      CHECK(static_cast<unsigned char*>(r2.data())[100] == 0xAB);
      static_cast<unsigned char*>(r2.data())[100] = 0xCD;
      CHECK(static_cast<unsigned char*>(r1.data())[100] == 0xCD);
    }
    // re-creating replaces the stale object, zero-filled
    auto r3 = spsc::ShmRegion::create(name, 4096);
    CHECK(static_cast<unsigned char*>(r3.data())[0] == 0);
    // opening with a larger size than exists is rejected
    bool threw = false;
    try { auto bad = spsc::ShmRegion::open(name, 1 << 20); } catch (const std::runtime_error&) { threw = true; }
    CHECK(threw);
  }
  // owner destroyed => name unlinked => open fails
  bool threw = false;
  try { auto gone = spsc::ShmRegion::open(name, 16); } catch (const std::runtime_error&) { threw = true; }
  CHECK(threw);
}

// Error paths and ownership rules of ShmRegion / construct_in_shm / attach_in_shm. (The cross-process
// tests above leave their child via _exit(), so these single-process tests are also what exercise
// attach_in_shm and the failure paths under coverage measurement.)
void test_error_paths_and_ownership() {
  using Q = spsc::SpscQueue<std::uint64_t, 64>;
  const std::string name = unique_name("e");

  // 1. A region that is too small for the queue is rejected by both construct and attach.
  {
    auto tiny = spsc::ShmRegion::create(name, 64);
    bool threw_construct = false, threw_attach = false;
    try { (void)spsc::construct_in_shm<Q>(tiny); } catch (const std::runtime_error&) { threw_construct = true; }
    try { (void)spsc::attach_in_shm<Q>(tiny); } catch (const std::runtime_error&) { threw_attach = true; }
    CHECK(threw_construct && threw_attach);
  }

  // 2. Construct, then attach IN-PROCESS: same bytes, same queue state through either pointer.
  {
    auto region = spsc::ShmRegion::create(name, sizeof(Q));
    Q* made = spsc::construct_in_shm<Q>(region);
    Q* attached = spsc::attach_in_shm<Q>(region);
    CHECK(made == attached);
    CHECK(made->try_push(41) && made->try_push(42));
    std::uint64_t v = 0;
    CHECK(attached->try_pop(v) && v == 41);
    auto second_mapping = spsc::ShmRegion::open(name, sizeof(Q));  // a distinct mapping of the same object
    Q* other = spsc::attach_in_shm<Q>(second_mapping);
    CHECK(other->try_pop(v) && v == 42);                           // sees the element pushed via the first
    CHECK(!made->try_pop(v));
  }

  // 3. Move semantics: ownership moves, the moved-from object owns nothing, the name is unlinked once.
  {
    spsc::ShmRegion a = spsc::ShmRegion::create(name, 4096);
    void* where = a.data();
    spsc::ShmRegion b = std::move(a);
    CHECK(!a.valid() && b.valid() && b.data() == where);
    spsc::ShmRegion c;
    CHECK(!c.valid() && c.size() == 0);
    c = std::move(b);
    CHECK(!b.valid() && c.valid() && c.size() == 4096);
    spsc::ShmRegion* alias = &c;
    c = std::move(*alias);  // self-move-assignment must be harmless (alias avoids -Wself-move)
    CHECK(c.valid());
  }
  bool gone = false;
  try { auto r = spsc::ShmRegion::open(name, 16); } catch (const std::runtime_error&) { gone = true; }
  CHECK(gone);  // exactly one unlink happened, by the last owner

  // 4. Failure paths clean up after themselves. A size that does not fit off_t at all (here SIZE_MAX,
  //    which converts to a negative offset) makes ftruncate fail deterministically; note that a merely
  //    HUGE size such as 2^62 would NOT fail on Linux (sparse file + lazy mapping). The failed create
  //    must leave no stray name behind; an over-long name is rejected up front.
  bool threw = false;
  try { auto huge = spsc::ShmRegion::create(name, std::numeric_limits<std::size_t>::max()); }
  catch (const std::runtime_error&) { threw = true; }
  CHECK(threw);
  bool stray = true;
  try { auto r = spsc::ShmRegion::open(name, 1); } catch (const std::runtime_error&) { stray = false; }
  CHECK(!stray);
  // mmap-failure path: a size past a 47-bit address space (2^48) typically fails at mmap with ENOMEM,
  // but not under every sanitizer / VM layout, so the OUTCOME is deliberately not asserted. What must hold
  // either way is the cleanup invariant: no shm name is left behind.
  try { auto big = spsc::ShmRegion::create(name, std::size_t{1} << 48); } catch (const std::runtime_error&) {}
  stray = true;
  try { auto r = spsc::ShmRegion::open(name, 1); } catch (const std::runtime_error&) { stray = false; }
  CHECK(!stray);
  // A name over the OS limit fails shm_open on every platform (ENAMETOOLONG; macOS allows only 31 chars).
  // (A name without a leading slash is NOT portable to test: glibc accepts it.)
  threw = false;
  try { auto bad = spsc::ShmRegion::create("/" + std::string(300, 'x'), 4096); } catch (const std::runtime_error&) { threw = true; }
  CHECK(threw);
}

}  // namespace

int main(int argc, char** argv) {
  const std::uint64_t n = argc > 1 ? std::strtoull(argv[1], nullptr, 10) : 1'000'000;
  std::printf("shared-memory tests (messages: %llu)\n", static_cast<unsigned long long>(n));
  test_region_api();
  std::printf("  region API ok\n");
  test_error_paths_and_ownership();
  std::printf("  error paths and ownership ok\n");
  test_spsc_cross_process(n);
  std::printf("  SpscQueue across processes ok\n");
  test_byte_ring_cross_process(n);
  std::printf("  ByteRing across processes ok\n");
  std::puts("ALL SHM TESTS PASSED");
  return 0;
}
