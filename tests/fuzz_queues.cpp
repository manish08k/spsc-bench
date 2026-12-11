// SPDX-License-Identifier: MIT
// fuzz_queues.cpp — differential testing: every queue is driven by a random operation script and
// compared, after EVERY operation, against a trivial std::deque reference model.
//
// What it checks (single-threaded, so the model is exact):
//   * SpscQueue (all 3 layouts): try_push / try_pop / try_push_n / try_pop_n / try_reserve+commit /
//     front+pop_front / consume_n: return values, FIFO contents, exact capacity (16), size_approx.
//   * ByteRing: variable-length write / claim+commit / poll(max): order, type, length, payload bytes,
//     the room rule (a write may fail only if the ring genuinely might not fit it), and
//     "ring empty <=> model empty".
//   * FanInMpsc: per-producer FIFO, per-ring capacity, pop succeeds iff any element exists.
//   * MpmcQueue: exact FIFO and capacity.
// Concurrency and memory ordering are covered elsewhere (TSan tests, herd7); THIS finds logic bugs in
// index arithmetic, wrap-around, batching and the cached-index refresh paths on arbitrary sequences.
//
// Two entry points sharing one implementation:
//   * default build (ctest):  main() runs seeded random scripts and replays any files given as
//                             arguments (e.g. a libFuzzer crash artifact):  spsc_diff_tests crash-abc123
//   * -DSPSC_LIBFUZZER:       LLVMFuzzerTestOneInput for coverage-guided fuzzing with clang:
//                             clang++ -fsanitize=fuzzer,address,undefined -DSPSC_LIBFUZZER ...
// The input's first byte picks the structure; the rest is an op script. Any mismatch aborts.

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <fstream>
#include <iterator>
#include <memory>
#include <new>
#include <string>
#include <vector>

#include "spsc/byte_ring.hpp"
#include "spsc/mpmc_queue.hpp"
#include "spsc/mpsc_fanin.hpp"
#include "spsc/spsc_queue.hpp"

namespace {

[[noreturn]] void mismatch(const char* expr, int line) {
  std::fprintf(stderr, "MODEL MISMATCH: %s  (fuzz_queues.cpp:%d)\n", expr, line);
  std::abort();
}
#define REQUIRE(cond) \
  do {                \
    if (!(cond)) mismatch(#cond, __LINE__); \
  } while (0)

// Byte-stream reader that never fails: past the end it yields zeros, so every input is a valid script.
struct Input {
  const std::uint8_t* p;
  std::size_t n;
  std::size_t i = 0;
  bool done() const { return i >= n; }
  std::uint8_t u8() { return i < n ? p[i++] : std::uint8_t{0}; }
};

// ------------------------------------------------------------------ SpscQueue
template <spsc::Layout L>
void run_spsc(Input& in) {
  // Tiny ring: wrap and full/empty every few ops. 16 x 4 B = 64 B exactly fills the queue's 64-byte
  // alignment unit, so an out-of-range slot index lands outside the object where ASan can see it
  // (with 8 slots it would hide in alignment padding).
  constexpr std::size_t kCap = 16, kMaxBatch = 20;
  auto q = std::make_unique<spsc::SpscQueue<std::uint32_t, kCap, L>>();
  std::deque<std::uint32_t> model;
  std::uint32_t next = 1;

  while (!in.done()) {
    switch (in.u8() % 7) {
      case 0: {  // try_push
        const bool ok = q->try_push(next);
        REQUIRE(ok == (model.size() < kCap));
        if (ok) model.push_back(next);
        ++next;
        break;
      }
      case 1: {  // try_pop
        std::uint32_t v = 0;
        const bool ok = q->try_pop(v);
        REQUIRE(ok == !model.empty());
        if (ok) { REQUIRE(v == model.front()); model.pop_front(); }
        break;
      }
      case 2: {  // try_push_n: partial pushes allowed, exactly min(k, free)
        const std::size_t k = 1 + in.u8() % kMaxBatch;
        std::uint32_t buf[kMaxBatch];
        for (std::size_t j = 0; j < k; ++j) buf[j] = next + static_cast<std::uint32_t>(j);
        const std::size_t got = q->try_push_n(buf, k);
        REQUIRE(got == std::min(k, kCap - model.size()));
        for (std::size_t j = 0; j < got; ++j) model.push_back(buf[j]);
        next += static_cast<std::uint32_t>(k);
        break;
      }
      case 3: {  // try_pop_n
        const std::size_t k = 1 + in.u8() % kMaxBatch;
        std::uint32_t buf[kMaxBatch] = {};
        const std::size_t got = q->try_pop_n(buf, k);
        REQUIRE(got == std::min(k, model.size()));
        for (std::size_t j = 0; j < got; ++j) { REQUIRE(buf[j] == model.front()); model.pop_front(); }
        break;
      }
      case 4: {  // zero-copy produce
        void* p = q->try_reserve();
        REQUIRE((p != nullptr) == (model.size() < kCap));
        if (p) {
          ::new (p) std::uint32_t(next);
          q->commit();
          model.push_back(next);
        }
        ++next;
        break;
      }
      case 5: {  // zero-copy consume of one element
        std::uint32_t* f = q->front();
        REQUIRE((f != nullptr) == !model.empty());
        if (f) { REQUIRE(*f == model.front()); q->pop_front(); model.pop_front(); }
        break;
      }
      case 6: {  // consume_n visits in order, up to max
        const std::size_t mx = 1 + in.u8() % kMaxBatch;
        std::size_t seen = 0;
        const std::size_t got = q->consume_n(
            [&](std::uint32_t& v) {
              REQUIRE(seen < model.size());
              REQUIRE(v == model[seen]);
              ++seen;
            },
            mx);
        REQUIRE(got == std::min(mx, model.size()));
        REQUIRE(seen == got);
        for (std::size_t j = 0; j < got; ++j) model.pop_front();
        break;
      }
    }
    REQUIRE(q->size_approx() == model.size());
    REQUIRE(q->empty_approx() == model.empty());
  }
  // drain: everything left comes out in order
  std::uint32_t v;
  while (!model.empty()) { REQUIRE(q->try_pop(v) && v == model.front()); model.pop_front(); }
  REQUIRE(!q->try_pop(v));
}

// ------------------------------------------------------------------- ByteRing
void run_ring(Input& in) {
  using R = spsc::ByteRing<256>;  // tiny: every wrap case, including an 8-byte tail fragment
  auto r = std::make_unique<R>();
  struct Rec {
    std::uint32_t id;
    int type;
    std::size_t len;
  };
  std::deque<Rec> model;
  std::uint32_t next_id = 1;
  auto pattern = [](std::uint32_t id, std::size_t i) { return static_cast<unsigned char>(id * 31u + i * 7u); };

  while (!in.done()) {
    switch (in.u8() % 4) {
      case 0:
      case 1:
      case 2: {  // write (copy-in) or claim+commit (in place)
        const std::size_t len = in.u8() % (R::max_payload() + 1);
        const int type = 1 + in.u8() % 5;
        const std::size_t rec = R::record_size(len);
        const std::size_t used = r->used_bytes_approx();
        bool ok;
        if (in.u8() & 1) {
          unsigned char buf[R::max_payload() + 1];
          for (std::size_t j = 0; j < len; ++j) buf[j] = pattern(next_id, j);
          ok = r->try_write(buf, len, type);
        } else {
          void* p = r->try_claim(len, type);
          ok = p != nullptr;
          if (ok) {
            for (std::size_t j = 0; j < len; ++j) static_cast<unsigned char*>(p)[j] = pattern(next_id, j);
            r->commit();
          }
        }
        if (ok) {
          REQUIRE(used + rec <= R::capacity_bytes());      // it really fit
          model.push_back({next_id, type, len});
        } else {
          // A failure is legitimate only if the ring might not fit the record: worst case it needs
          // (tail fragment padding, at most rec-8) + rec bytes.
          REQUIRE(used + (2 * rec - 8) > R::capacity_bytes());
        }
        ++next_id;
        break;
      }
      case 3: {  // poll up to max messages (or unlimited)
        const std::size_t mx = (in.u8() % 7 == 0) ? static_cast<std::size_t>(-1) : 1 + in.u8() % 6;
        const std::size_t before = model.size();
        const std::size_t got = r->poll(
            [&](int type, const void* d, std::size_t len) {
              REQUIRE(!model.empty());
              const Rec& f = model.front();
              REQUIRE(type == f.type && len == f.len);
              const auto* b = static_cast<const unsigned char*>(d);
              for (std::size_t j = 0; j < len; ++j) REQUIRE(b[j] == pattern(f.id, j));
              model.pop_front();
            },
            mx);
        REQUIRE(got <= mx);
        REQUIRE(got == before - model.size());
        if (before > 0) REQUIRE(got >= 1);  // single-threaded: published data is always visible
        break;
      }
    }
    REQUIRE(r->used_bytes_approx() <= R::capacity_bytes());
    if (model.empty()) REQUIRE(r->used_bytes_approx() == 0);  // padding is consumed with its record
  }
  // drain
  while (r->poll([&](int, const void*, std::size_t) { REQUIRE(!model.empty()); model.pop_front(); }) != 0) {}
  REQUIRE(model.empty());
}

// ------------------------------------------------------------------- FanInMpsc
void run_fanin(Input& in) {
  constexpr std::size_t kP = 4, kCap = 16;  // 16 x 4 B per ring: see run_spsc
  using Q = spsc::FanInMpsc<std::uint32_t, kP, kCap>;
  auto q = std::make_unique<Q>();
  std::vector<Q::Producer> prod;
  std::deque<std::uint32_t> model[kP];
  std::uint32_t seq[kP] = {};
  auto total = [&] {
    std::size_t t = 0;
    for (auto& m : model) t += m.size();
    return t;
  };
  auto take = [&](std::uint32_t v) {  // v must be the FRONT of its producer's model queue (per-producer FIFO)
    const std::size_t k = v >> 24;
    REQUIRE(k < prod.size());
    REQUIRE(!model[k].empty() && model[k].front() == v);
    model[k].pop_front();
  };

  while (!in.done()) {
    switch (in.u8() % 4) {
      case 0: {  // register a producer
        auto h = q->register_producer();
        if (prod.size() < kP) { REQUIRE(static_cast<bool>(h)); prod.push_back(h); }
        else REQUIRE(!static_cast<bool>(h));  // all slots taken
        break;
      }
      case 1:
      case 2: {  // push on some registered producer
        const std::uint8_t pick = in.u8();
        if (prod.empty()) break;
        const std::size_t k = pick % prod.size();
        const std::uint32_t v = (static_cast<std::uint32_t>(k) << 24) | seq[k];
        const bool ok = prod[k].try_push(v);
        REQUIRE(ok == (model[k].size() < kCap));  // each ring is bounded independently
        if (ok) { model[k].push_back(v); ++seq[k]; }
        break;
      }
      case 3: {  // pop one, or consume a batch
        if (in.u8() & 1) {
          std::uint32_t v = 0;
          const bool ok = q->try_pop(v);
          REQUIRE(ok == (total() > 0));
          if (ok) take(v);
        } else {
          const std::size_t mx = 1 + in.u8() % 10, before = total();
          const std::size_t got = q->consume([&](std::uint32_t&& v) { take(v); }, mx);
          REQUIRE(got == std::min(mx, before));
        }
        break;
      }
    }
    REQUIRE(q->producers() == prod.size());
  }
  std::uint32_t v;
  while (total() > 0) { REQUIRE(q->try_pop(v)); take(v); }
  REQUIRE(!q->try_pop(v));
}

// ------------------------------------------------------------------ MpmcQueue
void run_mpmc(Input& in) {
  constexpr std::size_t kCap = 8;
  auto q = std::make_unique<spsc::MpmcQueue<std::uint32_t, kCap>>();
  std::deque<std::uint32_t> model;
  std::uint32_t next = 1;
  while (!in.done()) {
    if (in.u8() & 1) {
      const bool ok = q->try_push(next);
      REQUIRE(ok == (model.size() < kCap));
      if (ok) model.push_back(next);
      ++next;
    } else {
      std::uint32_t v = 0;
      const bool ok = q->try_pop(v);
      REQUIRE(ok == !model.empty());
      if (ok) { REQUIRE(v == model.front()); model.pop_front(); }
    }
  }
  std::uint32_t v;
  while (!model.empty()) { REQUIRE(q->try_pop(v) && v == model.front()); model.pop_front(); }
  REQUIRE(!q->try_pop(v));
}

void run_script(const std::uint8_t* data, std::size_t n) {
  Input in{data, n};
  if (in.done()) return;
  switch (in.u8() % 6) {
    case 0: run_spsc<spsc::Layout::Packed>(in); break;
    case 1: run_spsc<spsc::Layout::Padded>(in); break;
    case 2: run_spsc<spsc::Layout::PaddedCached>(in); break;
    case 3: run_ring(in); break;
    case 4: run_fanin(in); break;
    case 5: run_mpmc(in); break;
  }
}

}  // namespace

#ifdef SPSC_LIBFUZZER
extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
  run_script(data, size);
  return 0;
}
#else
int main(int argc, char** argv) {
  std::size_t iters = 3000;
  std::uint64_t seed = 0x9E3779B97F4A7C15ull;
  std::vector<std::string> files;
  for (int i = 1; i < argc; ++i) {
    if (!std::strcmp(argv[i], "--iters") && i + 1 < argc) iters = std::strtoull(argv[++i], nullptr, 10);
    else if (!std::strcmp(argv[i], "--seed") && i + 1 < argc) seed = std::strtoull(argv[++i], nullptr, 10);
    else files.emplace_back(argv[i]);
  }
  // Replay mode: run given files (e.g. a libFuzzer crash-*/corpus files) through the same checker.
  for (const auto& f : files) {
    std::ifstream in(f, std::ios::binary);
    if (!in) { std::fprintf(stderr, "cannot open %s\n", f.c_str()); return 2; }
    std::vector<std::uint8_t> bytes((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
    run_script(bytes.data(), bytes.size());
    std::printf("replayed %s (%zu bytes): ok\n", f.c_str(), bytes.size());
  }
  if (!files.empty()) return 0;

  std::uint64_t s = seed ? seed : 1;
  auto rnd = [&s]() { s ^= s >> 12; s ^= s << 25; s ^= s >> 27; return s * 2685821657736338717ull; };
  std::size_t scripts = 0, bytes_total = 0;
  for (std::size_t it = 0; it < iters; ++it) {
    // mostly mid-sized scripts, sometimes very long ones so deep states (many wraps) are reached
    const std::size_t len = (it % 50 == 0) ? 200000 : 1 + rnd() % 3000;
    std::vector<std::uint8_t> buf(len);
    for (auto& b : buf) b = static_cast<std::uint8_t>(rnd() >> 24);
    buf[0] = static_cast<std::uint8_t>(it % 6);  // cycle through all structures
    run_script(buf.data(), buf.size());
    ++scripts;
    bytes_total += buf.size();
  }
  std::printf("differential test: %zu scripts, %zu op bytes, all queues matched the model (seed %llu)\n", scripts,
              bytes_total, static_cast<unsigned long long>(seed));
  return 0;
}
#endif
