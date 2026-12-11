// SPDX-License-Identifier: MIT
// mpsc_fanin.hpp — multi-producer / SINGLE-consumer queue built from one SPSC ring per producer.
//
// Why: a shared MPMC queue (MpmcQueue) makes every producer CAS the same counter and bounce the
// same cache line, so throughput stops scaling (or drops) as producers are added. Here each
// producer owns a private SpscQueue, so producers never touch each other's cache lines and there
// is no CAS anywhere; the single consumer polls the rings. This is the idea behind per-producer
// sub-queues in moodycamel::ConcurrentQueue and behind many "sharded" logging/telemetry paths.
//
//     producer 0 -> [ SPSC ring 0 ] -.
//     producer 1 -> [ SPSC ring 1 ] -+--> consumer (round-robin with a per-ring quota)
//     producer 2 -> [ SPSC ring 2 ] -'

//
// Trade-offs (be honest about them):
//   * exactly ONE consumer thread (MPSC, not MPMC);
//   * a fixed maximum number of producers, each registered once (register_producer());
//   * ordering is per-producer FIFO only, NOT global FIFO across producers;
//   * back-pressure is per ring: a full ring blocks only its own producer;
//   * memory = MaxProducers x RingCapacity x sizeof(T), allocated up front.
//
// Ordering: each ring is a normal SpscQueue (acquire/release pairs). Rings are constructed with the
// queue itself, so the consumer scanning a ring whose producer has just registered (or has not yet
// pushed) just sees an empty ring.

#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <stdexcept>

#include "spsc/spsc_queue.hpp"

namespace spsc {

template <typename T, std::size_t MaxProducers, std::size_t RingCapacity>
class FanInMpsc {
  static_assert(MaxProducers >= 1, "need at least one producer slot");

 public:
  using value_type = T;
  using Ring = SpscQueue<T, RingCapacity, Layout::PaddedCached>;

  // Handle owned by exactly one producer thread.
  class Producer {
   public:
    Producer() = default;
    bool try_push(const T& v) { return ring_->try_push(v); }
    bool try_push(T&& v) { return ring_->try_push(std::move(v)); }
    template <typename... Args>
    bool try_emplace(Args&&... a) { return ring_->try_emplace(std::forward<Args>(a)...); }
    explicit operator bool() const noexcept { return ring_ != nullptr; }

   private:
    friend class FanInMpsc;
    explicit Producer(Ring* r) : ring_(r) {}
    Ring* ring_ = nullptr;
  };

  // Called once per producer thread (any thread, any time). Returns an empty handle
  // (operator bool == false) if all MaxProducers slots are taken.
  Producer register_producer() {
    std::size_t i = registered_.load(std::memory_order_relaxed);
    do {
      if (i >= MaxProducers) return Producer{};
    } while (!registered_.compare_exchange_weak(i, i + 1, std::memory_order_acq_rel, std::memory_order_relaxed));
    // Slot i is ours alone. All rings are constructed together with the queue, so the consumer can
    // safely scan ring i as soon as the claim is visible (an empty ring scans as empty).
    return Producer{&rings_[i]};
  }

  // ---- consumer thread only ----
  // Pops one element from some ring. Stays on a ring for up to kQuota consecutive elements (keeps
  // the consumer's accesses sequential and cache-friendly), then moves on so no producer starves.
  bool try_pop(T& out) {
    const std::size_t n = registered_.load(std::memory_order_acquire);
    if (n == 0) return false;
    for (std::size_t tried = 0; tried < n; ++tried) {
      if (cur_ >= n) cur_ = 0;
      if (rings_[cur_].try_pop(out)) {
        if (++taken_ >= kQuota) advance(n);
        return true;
      }
      advance(n);  // this ring is empty: try the next one
    }
    return false;
  }

  // Drains up to max elements into f(T&&) (moves them out), fairly across rings. Returns count.
  template <typename F>
  std::size_t consume(F&& f, std::size_t max) {
    std::size_t got = 0;
    T v;
    while (got < max && try_pop(v)) {
      f(std::move(v));
      ++got;
    }
    return got;
  }

  static constexpr std::size_t max_producers() noexcept { return MaxProducers; }
  std::size_t producers() const noexcept { return registered_.load(std::memory_order_acquire); }

 private:
  static constexpr std::size_t kQuota = 64;

  void advance(std::size_t n) noexcept {
    cur_ = (cur_ + 1 >= n) ? 0 : cur_ + 1;
    taken_ = 0;
  }

  Ring rings_[MaxProducers];
  alignas(kCacheLine) std::atomic<std::size_t> registered_{0};  // slots claimed; consumer scans [0, this)
  // consumer-private scan state, on its own line
  alignas(kCacheLine) std::size_t cur_ = 0;
  std::size_t taken_ = 0;
};

}  // namespace spsc
