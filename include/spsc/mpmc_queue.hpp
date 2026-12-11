// SPDX-License-Identifier: MIT
// mpmc_queue.hpp — bounded multi-producer / multi-consumer queue (Vyukov's design).
//
// Each slot carries a sequence number that says whose turn it is:
//     seq == pos          slot is free for the producer that claims position `pos`
//     seq == pos + 1      slot holds data for the consumer that claims position `pos`
//     seq == pos + Cap    slot has been consumed; free for the *next lap* (pos + Cap)
// Producers (and consumers) race on a single shared counter with a CAS to claim a
// position, then work on their private slot with no further contention.
//
// Ordering: the slot's seq is the synchronisation variable.
//     producer: write data -> seq.store(pos+1, release)   consumer: seq.load(acquire) -> read data
//     consumer: read data  -> seq.store(pos+Cap, release) producer: seq.load(acquire) -> reuse slot
// The position counters are only used to claim positions, so relaxed CAS is enough.
//
// Compared to SpscQueue this pays a CAS per operation (and contention on the two
// counters), which is the price of generality. Lock-free, not wait-free.
// Per-producer FIFO order is preserved. Slots are cache-line padded.

#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

#include "spsc/spsc_queue.hpp"  // kCacheLine

namespace spsc {

template <typename T, std::size_t Capacity>
class MpmcQueue {
  static_assert(Capacity >= 2 && (Capacity & (Capacity - 1)) == 0,
                "Capacity must be a power of two >= 2");
  static_assert(std::is_nothrow_destructible_v<T>, "T must be nothrow destructible");
  static constexpr std::size_t kMask = Capacity - 1;

  struct alignas(kCacheLine) Cell {
    std::atomic<std::size_t> seq;
    alignas(T) std::byte storage[sizeof(T)];
  };

 public:
  using value_type = T;
  MpmcQueue() : cells_(new Cell[Capacity]) {
    for (std::size_t i = 0; i < Capacity; ++i) cells_[i].seq.store(i, std::memory_order_relaxed);
  }
  MpmcQueue(const MpmcQueue&) = delete;
  MpmcQueue& operator=(const MpmcQueue&) = delete;

  // Not thread-safe: all producers/consumers must be finished.
  ~MpmcQueue() {
    std::size_t h = deq_.load(std::memory_order_relaxed);
    const std::size_t t = enq_.load(std::memory_order_relaxed);
    for (; h != t; ++h) value(cells_[h & kMask])->~T();
  }

  template <typename... Args>
  bool try_emplace(Args&&... args) {
    std::size_t pos = enq_.load(std::memory_order_relaxed);
    Cell* c;
    for (;;) {
      c = &cells_[pos & kMask];
      const std::size_t seq = c->seq.load(std::memory_order_acquire);
      const std::intptr_t dif = static_cast<std::intptr_t>(seq) - static_cast<std::intptr_t>(pos);
      if (dif == 0) {  // slot is free for this position: try to claim it
        if (enq_.compare_exchange_weak(pos, pos + 1, std::memory_order_relaxed)) break;
        // CAS failure reloaded `pos`; retry
      } else if (dif < 0) {
        return false;  // slot still holds last lap's data => full
      } else {
        pos = enq_.load(std::memory_order_relaxed);  // another producer got here first
      }
    }
    ::new (static_cast<void*>(c->storage)) T(std::forward<Args>(args)...);
    c->seq.store(pos + 1, std::memory_order_release);  // publish to the consumer of `pos`
    return true;
  }
  bool try_push(const T& v) { return try_emplace(v); }
  bool try_push(T&& v) { return try_emplace(std::move(v)); }

  bool try_pop(T& out) {
    std::size_t pos = deq_.load(std::memory_order_relaxed);
    Cell* c;
    for (;;) {
      c = &cells_[pos & kMask];
      const std::size_t seq = c->seq.load(std::memory_order_acquire);
      const std::intptr_t dif =
          static_cast<std::intptr_t>(seq) - static_cast<std::intptr_t>(pos + 1);
      if (dif == 0) {  // slot has data for this position: try to claim it
        if (deq_.compare_exchange_weak(pos, pos + 1, std::memory_order_relaxed)) break;
      } else if (dif < 0) {
        return false;  // producer hasn't published yet => empty
      } else {
        pos = deq_.load(std::memory_order_relaxed);
      }
    }
    T* p = value(*c);
    out = std::move(*p);
    p->~T();
    c->seq.store(pos + Capacity, std::memory_order_release);  // free slot for next lap
    return true;
  }

  static constexpr std::size_t capacity() noexcept { return Capacity; }

 private:
  static T* value(Cell& c) noexcept { return std::launder(reinterpret_cast<T*>(c.storage)); }

  std::unique_ptr<Cell[]> cells_;
  alignas(kCacheLine) std::atomic<std::size_t> enq_{0};  // contended by producers only
  alignas(kCacheLine) std::atomic<std::size_t> deq_{0};  // contended by consumers only
};

}  // namespace spsc
