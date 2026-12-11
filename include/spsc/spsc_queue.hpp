// SPDX-License-Identifier: MIT
// spsc_queue.hpp — bounded, wait-free single-producer / single-consumer ring buffer.
//
// Design summary (details in README.md):
//   * Indices are free-running size_t counters (never masked when stored), so
//     "full" is `tail - head == Capacity` and "empty" is `head == tail`.
//     No slot is wasted, and wrap-around of the counters is harmless because
//     unsigned subtraction is modular.
//   * Memory ordering — the whole algorithm is two release/acquire pairs:
//        producer: write slot  --release store tail-->  consumer: acquire load tail, read slot
//        consumer: read slot   --release store head-->  producer: acquire load head, reuse slot
//     Each side reads its *own* index with relaxed (it is the only writer).
//   * Layout is a template parameter so the benchmark can demonstrate the cost
//     of each optimisation:
//        Packed        head/tail adjacent in one cache line (false sharing)
//        Padded        head and tail on separate cache lines
//        PaddedCached  Padded + each side caches the other side's index and
//                      only re-reads the shared atomic when it looks full/empty
//
// The object embeds its storage, so for large Capacity allocate it on the heap
// (std::make_unique) — over-aligned new is handled by C++17.

#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <algorithm>
#include <new>
#include <type_traits>
#include <utility>

namespace spsc {

// 64 B is correct for x86-64 and most ARM server cores. Apple silicon uses 128 B
// lines and some Intel parts prefetch line *pairs*; bump to 128 there.
// (std::hardware_destructive_interference_size is deliberately avoided: it is ABI
// unstable and GCC warns about using it in headers.)
#if defined(__APPLE__) && defined(__aarch64__)
inline constexpr std::size_t kCacheLine = 128;  // Apple M-series: 128 B lines
#else
inline constexpr std::size_t kCacheLine = 64;
#endif

enum class Layout { Packed, Padded, PaddedCached };

constexpr const char* to_string(Layout l) noexcept {
  switch (l) {
    case Layout::Packed:       return "packed (false sharing)";
    case Layout::Padded:       return "padded";
    case Layout::PaddedCached: return "padded + cached idx";
  }
  return "?";
}

template <typename T, std::size_t Capacity, Layout L = Layout::PaddedCached>
class SpscQueue {
  static_assert(Capacity >= 2 && (Capacity & (Capacity - 1)) == 0,
                "Capacity must be a power of two >= 2");
  static_assert(std::is_nothrow_destructible_v<T>, "T must be nothrow destructible");

  static constexpr bool kPadded = (L != Layout::Packed);
  static constexpr bool kCached = (L == Layout::PaddedCached);
  static constexpr std::size_t kMask = Capacity - 1;
  // Alignment of the producer-owned index line. Packed => no extra alignment,
  // so head_ and tail_ land in the same cache line on purpose.
  static constexpr std::size_t kProducerAlign = kPadded ? kCacheLine : alignof(std::size_t);

 public:
  using value_type = T;
  static constexpr Layout layout = L;

  SpscQueue() = default;
  SpscQueue(const SpscQueue&) = delete;
  SpscQueue& operator=(const SpscQueue&) = delete;

  // Not thread-safe: caller must guarantee both threads are done.
  ~SpscQueue() {
    std::size_t h = head_.load(std::memory_order_relaxed);
    const std::size_t t = tail_.load(std::memory_order_relaxed);
    for (; h != t; ++h) slot(h)->~T();
  }

  // ---------------------------------------------------------------- producer
  template <typename... Args>
  bool try_emplace(Args&&... args) noexcept(std::is_nothrow_constructible_v<T, Args&&...>) {
    const std::size_t t = tail_.load(std::memory_order_relaxed);  // we are the only writer
    if (full(t)) return false;
    ::new (static_cast<void*>(slot_storage(t))) T(std::forward<Args>(args)...);
    // RELEASE: publishes the slot contents to the consumer's acquire load of tail_.
    tail_.store(t + 1, std::memory_order_release);
    return true;
  }
  bool try_push(const T& v) { return try_emplace(v); }
  bool try_push(T&& v) { return try_emplace(std::move(v)); }

  // ---- bulk push: copies up to n elements with ONE release store (amortises the
  // coherence traffic over the whole batch). Returns how many were pushed (0..n);
  // a partial push happens when there is not enough room.
  std::size_t try_push_n(const T* src, std::size_t n) {
    const std::size_t t = tail_.load(std::memory_order_relaxed);
    const std::size_t k = std::min(n, free_slots(t, n));
    std::size_t i = 0;
    try {
      for (; i < k; ++i) ::new (static_cast<void*>(slot_storage(t + i))) T(src[i]);
    } catch (...) {
      while (i-- > 0) slot(t + i)->~T();  // nothing published yet: roll back
      throw;
    }
    if (k != 0) tail_.store(t + k, std::memory_order_release);
    return k;
  }

  // ---- zero-copy produce: get raw storage for ONE element inside the ring, construct
  // a T there (placement new), then commit(). Returns nullptr when full.
  // Contract: every non-null try_reserve() must be followed by exactly one construction
  // and one commit() before the next try_reserve().
  void* try_reserve() noexcept {
    const std::size_t t = tail_.load(std::memory_order_relaxed);
    return full(t) ? nullptr : static_cast<void*>(slot_storage(t));
  }
  void commit() noexcept {
    const std::size_t t = tail_.load(std::memory_order_relaxed);
    tail_.store(t + 1, std::memory_order_release);
  }

  // ---------------------------------------------------------------- consumer
  bool try_pop(T& out) noexcept(std::is_nothrow_move_assignable_v<T>) {
    const std::size_t h = head_.load(std::memory_order_relaxed);  // we are the only writer
    if (empty(h)) return false;
    T* p = slot(h);
    out = std::move(*p);
    p->~T();
    // RELEASE: tells the producer the slot is free *after* we finished reading it.
    head_.store(h + 1, std::memory_order_release);
    return true;
  }

  // ---- bulk pop: moves up to n elements into dst[0..k) (dst elements must already be
  // constructed) with ONE release store. Returns k (0..n).
  std::size_t try_pop_n(T* dst, std::size_t n) noexcept(std::is_nothrow_move_assignable_v<T>) {
    const std::size_t h = head_.load(std::memory_order_relaxed);
    const std::size_t k = std::min(n, available(h, n));
    for (std::size_t i = 0; i < k; ++i) {
      T* p = slot(h + i);
      dst[i] = std::move(*p);
      p->~T();
    }
    if (k != 0) head_.store(h + k, std::memory_order_release);
    return k;
  }

  // ---- zero-copy consume: visit up to max elements IN PLACE (no copy out of the ring),
  // then release them all with one store. f is called as f(T&). Returns count visited.
  template <typename F>
  std::size_t consume_n(F&& f, std::size_t max) {
    const std::size_t h = head_.load(std::memory_order_relaxed);
    const std::size_t k = std::min(max, available(h, max));
    for (std::size_t i = 0; i < k; ++i) {
      T* p = slot(h + i);
      f(*p);
      p->~T();
    }
    if (k != 0) head_.store(h + k, std::memory_order_release);
    return k;
  }

  // ---- zero-copy single element: peek at the oldest element, then pop_front().
  T* front() noexcept {
    const std::size_t h = head_.load(std::memory_order_relaxed);
    return empty(h) ? nullptr : slot(h);
  }
  void pop_front() noexcept {
    const std::size_t h = head_.load(std::memory_order_relaxed);
    slot(h)->~T();
    head_.store(h + 1, std::memory_order_release);
  }

  // ---------------------------------------------------------------- observers
  static constexpr std::size_t capacity() noexcept { return Capacity; }

  // Approximate from any thread (may be stale by the time you look at it).
  std::size_t size_approx() const noexcept {
    const std::size_t h = head_.load(std::memory_order_acquire);
    const std::size_t t = tail_.load(std::memory_order_acquire);
    return t - h;
  }
  bool empty_approx() const noexcept { return size_approx() == 0; }

  // Distance in bytes between the consumer-written and producer-written index.
  // < 64 means they share a cache line (false sharing). Used by the benchmark.
  std::ptrdiff_t index_distance_bytes() const noexcept {
    return reinterpret_cast<const char*>(&tail_) - reinterpret_cast<const char*>(&head_);
  }

 private:
  // Producer side: is the queue full given our (possibly cached) view of head?
  bool full(std::size_t t) noexcept {
    if constexpr (kCached) {
      if (t - head_cache_ < Capacity) return false;                 // fast path: no shared read
      head_cache_ = head_.load(std::memory_order_acquire);          // slow path: refresh
      return t - head_cache_ >= Capacity;
    } else {
      // ACQUIRE pairs with the consumer's release store of head_.
      return t - head_.load(std::memory_order_acquire) >= Capacity;
    }
  }

  // Consumer side: is the queue empty given our (possibly cached) view of tail?
  bool empty(std::size_t h) noexcept {
    if constexpr (kCached) {
      if (h != tail_cache_) return false;
      tail_cache_ = tail_.load(std::memory_order_acquire);
      return h == tail_cache_;
    } else {
      // ACQUIRE pairs with the producer's release store of tail_.
      return h == tail_.load(std::memory_order_acquire);
    }
  }

  // Free slots as seen by the producer; refreshes the cached head only if the cached
  // view cannot satisfy `want`.
  std::size_t free_slots(std::size_t t, std::size_t want) noexcept {
    if constexpr (kCached) {
      std::size_t f = Capacity - (t - head_cache_);
      if (f < want) {
        head_cache_ = head_.load(std::memory_order_acquire);
        f = Capacity - (t - head_cache_);
      }
      return f;
    } else {
      return Capacity - (t - head_.load(std::memory_order_acquire));
    }
  }
  // Elements available to the consumer; same refresh policy.
  std::size_t available(std::size_t h, std::size_t want) noexcept {
    if constexpr (kCached) {
      std::size_t a = tail_cache_ - h;
      if (a < want) {
        tail_cache_ = tail_.load(std::memory_order_acquire);
        a = tail_cache_ - h;
      }
      return a;
    } else {
      return tail_.load(std::memory_order_acquire) - h;
    }
  }

  std::byte* slot_storage(std::size_t i) noexcept { return &storage_[(i & kMask) * sizeof(T)]; }
  T* slot(std::size_t i) noexcept {
    return std::launder(reinterpret_cast<T*>(slot_storage(i)));
  }

  // ---- consumer-owned cache line: head_ (+ consumer's private copy of tail) ----
  alignas(kCacheLine) std::atomic<std::size_t> head_{0};
  std::size_t tail_cache_{0};
  // ---- producer-owned cache line: tail_ (+ producer's private copy of head) ----
  alignas(kProducerAlign) std::atomic<std::size_t> tail_{0};
  std::size_t head_cache_{0};
  // ---- data: starts on its own line so index traffic never invalidates slot 0 ----
  alignas(kCacheLine > alignof(T) ? kCacheLine : alignof(T)) std::byte storage_[sizeof(T) * Capacity];
};

}  // namespace spsc
