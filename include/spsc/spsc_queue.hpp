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
#include <new>
#include <type_traits>
#include <utility>

namespace spsc {

// 64 B is correct for x86-64 and most ARM server cores. Apple silicon uses 128 B
// lines and some Intel parts prefetch line *pairs*; bump to 128 there.
// (std::hardware_destructive_interference_size is deliberately avoided: it is ABI
// unstable and GCC warns about using it in headers.)
inline constexpr std::size_t kCacheLine = 64;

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
