// SPDX-License-Identifier: MIT
// byte_ring.hpp — SPSC ring for VARIABLE-LENGTH messages (the design used by Aeron,
// the LMAX Disruptor's byte variants, Linux's kfifo records, etc.).
//
// SpscQueue<T> stores fixed-size slots: a 16-byte message in a 1 KiB slot wastes 98 %.
// ByteRing packs records back to back:
//
//     | len:u32 | type:i32 | payload ... | pad to 8 |  next record ...
//       8-byte header                      records are 8-byte aligned
//
// Producer:  p = try_claim(len, type)  ->  write payload IN PLACE  ->  commit()
// Consumer:  poll(handler)             ->  handler(type, ptr, len) reads IN PLACE (zero-copy)
//
// * Records never straddle the end of the buffer. If one does not fit in the tail
//   fragment, a PADDING record (type -1) fills the fragment and the real record starts at
//   offset 0. Padding and the record behind it are published together by ONE release store,
//   so the consumer never sees padding on its own.
// * Indices are free-running byte counters (like SpscQueue). Same two release/acquire pairs:
//     producer: write header+payload --release tail-->  consumer: acquire tail, read records
//     consumer: read records         --release head-->  producer: acquire head, reuse bytes
//   No per-record "ready" flag is needed: everything below `tail` is complete.
// * poll() drains everything currently visible and releases it with ONE store to head, so
//   batching comes for free and the consumer touches the shared line once per batch.
// * Cached opposite index (as in SpscQueue::PaddedCached) and cache-line separated indices.
//
// Limits: max_payload() = Capacity/2 - 8. That bound guarantees a maximal record always fits
// in an EMPTY ring even in the worst wrap case (padding + record < Capacity).
// The payload pointer is 8-byte aligned. A throwing poll() handler leaves the record
// unconsumed (it will be delivered again).

#pragma once

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <type_traits>

#include "spsc/spsc_queue.hpp"  // kCacheLine

namespace spsc {

template <std::size_t Capacity>
class ByteRing {
  static_assert(Capacity >= 64 && (Capacity & (Capacity - 1)) == 0,
                "Capacity (bytes) must be a power of two >= 64");
  static_assert(std::atomic<std::size_t>::is_always_lock_free, "needs lock-free size_t atomics");

  static constexpr std::size_t kHeader = 8;
  static constexpr std::size_t kAlign = 8;
  static constexpr std::size_t kMask = Capacity - 1;
  // Every position is a multiple of kAlign (counters start at 0 and only advance by whole records,
  // which are aligned, or by the aligned tail fragment), so the ring offset is too. Masking the low
  // bits changes nothing at run time but lets the compiler PROVE an 8-byte header at `off` stays inside
  // the buffer (without it GCC on some targets emits a false -Warray-bounds in memcpy).
  static constexpr std::size_t kSlotMask = kMask & ~(kAlign - 1);
  static constexpr std::int32_t kPadding = -1;

  static constexpr std::size_t align_up(std::size_t n) noexcept { return (n + kAlign - 1) & ~(kAlign - 1); }

 public:
  static constexpr std::size_t capacity_bytes() noexcept { return Capacity; }
  static constexpr std::size_t max_payload() noexcept { return Capacity / 2 - kHeader; }
  // Bytes a message of `len` payload bytes occupies in the ring (header + alignment).
  static constexpr std::size_t record_size(std::size_t len) noexcept { return align_up(kHeader + len); }

  ByteRing() = default;
  ByteRing(const ByteRing&) = delete;
  ByteRing& operator=(const ByteRing&) = delete;

  // ---------------------------------------------------------------- producer
  // Reserves `len` payload bytes. Returns a pointer to write the payload into, or nullptr
  // if there is not enough room right now. `type` must be > 0. Exactly one commit() must
  // follow every non-null claim before the next claim. Contract: len <= max_payload().
  [[nodiscard]] void* try_claim(std::size_t len, std::int32_t type = 1) noexcept {
    assert(type > 0 && len <= max_payload());
    if (len > max_payload()) return nullptr;
    const std::size_t rec = record_size(len);
    std::size_t t = tail_.load(std::memory_order_relaxed);  // sole writer
    assert((t & (kAlign - 1)) == 0);
    std::size_t off = t & kSlotMask;
    const std::size_t to_end = Capacity - off;
    const bool wrap = rec > to_end;
    const std::size_t need = wrap ? to_end + rec : rec;
    if (!has_room(t, need)) return nullptr;
    if (wrap) {  // fill the tail fragment with a padding record, restart at 0
      write_header(off, static_cast<std::uint32_t>(to_end - kHeader), kPadding);
      t += to_end;
      off = 0;
    }
    write_header(off, static_cast<std::uint32_t>(len), type);
    pending_tail_ = t + rec;
    return &buf_[off + kHeader];
  }

  // Publishes the last claimed record (and any padding in front of it) to the consumer.
  void commit() noexcept { tail_.store(pending_tail_, std::memory_order_release); }

  // Convenience: copy `len` bytes in. Returns false if full.
  [[nodiscard]] bool try_write(const void* data, std::size_t len, std::int32_t type = 1) noexcept {
    void* p = try_claim(len, type);
    if (!p) return false;
    if (len) std::memcpy(p, data, len);
    commit();
    return true;
  }

  // ---------------------------------------------------------------- consumer
  // Delivers up to max_msgs records to handler(type, const void* data, size_t len), in place
  // (the pointer is valid only during the call), then releases all of them with one store.
  // Returns the number of messages delivered.
  // Semantics: poll() delivers what was visible when it started (it refreshes the shared tail
  // only once its cached view is exhausted), so it may return fewer than max_msgs even though
  // more has been committed since; the next call picks those up. Refreshing again at the end of
  // every drain would cost a second shared load per call for no throughput gain.
  template <typename Handler>
  std::size_t poll(Handler&& handler,
                   std::size_t max_msgs = std::numeric_limits<std::size_t>::max()) {
    const std::size_t start = head_.load(std::memory_order_relaxed);  // sole writer
    std::size_t h = start;
    std::size_t avail = tail_cache_ - h;
    if (avail == 0) {  // cached view exhausted: refresh once
      tail_cache_ = tail_.load(std::memory_order_acquire);
      avail = tail_cache_ - h;
    }
    const std::size_t end = h + avail;
    std::size_t count = 0;
    while (h < end && count < max_msgs) {
      assert((h & (kAlign - 1)) == 0);
      const std::size_t off = h & kSlotMask;
      std::uint32_t len;
      std::int32_t type;
      read_header(off, len, type);
      const std::size_t rec = align_up(kHeader + len);
      if (type != kPadding) {
        handler(type, static_cast<const void*>(&buf_[off + kHeader]), static_cast<std::size_t>(len));
        ++count;
      }
      h += rec;
      // (if the handler throws, head_ is not advanced: this record is redelivered)
    }
    if (h != start) head_.store(h, std::memory_order_release);
    return count;
  }

  // ---------------------------------------------------------------- observers
  // Approximate bytes in flight (any thread; may be stale).
  std::size_t used_bytes_approx() const noexcept {
    return tail_.load(std::memory_order_acquire) - head_.load(std::memory_order_acquire);
  }

 private:
  bool has_room(std::size_t t, std::size_t need) noexcept {
    std::size_t free_bytes = Capacity - (t - head_cache_);
    if (free_bytes < need) {
      head_cache_ = head_.load(std::memory_order_acquire);
      free_bytes = Capacity - (t - head_cache_);
    }
    return free_bytes >= need;
  }
  void write_header(std::size_t off, std::uint32_t len, std::int32_t type) noexcept {
    std::memcpy(&buf_[off], &len, sizeof len);
    std::memcpy(&buf_[off + 4], &type, sizeof type);
  }
  void read_header(std::size_t off, std::uint32_t& len, std::int32_t& type) const noexcept {
    std::memcpy(&len, &buf_[off], sizeof len);
    std::memcpy(&type, &buf_[off + 4], sizeof type);
  }

  // consumer-owned line
  alignas(kCacheLine) std::atomic<std::size_t> head_{0};
  std::size_t tail_cache_{0};
  // producer-owned line
  alignas(kCacheLine) std::atomic<std::size_t> tail_{0};
  std::size_t head_cache_{0};
  std::size_t pending_tail_{0};
  // data
  alignas(kCacheLine) unsigned char buf_[Capacity];
};

}  // namespace spsc
