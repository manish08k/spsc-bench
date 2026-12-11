// SPDX-License-Identifier: MIT
// queues.hpp — baselines with the same try_push / try_pop interface as spsc::SpscQueue.
#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <mutex>
#include <utility>
#include <vector>

#include "spsc/mpsc_fanin.hpp"
#include "spsc/spsc_queue.hpp"

#if __has_include(<concurrentqueue.h>)
#include <concurrentqueue.h>
#define BENCH_HAVE_MOODYCAMEL 1
#elif __has_include(<moodycamel/concurrentqueue.h>)
#include <moodycamel/concurrentqueue.h>
#define BENCH_HAVE_MOODYCAMEL 1
#else
#define BENCH_HAVE_MOODYCAMEL 0
#endif

#if __has_include(<boost/lockfree/spsc_queue.hpp>)
#include <boost/lockfree/spsc_queue.hpp>
#define BENCH_HAVE_BOOST 1
#else
#define BENCH_HAVE_BOOST 0
#endif

// Bounded ring buffer guarded by std::mutex. Same capacity/semantics as the lock-free
// queue and non-blocking try_* calls, so callers spin identically — the *only*
// difference is the lock. (A condition_variable version would sleep/wake via futex
// and has far worse latency; this is the most favourable mutex baseline.)
template <typename T, std::size_t Capacity>
class MutexQueue {
  static_assert((Capacity & (Capacity - 1)) == 0, "power of two");

 public:
  using value_type = T;
  MutexQueue() : buf_(Capacity) {}

  bool try_push(const T& v) {
    std::lock_guard<std::mutex> g(m_);
    if (count_ == Capacity) return false;
    buf_[(head_ + count_) & (Capacity - 1)] = v;
    ++count_;
    return true;
  }
  bool try_pop(T& out) {
    std::lock_guard<std::mutex> g(m_);
    if (count_ == 0) return false;
    out = std::move(buf_[head_]);
    head_ = (head_ + 1) & (Capacity - 1);
    --count_;
    return true;
  }

 private:
  alignas(spsc::kCacheLine) std::mutex m_;
  std::vector<T> buf_;
  std::size_t head_ = 0, count_ = 0;
};

#if BENCH_HAVE_BOOST
template <typename T, std::size_t Capacity>
class BoostQueue {
 public:
  using value_type = T;
  bool try_push(const T& v) { return q_.push(v); }
  bool try_pop(T& out) { return q_.pop(out); }

 private:
  boost::lockfree::spsc_queue<T, boost::lockfree::capacity<Capacity>> q_;
};
#endif

#if BENCH_HAVE_MOODYCAMEL
// moodycamel::ConcurrentQueue (Cameron Desrochers): the popular unbounded MPMC queue.
// Differences to be aware of when reading the numbers: it is UNBOUNDED (try_push never
// fails, there is no back-pressure), uses per-producer sub-queues (so no global FIFO,
// only per-producer order) and implicit producer tokens here (its explicit-token API is faster).
template <typename T, std::size_t Capacity>
class MoodycamelQueue {
 public:
  using value_type = T;
  MoodycamelQueue() : q_(Capacity) {}
  bool try_push(const T& v) { return q_.enqueue(v); }
  bool try_pop(T& out) { return q_.try_dequeue(out); }

 private:
  moodycamel::ConcurrentQueue<T> q_;
};
#endif

// FanInMpsc behind the plain try_push/try_pop interface the benchmark expects. Each producer
// thread registers itself on its first push (implicit registration, like moodycamel's implicit
// tokens). The cache is keyed by a unique per-queue id, NOT by address, so a new queue that happens
// to reuse a freed queue's address can never pick up a stale handle. Not for threads that push
// to several FanInAdapters alternately (they would re-register each time): use FanInMpsc's explicit
// register_producer() handle in real code. Single consumer only. NOTE the capacity difference: every
// producer gets its own ring of `Capacity` items (the other queues share one ring of `Capacity`).
template <typename T, std::size_t Capacity, std::size_t MaxProducers = 16>
class FanInAdapter {
  using Q = spsc::FanInMpsc<T, MaxProducers, Capacity>;

 public:
  using value_type = T;
  FanInAdapter() : id_(next_id().fetch_add(1, std::memory_order_relaxed) + 1) {}

  bool try_push(const T& v) {
    thread_local Cache cache;
    if (cache.owner_id != id_) {
      cache.handle = q_.register_producer();
      if (!cache.handle) std::abort();  // more producers than MaxProducers
      cache.owner_id = id_;
    }
    return cache.handle.try_push(v);
  }
  bool try_pop(T& out) { return q_.try_pop(out); }

 private:
  struct Cache {
    std::uint64_t owner_id = 0;
    typename Q::Producer handle;
  };
  static std::atomic<std::uint64_t>& next_id() {
    static std::atomic<std::uint64_t> n{0};
    return n;
  }
  Q q_;
  std::uint64_t id_;
};
