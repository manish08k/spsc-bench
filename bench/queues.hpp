// queues.hpp — baselines with the same try_push / try_pop interface as spsc::SpscQueue.
#pragma once

#include <cstddef>
#include <mutex>
#include <utility>
#include <vector>

#include "spsc/spsc_queue.hpp"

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
  bool try_push(const T& v) { return q_.push(v); }
  bool try_pop(T& out) { return q_.pop(out); }

 private:
  boost::lockfree::spsc_queue<T, boost::lockfree::capacity<Capacity>> q_;
};
#endif
