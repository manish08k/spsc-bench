// SPDX-License-Identifier: MIT
// blocking_spsc.hpp — hybrid wait strategy on top of any SPSC queue.
//
// Spinning gives the lowest latency but burns a core even when idle. This wrapper gives
// the consumer a three-stage wait:   spin (cpu_relax)  ->  yield  ->  sleep on a condvar.
// The raw queue stays untouched; only code that goes through BlockingSpsc pays for it.
//
// Sleep/wake protocol (an "eventcount"; avoids the lost-wakeup race):
//   consumer: lock; sleeping=true; FENCE(seq_cst); re-check queue; if empty -> cv.wait (atomically unlocks)
//   producer: push (release); FENCE(seq_cst); if (sleeping) { lock; notify }
// The two seq_cst fences form a Dekker pattern: either the consumer's re-check sees the new
// element, or the producer sees sleeping==true. The producer's notify takes the same mutex the
// consumer holds between its re-check and cv.wait, so the notify cannot slip into that gap.
//
// Cost: one seq_cst fence per push() (mfence / lock-or on x86), paid only on this path.
// Only the *consumer* blocks. If the queue is full, push() spins then yields (it never sleeps).
// close() lets the consumer drain what is left and then see pop() == false.

#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <thread>
#include <utility>

#if defined(__x86_64__) || defined(__i386__)
#include <immintrin.h>
#endif

namespace spsc {

namespace detail {
inline void cpu_relax() noexcept {
#if defined(__x86_64__) || defined(__i386__)
  _mm_pause();
#elif defined(__aarch64__)
  asm volatile("yield" ::: "memory");
#else
  std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
}
}  // namespace detail

template <typename Queue>
class BlockingSpsc {
 public:
  using value_type = typename Queue::value_type;

  explicit BlockingSpsc(int spin_iters = 2000, int yield_iters = 20)
      : spin_(spin_iters), yields_(yield_iters) {}

  // ---------------- producer thread only
  template <typename U>
  bool try_push(U&& v) {
    if (!q_.try_push(std::forward<U>(v))) return false;
    notify();
    return true;
  }
  template <typename U>
  void push(U&& v) {  // waits (spin, then yield) while full
    int n = 0;
    while (!q_.try_emplace(std::forward<U>(v))) {  // a failed emplace does not consume v
      if (++n < spin_) detail::cpu_relax(); else std::this_thread::yield();
    }
    notify();
  }

  // ---------------- consumer thread only
  bool try_pop(value_type& out) { return q_.try_pop(out); }

  // Blocks until an element arrives (true) or the queue is closed and drained (false).
  bool pop(value_type& out) {
    for (int i = 0; i < spin_; ++i) {
      if (q_.try_pop(out)) return true;
      detail::cpu_relax();
    }
    for (int i = 0; i < yields_; ++i) {
      if (q_.try_pop(out)) return true;
      std::this_thread::yield();
    }
    std::unique_lock<std::mutex> lk(m_);
    bool got = false;
    for (;;) {
      sleeping_.store(true, std::memory_order_relaxed);
      std::atomic_thread_fence(std::memory_order_seq_cst);
      if (q_.try_pop(out)) { got = true; break; }
      if (closed_.load(std::memory_order_acquire)) { got = q_.try_pop(out); break; }
      sleeps_.fetch_add(1, std::memory_order_relaxed);
      cv_.wait(lk);  // spurious wakeups just loop and re-check
    }
    sleeping_.store(false, std::memory_order_relaxed);
    return got;
  }

  // ---------------- any thread
  void close() {
    closed_.store(true, std::memory_order_release);
    std::lock_guard<std::mutex> g(m_);
    cv_.notify_all();
  }
  // How many times the consumer actually went to sleep (diagnostics / tests).
  std::uint64_t sleep_count() const noexcept { return sleeps_.load(std::memory_order_relaxed); }

  Queue& raw() noexcept { return q_; }

 private:
  void notify() {
    std::atomic_thread_fence(std::memory_order_seq_cst);
    if (sleeping_.load(std::memory_order_relaxed)) {
      std::lock_guard<std::mutex> g(m_);
      cv_.notify_one();
    }
  }

  Queue q_;
  std::mutex m_;
  std::condition_variable cv_;
  std::atomic<bool> sleeping_{false};
  std::atomic<bool> closed_{false};
  std::atomic<std::uint64_t> sleeps_{0};
  int spin_, yields_;
};

}  // namespace spsc
