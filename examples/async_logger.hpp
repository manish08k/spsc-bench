// SPDX-License-Identifier: MIT
// async_logger.hpp — a low-latency asynchronous logger built from the library's parts.
//
//   thread A -> [ ByteRing ] -.
//   thread B -> [ ByteRing ] -+--> ONE backend thread --> sink (file, socket, ...)
//   thread C -> [ ByteRing ] -'
//
// This is the design used by high-performance C++ loggers (e.g. Quill): the logging thread never takes a
// lock, never makes a syscall and never waits for I/O. It formats the message into a small stack buffer,
// CLAIMS exactly the bytes it needs in its own wait-free SPSC ring, copies, and COMMITS. A single backend
// thread drains every ring and does the slow work (formatting lines, writing files).
//
//   * One ByteRing per producer thread, created on the thread's first log() call (a variable-length
//     record ring, so a 10-byte message costs ~20 bytes of ring, not a fixed 1 KiB slot).
//   * Per-thread order is preserved; ACROSS threads only the timestamp in each record orders events.
//   * Overflow policy (per logger): Drop (default) counts the message as dropped and returns immediately,
//     so logging can never stall the application; Block spins/yields until the backend makes room.
//     The backend reports drops to the sink as a Warn record and dropped() gives the exact total.
//   * Idle backend: spin briefly, yield, then sleep 100 us. That trades up to ~100 us of extra latency
//     for a near-idle CPU when nobody logs; there is no notification on the hot path (no fence, no futex).
//
// Contract / limits (read these):
//   * shutdown() (also the destructor) drains and joins the backend. All logging threads must be finished
//     (e.g. joined) before it is called; logging concurrently with or after shutdown is a bug.
//   * The sink runs on the backend thread only and must not throw.
//   * At most MaxThreads distinct threads can log through one logger; further threads' messages are counted
//     in dropped(). A thread that alternates between several loggers of the same type re-registers on each
//     switch and burns slots: keep a thread on one logger.
//   * Messages are formatted with vsnprintf into a 1 KiB buffer and truncated to max_message_bytes().
//   * Slots (rings) are kept until the logger is destroyed, even if their thread exits.

#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdarg>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

#include "spsc/byte_ring.hpp"

#if defined(__GNUC__) || defined(__clang__)
#define SPSC_LOG_PRINTF(fmt_idx, first_arg) __attribute__((format(printf, fmt_idx, first_arg)))
#else
#define SPSC_LOG_PRINTF(fmt_idx, first_arg)
#endif

namespace spsc::example {

enum class Level : int { Debug = 1, Info = 2, Warn = 3, Error = 4 };  // ByteRing record types must be > 0

inline const char* to_string(Level l) noexcept {
  switch (l) {
    case Level::Debug: return "DEBUG";
    case Level::Info:  return "INFO";
    case Level::Warn:  return "WARN";
    case Level::Error: return "ERROR";
  }
  return "?";
}

enum class Overflow { Drop, Block };

template <std::size_t RingBytes = (1u << 16), std::size_t MaxThreads = 64>
class AsyncLogger {
  using Ring = spsc::ByteRing<RingBytes>;
  static constexpr std::size_t kHeader = sizeof(std::uint64_t) + sizeof(std::uint32_t);  // ts_ns + thread idx
  static constexpr std::size_t kFormatBuffer = 1024;

 public:
  using Sink = std::function<void(std::uint64_t ts_ns, Level level, std::uint32_t thread_idx, std::string_view msg)>;

  // Longest message that is delivered intact (longer ones are truncated to this many bytes).
  static constexpr std::size_t max_message_bytes() noexcept {
    return std::min(kFormatBuffer - 1, Ring::max_payload() - kHeader);
  }

  explicit AsyncLogger(Sink sink, Overflow overflow = Overflow::Drop)
      : sink_(std::move(sink)), overflow_(overflow), id_(next_id().fetch_add(1, std::memory_order_relaxed) + 1) {
    backend_ = std::thread([this] { run(); });
  }
  ~AsyncLogger() {
    shutdown();
    for (auto& s : slots_) delete s.load(std::memory_order_relaxed);
  }
  AsyncLogger(const AsyncLogger&) = delete;
  AsyncLogger& operator=(const AsyncLogger&) = delete;

  // printf-style logging. Never blocks the caller in Drop mode.
  void log(Level lvl, const char* fmt, ...) SPSC_LOG_PRINTF(3, 4) {
    char buf[kFormatBuffer];
    std::va_list ap;
    va_start(ap, fmt);
    const int n = std::vsnprintf(buf, sizeof buf, fmt, ap);
    va_end(ap);
    const std::size_t len = n < 0 ? 0 : std::min(static_cast<std::size_t>(n), max_message_bytes());

    Slot* s = my_slot();
    if (!s) {  // more threads than MaxThreads
      overflow_dropped_.fetch_add(1, std::memory_order_relaxed);
      return;
    }
    const std::uint64_t ts = now_ns();
    for (;;) {
      void* p = s->ring.try_claim(kHeader + len, static_cast<int>(lvl));
      if (p) {
        auto* b = static_cast<unsigned char*>(p);
        std::memcpy(b, &ts, sizeof ts);
        const std::uint32_t idx = s->index;
        std::memcpy(b + sizeof ts, &idx, sizeof idx);
        std::memcpy(b + kHeader, buf, len);
        s->ring.commit();
        return;
      }
      if (overflow_ == Overflow::Drop || stop_.load(std::memory_order_relaxed)) {
        s->dropped.fetch_add(1, std::memory_order_relaxed);
        return;
      }
      std::this_thread::yield();  // Block: wait for the backend to free space
    }
  }

  // Drains everything, stops and joins the backend. Idempotent. See the contract at the top.
  void shutdown() {
    if (stopped_.exchange(true)) return;
    stop_.store(true, std::memory_order_release);
    if (backend_.joinable()) backend_.join();
  }

  // Exact number of messages that were NOT delivered (ring full in Drop mode, or no free thread slot).
  std::uint64_t dropped() const {
    std::uint64_t d = overflow_dropped_.load(std::memory_order_relaxed);
    const std::size_t n = std::min(next_slot_.load(std::memory_order_acquire), MaxThreads);
    for (std::size_t i = 0; i < n; ++i)
      if (const Slot* s = slots_[i].load(std::memory_order_acquire)) d += s->dropped.load(std::memory_order_relaxed);
    return d;
  }

 private:
  struct Slot {
    Ring ring;
    alignas(spsc::kCacheLine) std::atomic<std::uint64_t> dropped{0};  // written by the producer thread
    std::uint64_t reported = 0;                                         // backend-private
    std::uint32_t index = 0;
  };

  static std::atomic<std::uint64_t>& next_id() {
    static std::atomic<std::uint64_t> n{0};
    return n;
  }
  static std::uint64_t now_ns() {
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count());
  }

  // The calling thread's slot, registering it on first use. Keyed by this logger's unique id (not its
  // address, which a later logger could reuse), so a stale cache can never point into a dead logger.
  Slot* my_slot() {
    struct Tls {
      std::uint64_t id = 0;
      Slot* slot = nullptr;
    };
    static thread_local Tls tls;
    if (tls.id != id_) {
      tls.slot = register_slot();
      tls.id = id_;  // cached even when null: a thread that found no free slot does not retry per call
    }
    return tls.slot;
  }
  Slot* register_slot() {
    const std::size_t i = next_slot_.fetch_add(1, std::memory_order_acq_rel);
    if (i >= MaxThreads) return nullptr;
    auto* s = new Slot;
    s->index = static_cast<std::uint32_t>(i);
    slots_[i].store(s, std::memory_order_release);  // publish the fully constructed slot to the backend
    return s;
  }

  // ----------------------------------------------------------------- backend thread
  void run() {
    unsigned idle = 0;
    for (;;) {
      // Read the stop flag BEFORE draining. shutdown() sets it only after every producer has finished, so if
      // it is already set here, all their commits happen-before this load and the drain below is guaranteed
      // to see them: an empty drain then really means "done". (Checking the flag AFTER an empty drain would
      // leave a window in which a message committed just after that pass is never delivered.)
      const bool stopping = stop_.load(std::memory_order_acquire);
      if (drain_all() != 0) { idle = 0; continue; }
      if (stopping) break;
      backoff(idle++);
    }
  }
  static void backoff(unsigned idle) {
    if (idle < 200) return;                                        // spin (just re-poll)
    if (idle < 400) { std::this_thread::yield(); return; }
    std::this_thread::sleep_for(std::chrono::microseconds(100));
  }

  std::size_t drain_all() {
    const std::size_t n = std::min(next_slot_.load(std::memory_order_acquire), MaxThreads);
    std::size_t total = 0;
    for (std::size_t i = 0; i < n; ++i) {
      Slot* s = slots_[i].load(std::memory_order_acquire);
      if (!s) continue;  // slot claimed but not yet published
      total += s->ring.poll(
          [this](int type, const void* d, std::size_t len) {
            if (len < kHeader) return;
            std::uint64_t ts;
            std::uint32_t idx;
            const auto* b = static_cast<const unsigned char*>(d);
            std::memcpy(&ts, b, sizeof ts);
            std::memcpy(&idx, b + sizeof ts, sizeof idx);
            sink_(ts, static_cast<Level>(type), idx,
                  std::string_view(reinterpret_cast<const char*>(b) + kHeader, len - kHeader));
          },
          256);
      report_drops(*s);
    }
    return total;
  }
  void report_drops(Slot& s) {
    const std::uint64_t d = s.dropped.load(std::memory_order_relaxed);
    if (d == s.reported) return;
    const std::string note = "dropped " + std::to_string(d - s.reported) + " messages (ring full)";
    s.reported = d;
    sink_(now_ns(), Level::Warn, s.index, note);
  }

  Sink sink_;
  const Overflow overflow_;
  const std::uint64_t id_;
  std::atomic<Slot*> slots_[MaxThreads] = {};
  alignas(spsc::kCacheLine) std::atomic<std::size_t> next_slot_{0};
  std::atomic<std::uint64_t> overflow_dropped_{0};
  std::atomic<bool> stop_{false};
  std::atomic<bool> stopped_{false};
  std::thread backend_;
};

}  // namespace spsc::example
