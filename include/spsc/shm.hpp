// SPDX-License-Identifier: MIT
// shm.hpp — put an SpscQueue / ByteRing in POSIX shared memory for inter-PROCESS messaging.
//
// This works because the queues are position-independent: only indices, atomics and inline
// storage, no pointers and no heap. Requirements (enforced with static_asserts where possible):
//   * std::atomic<size_t> is always lock-free (a lock-based atomic would use a process-local
//     lock and silently break across processes);
//   * element type trivially copyable + trivially destructible (no vtables, no heap pointers);
//   * both processes are built from the SAME source/compiler/flags (identical object layout).
//
// Usage:
//     // process A                                          // process B
//     auto r = ShmRegion::create("/my_q", sizeof(Q));       auto r = ShmRegion::open("/my_q", sizeof(Q));
//     Q* q = construct_in_shm<Q>(r);                        Q* q = attach_in_shm<Q>(r);
//
// The creator owns the name and unlinks it on destruction. Names must start with '/'
// (macOS additionally limits them to 31 characters). Not for untrusted peers: the queue's
// indices are trusted by both sides.

#pragma once

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstring>
#include <new>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>

namespace spsc {

class ShmRegion {
 public:
  ShmRegion() = default;
  ShmRegion(const ShmRegion&) = delete;
  ShmRegion& operator=(const ShmRegion&) = delete;
  ShmRegion(ShmRegion&& o) noexcept { swap(o); }
  ShmRegion& operator=(ShmRegion&& o) noexcept {
    if (this != &o) { reset(); swap(o); }
    return *this;
  }
  ~ShmRegion() { reset(); }

  // Creates a fresh region (replacing any stale one with the same name) of `bytes` bytes,
  // zero-filled by the OS. This process owns the name and unlinks it on destruction.
  static ShmRegion create(const std::string& name, std::size_t bytes) {
    ::shm_unlink(name.c_str());  // clear a leftover from a crashed run; ignore errors
    int fd = ::shm_open(name.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
    if (fd < 0) throw_errno("shm_open(create) " + name);
    if (::ftruncate(fd, static_cast<off_t>(bytes)) != 0) {
      int e = errno;
      ::close(fd);
      ::shm_unlink(name.c_str());
      errno = e;
      throw_errno("ftruncate " + name);
    }
    ShmRegion r;
    r.map(fd, bytes, name, /*owner=*/true);
    return r;
  }

  // Attaches to an existing region; it must be at least `bytes` long.
  static ShmRegion open(const std::string& name, std::size_t bytes) {
    int fd = ::shm_open(name.c_str(), O_RDWR, 0);
    if (fd < 0) throw_errno("shm_open(open) " + name);
    struct stat st;
    if (::fstat(fd, &st) != 0 || static_cast<std::size_t>(st.st_size) < bytes) {
      ::close(fd);
      throw std::runtime_error("shm region " + name + " is smaller than expected");
    }
    ShmRegion r;
    r.map(fd, bytes, name, /*owner=*/false);
    return r;
  }

  void* data() const noexcept { return base_; }
  std::size_t size() const noexcept { return size_; }
  bool valid() const noexcept { return base_ != nullptr; }

 private:
  static void throw_errno(const std::string& what) {
    throw std::runtime_error(what + ": " + std::strerror(errno));
  }
  void map(int fd, std::size_t bytes, const std::string& name, bool owner) {
    void* p = ::mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    const int e = errno;
    ::close(fd);  // the mapping keeps the object alive
    if (p == MAP_FAILED) {
      if (owner) ::shm_unlink(name.c_str());
      errno = e;
      throw_errno("mmap " + name);
    }
    base_ = p;
    size_ = bytes;
    name_ = name;
    owner_ = owner;
  }
  void reset() noexcept {
    if (base_) ::munmap(base_, size_);
    if (owner_) ::shm_unlink(name_.c_str());
    base_ = nullptr;
    size_ = 0;
    owner_ = false;
  }
  void swap(ShmRegion& o) noexcept {
    std::swap(base_, o.base_);
    std::swap(size_, o.size_);
    std::swap(name_, o.name_);
    std::swap(owner_, o.owner_);
  }

  void* base_ = nullptr;
  std::size_t size_ = 0;
  std::string name_;
  bool owner_ = false;
};

namespace detail {
template <typename T>
struct is_shm_safe_element
    : std::bool_constant<std::is_trivially_copyable_v<T> && std::is_trivially_destructible_v<T>> {};

template <typename Q, typename = void>
struct queue_elements_shm_safe : std::true_type {};  // e.g. ByteRing (raw bytes)
template <typename Q>
struct queue_elements_shm_safe<Q, std::void_t<typename Q::value_type>>
    : is_shm_safe_element<typename Q::value_type> {};
}  // namespace detail

// Constructs a queue at the start of the region (the mapping is page-aligned, which satisfies
// the cache-line alignment of the queues). The region must be at least sizeof(Q).
template <typename Q>
Q* construct_in_shm(ShmRegion& r) {
  static_assert(detail::queue_elements_shm_safe<Q>::value,
                "shared-memory queues need trivially copyable + destructible elements");
  static_assert(std::atomic<std::size_t>::is_always_lock_free,
                "atomics must be lock-free to work across processes");
  if (r.size() < sizeof(Q)) throw std::runtime_error("shm region too small for queue");
  return ::new (r.data()) Q();
}

// Attaches to a queue another process constructed in the region.
template <typename Q>
Q* attach_in_shm(ShmRegion& r) {
  static_assert(detail::queue_elements_shm_safe<Q>::value,
                "shared-memory queues need trivially copyable + destructible elements");
  if (r.size() < sizeof(Q)) throw std::runtime_error("shm region too small for queue");
  return std::launder(reinterpret_cast<Q*>(r.data()));
}

}  // namespace spsc
