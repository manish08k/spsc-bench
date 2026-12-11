// SPDX-License-Identifier: MIT
// codegen_probe.cpp — non-inlined entry points so we can read exactly which instructions the
// queues' hot paths compile to on each architecture (see scripts/check_codegen.sh).
#include "spsc/byte_ring.hpp"
#include "spsc/mpmc_queue.hpp"
#include "spsc/spsc_queue.hpp"

using Q = spsc::SpscQueue<unsigned long, 1024, spsc::Layout::PaddedCached>;
using R = spsc::ByteRing<4096>;
using M = spsc::MpmcQueue<unsigned long, 1024>;

extern "C" {
bool probe_spsc_push(Q* q, unsigned long v) { return q->try_push(v); }
bool probe_spsc_pop(Q* q, unsigned long* out) { return q->try_pop(*out); }
bool probe_ring_write(R* r, const void* d, unsigned long n) { return r->try_write(d, n, 1); }
unsigned long probe_ring_poll(R* r) {
  unsigned long bytes = 0;
  r->poll([&](int, const void*, unsigned long len) { bytes += len; });
  return bytes;
}
bool probe_mpmc_push(M* q, unsigned long v) { return q->try_push(v); }
bool probe_mpmc_pop(M* q, unsigned long* out) { return q->try_pop(*out); }
}
