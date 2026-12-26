#pragma once

// A pool of large byte buffers for batch bodies. Batches are filled on HTTP worker threads and freed
// on exporter threads; going through malloc for every one leaves the allocator's per-CPU caches
// holding dirty pages long after the batch is gone (the process footprint stays at the high-water
// mark). Reusing the buffers keeps the footprint close to the bytes actually in flight.
//
// Group buffers by capacity so they fit the next request of a similar size.
// trim() frees what sat idle since the previous trim (the low-water mark), so the pool shrinks back
// once a burst is over. Thread-safe; the critical sections are a few pointer moves.

#include <cstddef>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <vector>

namespace otl {

class BufferPool {
 public:
  explicit BufferPool(size_t max_retained = 64u << 20) : max_(max_retained) {}

  void set_max_retained(size_t bytes);
  // An empty buffer with capacity >= want (powers of two from 64 KiB, then 1 MiB steps).
  std::vector<uint8_t> take(size_t want, bool wait_for_reuse = false);
  // Returns a buffer to the pool (or frees it if it is small or the pool is full).
  void give(std::vector<uint8_t>&& buf);
  // Frees the buffers that stayed in the pool for the whole interval since the last call. Returns
  // the bytes freed.
  size_t trim();
  size_t retained_bytes() const;

  static size_t size_class(size_t want);

 private:
  static constexpr size_t kMinPooled = 64 * 1024;
  mutable std::mutex mu_;
  std::condition_variable returned_;
  std::vector<std::vector<uint8_t>> free_;
  size_t bytes_ = 0;  // capacity held in free_
  size_t low_ = 0;    // the smallest bytes_ since the last trim
  size_t max_;
};

}  // namespace otl
