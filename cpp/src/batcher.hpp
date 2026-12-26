#pragma once

// Batching with the same semantics as the Go batch processor (send_batch_size, timeout,
// send_batch_max_size), done on raw protobuf bytes: concatenating serialized resource entries is a
// valid export request, so a batch is built with memcpy and never re-encoded. Only when a batch
// must be cut inside a resource entry (send_batch_max_size) are the wrappers around the cut rebuilt.

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "buffer_pool.hpp"
#include "otlp.hpp"

namespace otl {

struct BatchConfig {
  uint64_t send_batch_size = 8192;
  uint64_t send_batch_max_size = 0;  // 0 = no upper bound
  int64_t timeout_ns = 200'000'000;
  // Upper bound on a batch's encoded size, 0 = none. gRPC servers refuse messages over 4 MiB by
  // default, so the gRPC exporter sets this (a byte "sizer", as in the Go exporterhelper).
  size_t max_bytes = 0;
};

// Client metadata: request headers with lower-cased names (include_metadata, metadata_keys).
using Metadata = std::vector<std::pair<std::string, std::string>>;

struct Batch {
  Signal signal = Signal::Traces;
  std::vector<uint8_t> body;  // a complete Export*ServiceRequest
  uint64_t items = 0;
  std::shared_ptr<const Metadata> meta;  // set when the pipeline partitions by metadata_keys
};

// Not thread-safe: each HTTP worker thread owns one batcher per signal.
class Batcher {
 public:
  using Emit = std::function<void(Batch&&)>;

  // `budget` tracks bytes held by the whole pipeline; the batcher adds what it buffers.
  Batcher(Signal s, BatchConfig cfg, Emit emit, std::atomic<int64_t>* budget);

  // Appends the resource entries of a validated request; `data` is the buffer it was parsed from.
  // `prepaid` bytes were already added to the budget by the caller (an admission reservation); the
  // batcher only accounts the difference, so the budget never overshoots while a request is added.
  void add(const uint8_t* data, const ParsedRequest& req, int64_t now_ns, int64_t prepaid = 0);
  void tick(int64_t now_ns);  // emits pending data once the oldest item has waited `timeout`
  void flush();               // emits everything pending

  // Batch bodies come from (and the batcher's leftovers go back to) this pool, if set.
  void set_pool(BufferPool* pool, bool prefer_reuse = false) { pool_ = pool; prefer_reuse_ = prefer_reuse; }

  uint64_t pending_items() const { return items_; }
  size_t pending_bytes() const { return buf_.size(); }

 private:
  struct Entry {
    size_t offset;
    size_t size;
    uint64_t items;
  };
  void drain(bool all);
  void emit_exactly(uint64_t n);
  uint64_t items_within(size_t bytes) const;  // how many leading items fit in `bytes`
  std::vector<uint8_t> fresh(size_t want) {
    if (pool_ != nullptr) {
      const bool busy = prefer_reuse_ && want >= 1u << 20 && budget_ &&
                        budget_->load(std::memory_order_relaxed) / 2 >= static_cast<int64_t>(want);
      return pool_->take(want, busy);
    }
    std::vector<uint8_t> v;
    v.reserve(want);
    return v;
  }
  void recycle(std::vector<uint8_t>&& v) {
    if (pool_ != nullptr) pool_->give(std::move(v));
  }
  void account(int64_t delta) {
    if (budget_ != nullptr && delta != 0) budget_->fetch_add(delta, std::memory_order_relaxed);
  }

  Signal signal_;
  BatchConfig cfg_;
  Emit emit_;
  std::atomic<int64_t>* budget_;
  std::vector<uint8_t> buf_;
  std::vector<Entry> entries_;
  uint64_t items_ = 0;
  int64_t first_ns_ = 0;
  size_t size_hint_ = 0;
  BufferPool* pool_ = nullptr;
  bool prefer_reuse_ = false;
};

}  // namespace otl
