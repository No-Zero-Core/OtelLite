#include "batcher.hpp"

#include <algorithm>

namespace otl {

Batcher::Batcher(Signal s, BatchConfig cfg, Emit emit, std::atomic<int64_t>* budget)
    : signal_(s), cfg_(cfg), emit_(std::move(emit)), budget_(budget) {
  if (cfg_.send_batch_size == 0) cfg_.send_batch_size = 1;
  if (cfg_.send_batch_max_size != 0 && cfg_.send_batch_max_size < cfg_.send_batch_size)
    cfg_.send_batch_max_size = cfg_.send_batch_size;
}

void Batcher::add(const uint8_t* data, const ParsedRequest& req, int64_t now_ns, int64_t prepaid) {
  if (req.resources.empty()) {
    account(-prepaid);
    return;
  }
  if (entries_.empty()) {
    first_ns_ = now_ns;
    if (buf_.capacity() == 0 && (size_hint_ != 0 || pool_ != nullptr)) buf_ = fresh(size_hint_);
  }
  const size_t before = buf_.size();
  size_t i = 0;
  while (i < req.resources.size()) {
    // Copy runs of adjacent entries with one insert (they are adjacent unless unknown top-level
    // fields sit between them).
    size_t j = i;
    size_t run_end = req.resources[i].offset + req.resources[i].size;
    while (j + 1 < req.resources.size() && req.resources[j + 1].offset == run_end) {
      ++j;
      run_end += req.resources[j].size;
    }
    for (size_t k = i; k <= j; ++k) {
      const ResourceEntry& r = req.resources[k];
      entries_.push_back({buf_.size() + (r.offset - req.resources[i].offset), r.size, r.items});
      items_ += r.items;
    }
    buf_.insert(buf_.end(), data + req.resources[i].offset, data + run_end);
    i = j + 1;
  }
  account(static_cast<int64_t>(buf_.size() - before) - prepaid);
  if (items_ >= cfg_.send_batch_size) drain(false);
}

void Batcher::tick(int64_t now_ns) {
  if (!entries_.empty() && now_ns - first_ns_ >= cfg_.timeout_ns) drain(true);
}

void Batcher::flush() {
  if (!entries_.empty()) drain(true);
}

uint64_t Batcher::items_within(size_t bytes) const {
  // Splitting copies the resource and scope wrappers into both halves, so leave some headroom.
  const size_t limit = bytes - bytes / 16;
  uint64_t n = 0;
  size_t acc = 0;
  for (const Entry& e : entries_) {
    if (acc + e.size <= limit) {
      acc += e.size;
      n += e.items;
      continue;
    }
    if (e.items > 0 && acc < limit) n += std::max<uint64_t>(1, e.items * (limit - acc) / e.size);
    break;
  }
  return std::max<uint64_t>(n, 1);
}

void Batcher::drain(bool all) {
  while (items_ > 0 && (all || items_ >= cfg_.send_batch_size ||
                        (cfg_.max_bytes != 0 && buf_.size() >= cfg_.max_bytes))) {
    uint64_t max = cfg_.send_batch_max_size;
    if (cfg_.max_bytes != 0 && buf_.size() > cfg_.max_bytes) {
      const uint64_t fit = items_within(cfg_.max_bytes);
      if (fit < items_) max = max == 0 ? fit : std::min(max, fit);
    }
    if (max == 0 || items_ <= max) {
      Batch b;
      b.signal = signal_;
      b.items = items_;
      b.body = std::move(buf_);
      size_hint_ = b.body.size();  // fresh() already rounds to the next pool class
      buf_ = {};
      entries_.clear();
      items_ = 0;
      emit_(std::move(b));
      return;
    }
    emit_exactly(max);
  }
  if (items_ == 0 && !entries_.empty()) {  // only empty resource entries left: nothing to send
    account(-static_cast<int64_t>(buf_.size()));
    buf_.clear();
    entries_.clear();
  }
}

void Batcher::emit_exactly(uint64_t n) {
  Batch b;
  b.signal = signal_;
  b.items = n;
  b.body = fresh(std::min(buf_.size(), size_hint_ != 0 ? size_hint_ : buf_.size()));
  std::vector<uint8_t> rest = fresh(buf_.size());
  std::vector<Entry> rest_entries;
  uint64_t taken = 0;
  size_t i = 0;
  for (; i < entries_.size() && taken < n; ++i) {
    const Entry& e = entries_[i];
    const uint8_t* p = buf_.data() + e.offset;
    if (taken + e.items <= n) {
      b.body.insert(b.body.end(), p, p + e.size);
      taken += e.items;
    } else {
      split_resource(signal_, p, e.size, n - taken, b.body, rest);
      rest_entries.push_back({0, rest.size(), e.items - (n - taken)});
      taken = n;
      ++i;
      break;
    }
  }
  for (; i < entries_.size(); ++i) {
    const Entry& e = entries_[i];
    rest_entries.push_back({rest.size(), e.size, e.items});
    rest.insert(rest.end(), buf_.data() + e.offset, buf_.data() + e.offset + e.size);
  }
  const int64_t before = static_cast<int64_t>(buf_.size());
  recycle(std::move(buf_));
  buf_ = std::move(rest);
  entries_ = std::move(rest_entries);
  items_ -= n;
  account(static_cast<int64_t>(buf_.size() + b.body.size()) - before);
  emit_(std::move(b));
}

}  // namespace otl
