#include "buffer_pool.hpp"

#include <algorithm>
#include <cstdint>
#include <chrono>

namespace otl {

size_t BufferPool::size_class(size_t want) {
  constexpr size_t mib = 1u << 20;
  if (want >= mib) return want > SIZE_MAX - (mib - 1) ? want : (want + mib - 1) & ~(mib - 1);
  size_t c = kMinPooled;
  while (c < want && c < (size_t{1} << 62)) c <<= 1;
  return c;
}

void BufferPool::set_max_retained(size_t bytes) {
  std::lock_guard<std::mutex> lk(mu_);
  max_ = bytes;
}

std::vector<uint8_t> BufferPool::take(size_t want, bool wait_for_reuse) {
  const size_t cls = size_class(want);
  std::vector<uint8_t> out;
  {
    std::unique_lock lk(mu_);
    size_t best;
    auto available = [&] {
      best = free_.size();
      for (size_t i = 0; i < free_.size(); ++i) {
        const size_t c = free_[i].capacity();
        // A small request must not take a multi-MiB buffer out of circulation.
        if (c < cls || c - cls > std::min<size_t>(cls, 1u << 20)) continue;
        if (best == free_.size() || c < free_[best].capacity()) best = i;
        if (c == cls) break;
      }
      return best != free_.size();
    };
    // Let a busy exporter recycle a large buffer before allocating another.
    if (wait_for_reuse ? returned_.wait_for(lk, std::chrono::milliseconds(3), available) : available()) {
      out = std::move(free_[best]);
      if (best + 1 != free_.size()) free_[best] = std::move(free_.back());
      free_.pop_back();
      bytes_ -= out.capacity();
      low_ = std::min(low_, bytes_);
    }
  }
  if (out.capacity() < cls) out.reserve(cls);  // no pooled buffer fits: a new one
  return out;
}

void BufferPool::give(std::vector<uint8_t>&& buf) {
  const size_t cap = buf.capacity();
  if (cap < kMinPooled) return;  // small: malloc handles these well; `buf` is freed by the caller
  buf.clear();
  std::vector<uint8_t> drop;
  {
    std::lock_guard<std::mutex> lk(mu_);
    if (bytes_ + cap > max_) {
      drop = std::move(buf);  // full: free it outside the lock
    } else {
      bytes_ += cap;
      free_.push_back(std::move(buf));
      if (cap >= 1u << 20) returned_.notify_all();
    }
  }
}

size_t BufferPool::trim() {
  std::vector<std::vector<uint8_t>> drop;
  size_t freed = 0;
  {
    std::lock_guard<std::mutex> lk(mu_);
    // Free the largest idle buffers first, up to the low-water mark: that much was never needed.
    std::sort(free_.begin(), free_.end(), [](const auto& a, const auto& b) { return a.capacity() < b.capacity(); });
    for (size_t i = free_.size(); i-- > 0;) {
      if (freed + free_[i].capacity() > low_) continue;
      freed += free_[i].capacity();
      drop.push_back(std::move(free_[i]));
      free_.erase(free_.begin() + static_cast<std::ptrdiff_t>(i));
    }
    bytes_ -= freed;
    low_ = bytes_;
  }
  return freed;
}

size_t BufferPool::retained_bytes() const {
  std::lock_guard<std::mutex> lk(mu_);
  return bytes_;
}

}  // namespace otl
