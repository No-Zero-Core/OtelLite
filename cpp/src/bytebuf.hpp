#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <new>

namespace otl {

// Growable byte buffer that never zero-fills new space (std::vector::resize does),
// which matters when reading multi-megabyte request bodies off a socket.
class ByteBuf {
 public:
  ByteBuf() = default;
  ~ByteBuf() { std::free(data_); }
  ByteBuf(const ByteBuf&) = delete;
  ByteBuf& operator=(const ByteBuf&) = delete;
  ByteBuf(ByteBuf&& o) noexcept : data_(o.data_), size_(o.size_), cap_(o.cap_) {
    o.data_ = nullptr;
    o.size_ = o.cap_ = 0;
  }
  ByteBuf& operator=(ByteBuf&& o) noexcept {
    if (this != &o) {
      std::free(data_);
      data_ = o.data_;
      size_ = o.size_;
      cap_ = o.cap_;
      o.data_ = nullptr;
      o.size_ = o.cap_ = 0;
    }
    return *this;
  }

  uint8_t* data() { return data_; }
  const uint8_t* data() const { return data_; }
  size_t size() const { return size_; }
  size_t capacity() const { return cap_; }
  size_t spare() const { return cap_ - size_; }
  bool empty() const { return size_ == 0; }
  uint8_t* tail() { return data_ + size_; }

  void reserve(size_t n) {
    if (n <= cap_) return;
    void* p = std::realloc(data_, n);
    if (p == nullptr) throw std::bad_alloc();
    data_ = static_cast<uint8_t*>(p);
    cap_ = n;
  }
  // Ensures at least `extra` bytes of spare capacity, growing geometrically.
  void grow_for(size_t extra) {
    if (cap_ - size_ < extra) reserve(std::max(cap_ * 2, size_ + extra));
  }
  void commit(size_t n) { size_ += n; }
  void append(const void* p, size_t n) {
    grow_for(n);
    if (n != 0) std::memcpy(data_ + size_, p, n);
    size_ += n;
  }
  void clear() { size_ = 0; }
  void truncate(size_t n) {
    if (n < size_) size_ = n;
  }
  void consume_front(size_t n) {
    if (n >= size_) {
      size_ = 0;
      return;
    }
    std::memmove(data_, data_ + n, size_ - n);
    size_ -= n;
  }
  void release() {
    std::free(data_);
    data_ = nullptr;
    size_ = cap_ = 0;
  }

 private:
  uint8_t* data_ = nullptr;
  size_t size_ = 0;
  size_t cap_ = 0;
};

}  // namespace otl
