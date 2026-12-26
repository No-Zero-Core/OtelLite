#pragma once

// Minimal protobuf wire-format reader/writer. OTLP data is never decoded into objects:
// we walk the bytes, validate them, and copy byte ranges around.

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>
#include <vector>

namespace otl::pb {

constexpr uint8_t kVarint = 0;
constexpr uint8_t kI64 = 1;
constexpr uint8_t kLen = 2;
constexpr uint8_t kI32 = 5;

struct Field {
  uint32_t number = 0;
  uint8_t wire_type = 0;
  const uint8_t* begin = nullptr;  // first byte of the tag
  const uint8_t* data = nullptr;   // first byte of the value (the payload, for LEN fields)
  const uint8_t* end = nullptr;    // one past the last byte of the field
  uint64_t value = 0;              // varint value, or payload length for LEN fields

  size_t size() const { return static_cast<size_t>(end - begin); }
  size_t payload_size() const { return static_cast<size_t>(end - data); }
};

inline bool read_varint(const uint8_t*& p, const uint8_t* end, uint64_t& out) {
  if (__builtin_expect(p < end && *p < 0x80, 1)) {  // one-byte varints dominate OTLP
    out = *p++;
    return true;
  }
  uint64_t v = 0;
  for (int shift = 0; shift < 64; shift += 7) {
    if (p >= end) return false;
    const uint8_t b = *p++;
    if (shift == 63 && b > 1) return false;  // would overflow 64 bits
    v |= static_cast<uint64_t>(b & 0x7F) << shift;
    if ((b & 0x80) == 0) {
      out = v;
      return true;
    }
  }
  return false;
}

// Reads one field starting at p and advances p past it. Returns false if the bytes are not
// well-formed protobuf (truncated, bad length, field number 0, or deprecated group encoding).
inline __attribute__((always_inline)) bool next_field(const uint8_t*& p, const uint8_t* end, Field& f) {
  f.begin = p;
  uint64_t tag = 0;
  if (__builtin_expect(p < end && *p < 0x80, 1)) {
    tag = *p++;  // fields 1-15: one-byte tag
  } else if (!read_varint(p, end, tag)) {
    return false;
  }
  const uint64_t number = tag >> 3;
  if (number == 0 || number > 0x1FFFFFFF) return false;
  f.number = static_cast<uint32_t>(number);
  f.wire_type = static_cast<uint8_t>(tag & 7);
  switch (f.wire_type) {
    case kLen:  // most common: strings, bytes, sub-messages
      if (__builtin_expect(p < end && *p < 0x80, 1)) {
        f.value = *p++;
      } else if (!read_varint(p, end, f.value)) {
        return false;
      }
      if (f.value > static_cast<uint64_t>(end - p)) return false;
      f.data = p;
      p += f.value;
      break;
    case kVarint:
      f.data = p;
      if (!read_varint(p, end, f.value)) return false;
      break;
    case kI64:
      if (end - p < 8) return false;
      f.data = p;
      p += 8;
      break;
    case kI32:
      if (end - p < 4) return false;
      f.data = p;
      p += 4;
      break;
    default:
      return false;  // groups (3, 4) are not used by OTLP; 6 and 7 are invalid
  }
  f.end = p;
  return true;
}

inline std::string_view payload(const Field& f) {
  return {reinterpret_cast<const char*>(f.data), f.payload_size()};
}

// Recognize a single key followed by one AnyValue. Duplicates, extensions
// and alternate encodings must use the normal OTLP message decoder.
inline bool key_value(const Field& field, std::string_view& key, Field& value) {
  const auto* p = field.data;
  Field name;
  if (!next_field(p, field.end, name) || name.number != 1 || name.wire_type != kLen ||
      !next_field(p, field.end, value) || value.number != 2 || value.wire_type != kLen || p != field.end) return false;
  key = payload(name);
  return true;
}

// ---- encoding ----

using Buf = std::vector<uint8_t>;

inline void put_varint(Buf& out, uint64_t v) {
  while (v >= 0x80) {
    out.push_back(static_cast<uint8_t>(v | 0x80));
    v >>= 7;
  }
  out.push_back(static_cast<uint8_t>(v));
}
inline void put_tag(Buf& out, uint32_t number, uint8_t wire_type) {
  put_varint(out, (static_cast<uint64_t>(number) << 3) | wire_type);
}
inline void put_bytes(Buf& out, uint32_t number, const void* data, size_t n) {
  put_tag(out, number, kLen);
  put_varint(out, n);
  const auto* d = static_cast<const uint8_t*>(data);
  out.insert(out.end(), d, d + n);
}
inline void put_string(Buf& out, uint32_t number, std::string_view s) { put_bytes(out, number, s.data(), s.size()); }
inline void put_message(Buf& out, uint32_t number, const Buf& payload) {
  put_bytes(out, number, payload.data(), payload.size());
}
inline void put_uint(Buf& out, uint32_t number, uint64_t v) {
  put_tag(out, number, kVarint);
  put_varint(out, v);
}
inline void put_fixed64(Buf& out, uint32_t number, uint64_t v) {
  put_tag(out, number, kI64);
  for (int i = 0; i < 8; ++i) out.push_back(static_cast<uint8_t>(v >> (8 * i)));
}
inline void put_fixed32(Buf& out, uint32_t number, uint32_t v) {
  put_tag(out, number, kI32);
  for (int i = 0; i < 4; ++i) out.push_back(static_cast<uint8_t>(v >> (8 * i)));
}
inline void put_double(Buf& out, uint32_t number, double d) {
  uint64_t u;
  std::memcpy(&u, &d, sizeof u);
  put_fixed64(out, number, u);
}
inline void put_raw(Buf& out, const Field& f) { out.insert(out.end(), f.begin, f.end); }

}  // namespace otl::pb
