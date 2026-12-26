#include "otlp_json.hpp"

#include <charconv>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iterator>
#include <string_view>
#include <vector>

#include "otlp_schema.hpp"
#include "proto.hpp"

namespace otl {

namespace {

// ---------------------------------------------------------------------------------------------
// Schema: every OTLP field with its exact protobuf type (opentelemetry-proto v1.x). Profiles-only
// dictionary fields (key_strindex, string_value_strindex) are included so they survive a round trip.
// ---------------------------------------------------------------------------------------------

using namespace om;  // the shared schema (otlp_schema.hpp)

// ---- output helpers --------------------------------------------------------------------------------

inline void put_varint(ByteBuf& b, uint64_t v) {
  if (v < 0x80 && b.spare() != 0) {  // tags of fields 1-15 and short lengths
    *b.tail() = static_cast<uint8_t>(v);
    b.commit(1);
    return;
  }
  b.grow_for(10);
  uint8_t* p = b.tail();
  size_t i = 0;
  while (v >= 0x80) {
    p[i++] = static_cast<uint8_t>(v | 0x80);
    v >>= 7;
  }
  p[i++] = static_cast<uint8_t>(v);
  b.commit(i);
}
void put_tag(ByteBuf& b, uint32_t num, uint8_t wire) { put_varint(b, (static_cast<uint64_t>(num) << 3) | wire); }
void put_le(ByteBuf& b, uint64_t v, int bytes) {
  b.grow_for(8);
  uint8_t* p = b.tail();
  for (int i = 0; i < bytes; ++i) p[i] = static_cast<uint8_t>(v >> (8 * i));
  b.commit(static_cast<size_t>(bytes));
}
size_t varint_size(uint64_t v) {
  size_t n = 1;
  while (v >= 0x80) {
    v >>= 7;
    ++n;
  }
  return n;
}
// Word-at-a-time scanning: the high bit of each byte of the result is set where that byte needs
// attention ('"', '\\', a control character, or with `non_ascii` any byte >= 0x80). Only the
// lowest flagged byte is exact (borrows can flag bytes above it), which is all the scanners use.
inline uint64_t load64(const uint8_t* p) {
  uint64_t v;
  std::memcpy(&v, p, 8);
  return v;
}
template <bool non_ascii>
inline uint64_t special_bytes(uint64_t v) {
  constexpr uint64_t kOnes = 0x0101010101010101ull, kHigh = 0x8080808080808080ull;
  const uint64_t q = v ^ (kOnes * '"'), b = v ^ (kOnes * '\\');
  uint64_t m = ((q - kOnes) & ~q) | ((b - kOnes) & ~b) | ((v - kOnes * 0x20) & ~v);
  if (non_ascii) m |= v;
  return m & kHigh;
}
// Advances p to the first byte in [p, end) that special_bytes flags (or to end).
template <bool non_ascii>
inline const uint8_t* scan_plain(const uint8_t* p, const uint8_t* end) {
  static_assert(__BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__, "word scan assumes little-endian");
  for (; end - p >= 8; p += 8)
    if (const uint64_t m = special_bytes<non_ascii>(load64(p)); m != 0) return p + (__builtin_ctzll(m) >> 3);
  while (p < end && *p != '"' && *p != '\\' && *p >= 0x20 && (!non_ascii || *p < 0x80)) ++p;
  return p;
}

int hexval(uint8_t c) {
  if (c >= '0' && c <= '9') return c - '0';
  if (c >= 'a' && c <= 'f') return c - 'a' + 10;
  if (c >= 'A' && c <= 'F') return c - 'A' + 10;
  return -1;
}

void append_utf8(std::string& s, uint32_t cp) {
  if (cp < 0x80) {
    s.push_back(static_cast<char>(cp));
  } else if (cp < 0x800) {
    s.push_back(static_cast<char>(0xC0 | (cp >> 6)));
    s.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
  } else if (cp < 0x10000) {
    s.push_back(static_cast<char>(0xE0 | (cp >> 12)));
    s.push_back(static_cast<char>(0x80 | ((cp >> 6) & 0x3F)));
    s.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
  } else {
    s.push_back(static_cast<char>(0xF0 | (cp >> 18)));
    s.push_back(static_cast<char>(0x80 | ((cp >> 12) & 0x3F)));
    s.push_back(static_cast<char>(0x80 | ((cp >> 6) & 0x3F)));
    s.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
  }
}

// Base64 (standard or URL-safe alphabet, padding optional) -> bytes.
bool base64_decode(std::string_view s, std::string& out) {
  static const auto table = [] {
    struct Tbl {
      int8_t v[256];
    } t{};
    for (int i = 0; i < 256; ++i) t.v[i] = -1;
    const char* a = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    for (int i = 0; i < 64; ++i) t.v[static_cast<uint8_t>(a[i])] = static_cast<int8_t>(i);
    t.v[static_cast<uint8_t>('-')] = 62;
    t.v[static_cast<uint8_t>('_')] = 63;
    return t;
  }();
  while (!s.empty() && s.back() == '=') s.remove_suffix(1);
  if (s.size() % 4 == 1) return false;
  out.clear();
  out.reserve(s.size() * 3 / 4);
  uint32_t acc = 0;
  int bits = 0;
  for (char ch : s) {
    const int v = table.v[static_cast<uint8_t>(ch)];
    if (v < 0) return false;
    acc = (acc << 6) | static_cast<uint32_t>(v);
    bits += 6;
    if (bits >= 8) {
      bits -= 8;
      out.push_back(static_cast<char>((acc >> bits) & 0xFF));
    }
  }
  return true;
}

// ---------------------------------------------------------------------------------------------
// JSON -> protobuf
// ---------------------------------------------------------------------------------------------

// Lengths of nested messages are only known once they end, so each gets a placeholder sized like the
// previous message of the same type needed (spans of similar size, small key-values), and is moved
// only when the guess was wrong. Sizes start at 1 byte and adapt per thread.
struct Section {
  size_t at;     // offset of the placeholder
  uint8_t room;  // placeholder bytes
  uint8_t type;  // Msg::id, or kMsgTypes for packed scalars
};

class Parser {
 public:
  Parser(const uint8_t* p, size_t n, size_t max_out, ByteBuf& out, uint8_t* guesses)
      : begin_(p), p_(p), end_(p + n), max_out_(max_out), out_(out), guess_(guesses) {}

  bool run(const Msg& top) {
    ws();
    if (!object(top, 0)) return false;
    ws();
    if (p_ != end_) return fail("unexpected data after the JSON object");
    return true;
  }
  std::string error;

 private:
  Section open_section(uint8_t type) {
    const uint8_t room = guess_[type];
    out_.grow_for(room);
    const Section sec{out_.size(), room, type};
    out_.commit(room);
    return sec;
  }
  void close_section(const Section& sec) {
    const size_t len = out_.size() - sec.at - sec.room;
    const size_t vs = varint_size(len);
    if (vs != sec.room) {  // wrong guess: shift the contents to fit the length
      if (vs > sec.room) out_.grow_for(vs - sec.room);
      std::memmove(out_.data() + sec.at + vs, out_.data() + sec.at + sec.room, len);
      if (vs > sec.room) out_.commit(vs - sec.room);
      else out_.truncate(out_.size() - (sec.room - vs));
      guess_[sec.type] = static_cast<uint8_t>(vs);
    }
    uint8_t* p = out_.data() + sec.at;
    uint64_t v = len;
    while (v >= 0x80) {
      *p++ = static_cast<uint8_t>(v | 0x80);
      v >>= 7;
    }
    *p = static_cast<uint8_t>(v);
  }

  bool fail(const char* msg) {
    if (error.empty()) error = std::string("invalid OTLP/JSON: ") + msg + " at offset " + std::to_string(p_ - begin_);
    return false;
  }
  void ws() {
    while (p_ < end_ && (*p_ == ' ' || *p_ == '\n' || *p_ == '\r' || *p_ == '\t')) ++p_;
  }
  bool peek(char c) const { return p_ < end_ && *p_ == c; }
  bool literal(const char* lit, size_t n) {
    if (static_cast<size_t>(end_ - p_) >= n && std::memcmp(p_, lit, n) == 0) {
      p_ += n;
      return true;
    }
    return false;
  }
  bool null() { return literal("null", 4); }
  bool size_ok() { return out_.size() <= max_out_ || fail("decoded request exceeds the size limit"); }

  // A JSON string. `s` points into the input when there are no escapes, else into `scratch`.
  bool string(std::string_view& s, std::string& scratch) {
    if (!peek('"')) return fail("expected a string");
    ++p_;
    const uint8_t* b = p_;
    p_ = scan_plain<false>(p_, end_);
    if (p_ < end_ && *p_ == '"') {
      s = std::string_view(reinterpret_cast<const char*>(b), static_cast<size_t>(p_ - b));
      ++p_;
      return true;
    }
    scratch.assign(reinterpret_cast<const char*>(b), static_cast<size_t>(p_ - b));
    while (true) {
      if (p_ >= end_) return fail("unterminated string");
      uint8_t c = *p_++;
      if (c == '"') break;
      if (c < 0x20) return fail("control character in a string");
      if (c != '\\') {
        scratch.push_back(static_cast<char>(c));
        continue;
      }
      if (p_ >= end_) return fail("unterminated string");
      c = *p_++;
      switch (c) {
        case '"':
        case '\\':
        case '/': scratch.push_back(static_cast<char>(c)); break;
        case 'b': scratch.push_back('\b'); break;
        case 'f': scratch.push_back('\f'); break;
        case 'n': scratch.push_back('\n'); break;
        case 'r': scratch.push_back('\r'); break;
        case 't': scratch.push_back('\t'); break;
        case 'u': {
          uint32_t cp;
          if (!hex4(cp)) return false;
          if (cp >= 0xD800 && cp <= 0xDBFF) {  // high surrogate: expect the low half
            uint32_t lo;
            if (end_ - p_ >= 6 && p_[0] == '\\' && p_[1] == 'u') {
              p_ += 2;
              if (!hex4(lo)) return false;
              cp = (lo >= 0xDC00 && lo <= 0xDFFF) ? 0x10000 + ((cp - 0xD800) << 10) + (lo - 0xDC00) : 0xFFFD;
            } else {
              cp = 0xFFFD;
            }
          } else if (cp >= 0xDC00 && cp <= 0xDFFF) {
            cp = 0xFFFD;
          }
          append_utf8(scratch, cp);
          break;
        }
        default: return fail("invalid escape in a string");
      }
    }
    s = scratch;
    return true;
  }
  bool hex4(uint32_t& cp) {
    if (end_ - p_ < 4) return fail("truncated \\u escape");
    cp = 0;
    for (int i = 0; i < 4; ++i) {
      const int v = hexval(*p_++);
      if (v < 0) return fail("invalid \\u escape");
      cp = (cp << 4) | static_cast<uint32_t>(v);
    }
    return true;
  }

  static bool same(std::string_view a, std::string_view b) {
    if (a.size() != b.size() || a.empty() || a[0] != b[0]) return false;
    const char* x = a.data();
    const char* y = b.data();
    size_t n = a.size();
    for (; n >= 8; x += 8, y += 8, n -= 8) {
      uint64_t u, v;
      std::memcpy(&u, x, 8);
      std::memcpy(&v, y, 8);
      if (u != v) return false;
    }
    for (; n > 0; --n)
      if (*x++ != *y++) return false;
    return true;
  }
  // Producers write fields in schema order, so the field after the previous match is tried first.
  static const Field* lookup(const Msg& msg, std::string_view key, size_t& hint) {
    if (hint < msg.count && same(key, msg.fields[hint].camel)) return &msg.fields[hint++];
    for (size_t i = 0; i < msg.count; ++i) {
      const Field& fd = msg.fields[i];
      if (same(key, fd.camel) || (!fd.snake.empty() && same(key, fd.snake))) {
        hint = i + 1;
        return &fd;
      }
    }
    return nullptr;
  }

  bool object(const Msg& msg, int depth) {
    if (depth > kMaxDepth) return fail("nesting too deep");
    ws();
    if (!peek('{')) return fail("expected an object");
    ++p_;
    ws();
    if (peek('}')) {
      ++p_;
      return true;
    }
    size_t hint = 0;
    while (true) {
      ws();
      std::string_view key;
      if (!string(key, key_scratch_)) return false;
      ws();
      if (!peek(':')) return fail("expected ':'");
      ++p_;
      ws();
      const Field* fd = lookup(msg, key, hint);
      if (fd == nullptr ? !skip(depth) : !value(*fd, depth)) return false;
      ws();
      if (peek(',')) {
        ++p_;
        continue;
      }
      if (peek('}')) {
        ++p_;
        return true;
      }
      return fail("expected ',' or '}'");
    }
  }

  bool value(const Field& fd, int depth) {
    if (null()) return true;
    if ((fd.flags & kRep) == 0) return single(fd, depth, false) && size_ok();
    if (!peek('[')) return fail("expected an array");
    ++p_;
    ws();
    const size_t before = out_.size();
    Section packed{};
    if (fd.flags & kPacked) {
      put_tag(out_, fd.num, pb::kLen);
      packed = open_section(kMsgTypes);
    }
    bool any = false;
    if (peek(']')) {
      ++p_;
    } else {
      while (true) {
        ws();
        if (!null()) {
          any = true;
          if ((fd.flags & kPacked) ? !packed_element(fd) : !single(fd, depth, true)) return false;
          if (!size_ok()) return false;
        }
        ws();
        if (peek(',')) {
          ++p_;
          continue;
        }
        if (peek(']')) {
          ++p_;
          break;
        }
        return fail("expected ',' or ']'");
      }
    }
    if (fd.flags & kPacked) {
      if (!any) out_.truncate(before);  // empty: no field at all
      else close_section(packed);
    }
    return true;
  }

  // An integer: a JSON number without fraction or exponent, or a string holding one.
  bool int_token(std::string_view& tok) {
    if (peek('"')) {
      if (!string(tok, scratch_)) return false;
      if (!tok.empty() && tok[0] == '+') tok.remove_prefix(1);
      return true;
    }
    const uint8_t* b = p_;
    if (peek('-')) ++p_;
    while (p_ < end_ && *p_ >= '0' && *p_ <= '9') ++p_;
    if (p_ < end_ && (*p_ == '.' || *p_ == 'e' || *p_ == 'E')) return fail("expected an integer");
    tok = std::string_view(reinterpret_cast<const char*>(b), static_cast<size_t>(p_ - b));
    return true;
  }
  bool read_i64(int64_t& v, int64_t lo, int64_t hi) {
    std::string_view t;
    if (!int_token(t)) return false;
    const auto r = std::from_chars(t.data(), t.data() + t.size(), v);
    if (t.empty() || r.ec != std::errc() || r.ptr != t.data() + t.size() || v < lo || v > hi)
      return fail("invalid or out-of-range integer");
    return true;
  }
  bool read_u64(uint64_t& v, uint64_t hi) {
    std::string_view t;
    if (!int_token(t)) return false;
    const auto r = std::from_chars(t.data(), t.data() + t.size(), v);
    if (t.empty() || r.ec != std::errc() || r.ptr != t.data() + t.size() || v > hi)
      return fail("invalid or out-of-range unsigned integer");
    return true;
  }
  bool read_double(double& d) {
    if (peek('"')) {
      std::string_view s;
      if (!string(s, scratch_)) return false;
      if (s == "NaN") d = std::nan("");
      else if (s == "Infinity") d = HUGE_VAL;
      else if (s == "-Infinity") d = -HUGE_VAL;
      else {
        const auto r = std::from_chars(s.data(), s.data() + s.size(), d);
        if (s.empty() || r.ec != std::errc() || r.ptr != s.data() + s.size()) return fail("invalid number");
      }
      return true;
    }
    const uint8_t* b = p_;
    if (peek('-')) ++p_;
    while (p_ < end_ && ((*p_ >= '0' && *p_ <= '9') || *p_ == '.' || *p_ == 'e' || *p_ == 'E' || *p_ == '+' || *p_ == '-')) ++p_;
    const char* s = reinterpret_cast<const char*>(b);
    const auto r = std::from_chars(s, reinterpret_cast<const char*>(p_), d);
    if (p_ == b || r.ec == std::errc::invalid_argument || r.ptr != reinterpret_cast<const char*>(p_))
      return fail("invalid number");
    if (r.ec == std::errc::result_out_of_range) {  // overflow -> +-inf, underflow -> 0 (as strtod does)
      const std::string tok(s, static_cast<size_t>(p_ - b));
      d = std::strtod(tok.c_str(), nullptr);
    }
    return true;
  }
  bool read_enum(const EnumDef& en, int64_t& v) {
    if (peek('"')) {
      std::string_view s;
      if (!string(s, scratch_)) return false;
      for (int i = 0; i < en.count; ++i)
        if (s == en.names[i]) {
          v = i;
          return true;
        }
      return fail("unknown enum value");
    }
    return read_i64(v, INT32_MIN, INT32_MAX);
  }
  bool read_bool(bool& b) {
    if (literal("true", 4)) b = true;
    else if (literal("false", 5)) b = false;
    else return fail("expected true or false");
    return true;
  }

  bool packed_element(const Field& fd) {
    switch (fd.type) {
      case T::Fixed64: {
        uint64_t v;
        if (!read_u64(v, UINT64_MAX)) return false;
        put_le(out_, v, 8);
        return true;
      }
      case T::Double: {
        double d;
        if (!read_double(d)) return false;
        uint64_t bits;
        std::memcpy(&bits, &d, 8);
        put_le(out_, bits, 8);
        return true;
      }
      case T::Uint64: {
        uint64_t v;
        if (!read_u64(v, UINT64_MAX)) return false;
        put_varint(out_, v);
        return true;
      }
      case T::Int32:
      case T::Int64: {
        int64_t v;
        if (!read_i64(v, fd.type == T::Int32 ? INT32_MIN : INT64_MIN, fd.type == T::Int32 ? INT32_MAX : INT64_MAX)) return false;
        put_varint(out_, static_cast<uint64_t>(v));
        return true;
      }
      default: return fail("unsupported packed field");
    }
  }

  // One value of a field. Proto3 leaves zero values out of the encoding unless the field tracks
  // presence (oneof / optional) or this is an element of a repeated field.
  bool single(const Field& fd, int depth, bool keep_zero) {
    keep_zero = keep_zero || (fd.flags & kPresence) != 0;
    switch (fd.type) {
      case T::Message: {
        put_tag(out_, fd.num, pb::kLen);
        const Section sec = open_section(fd.msg->id);
        if (!object(*fd.msg, depth + 1)) return false;
        close_section(sec);
        return true;
      }
      case T::String: {
        std::string_view s;
        if (!string(s, scratch_)) return false;
        if (s.empty() && !keep_zero) return true;
        put_tag(out_, fd.num, pb::kLen);
        put_varint(out_, s.size());
        out_.append(s.data(), s.size());
        return true;
      }
      case T::Bytes: {
        std::string_view s;
        if (!string(s, scratch_)) return false;
        if (!base64_decode(s, bytes_)) return fail("invalid base64");
        if (bytes_.empty() && !keep_zero) return true;
        put_tag(out_, fd.num, pb::kLen);
        put_varint(out_, bytes_.size());
        out_.append(bytes_.data(), bytes_.size());
        return true;
      }
      case T::Id: {
        std::string_view s;
        if (!string(s, scratch_)) return false;
        if (s.empty()) return true;  // absent
        if (s.size() != 2u * fd.id_len)
          return fail(fd.id_len == 16 ? "trace id must be 32 hex digits" : "span id must be 16 hex digits");
        uint8_t idb[16];
        for (size_t i = 0; i < fd.id_len; ++i) {
          const int hi = hexval(static_cast<uint8_t>(s[2 * i])), lo = hexval(static_cast<uint8_t>(s[2 * i + 1]));
          if (hi < 0 || lo < 0) return fail("invalid hex in an id");
          idb[i] = static_cast<uint8_t>(hi << 4 | lo);
        }
        put_tag(out_, fd.num, pb::kLen);
        put_varint(out_, fd.id_len);
        out_.append(idb, fd.id_len);
        return true;
      }
      case T::Bool: {
        bool b;
        if (!read_bool(b)) return false;
        if (!b && !keep_zero) return true;
        put_tag(out_, fd.num, pb::kVarint);
        put_varint(out_, b ? 1 : 0);
        return true;
      }
      case T::Int32:
      case T::Enum: {
        int64_t v;
        if (fd.type == T::Enum ? !read_enum(*fd.en, v) : !read_i64(v, INT32_MIN, INT32_MAX)) return false;
        if (v == 0 && !keep_zero) return true;
        put_tag(out_, fd.num, pb::kVarint);
        put_varint(out_, static_cast<uint64_t>(v));  // negative int32: sign-extended, as protobuf does
        return true;
      }
      case T::Sint32: {
        int64_t v;
        if (!read_i64(v, INT32_MIN, INT32_MAX)) return false;
        if (v == 0 && !keep_zero) return true;
        const int32_t x = static_cast<int32_t>(v);
        put_tag(out_, fd.num, pb::kVarint);
        put_varint(out_, (static_cast<uint32_t>(x) << 1) ^ static_cast<uint32_t>(x >> 31));
        return true;
      }
      case T::Uint32:
      case T::Fixed32: {
        uint64_t v;
        if (!read_u64(v, UINT32_MAX)) return false;
        if (v == 0 && !keep_zero) return true;
        if (fd.type == T::Uint32) {
          put_tag(out_, fd.num, pb::kVarint);
          put_varint(out_, v);
        } else {
          put_tag(out_, fd.num, pb::kI32);
          put_le(out_, v, 4);
        }
        return true;
      }
      case T::Int64:
      case T::Sfixed64: {
        int64_t v;
        if (!read_i64(v, INT64_MIN, INT64_MAX)) return false;
        if (v == 0 && !keep_zero) return true;
        if (fd.type == T::Int64) {
          put_tag(out_, fd.num, pb::kVarint);
          put_varint(out_, static_cast<uint64_t>(v));
        } else {
          put_tag(out_, fd.num, pb::kI64);
          put_le(out_, static_cast<uint64_t>(v), 8);
        }
        return true;
      }
      case T::Uint64:
      case T::Fixed64: {
        uint64_t v;
        if (!read_u64(v, UINT64_MAX)) return false;
        if (v == 0 && !keep_zero) return true;
        if (fd.type == T::Uint64) {
          put_tag(out_, fd.num, pb::kVarint);
          put_varint(out_, v);
        } else {
          put_tag(out_, fd.num, pb::kI64);
          put_le(out_, v, 8);
        }
        return true;
      }
      case T::Double: {
        double d;
        if (!read_double(d)) return false;
        uint64_t bits;
        std::memcpy(&bits, &d, 8);
        if (bits == 0 && !keep_zero) return true;  // +0.0 only; -0.0 is kept
        put_tag(out_, fd.num, pb::kI64);
        put_le(out_, bits, 8);
        return true;
      }
    }
    return fail("unsupported field type");
  }

  // Skips (and checks) any JSON value: unknown fields are ignored, as in Go.
  bool skip(int depth) {
    if (depth > 2 * kMaxDepth) return fail("nesting too deep");
    ws();
    if (p_ >= end_) return fail("unexpected end of input");
    switch (*p_) {
      case '{': {
        ++p_;
        ws();
        if (peek('}')) {
          ++p_;
          return true;
        }
        while (true) {
          ws();
          std::string_view k;
          if (!string(k, key_scratch_)) return false;
          ws();
          if (!peek(':')) return fail("expected ':'");
          ++p_;
          if (!skip(depth + 1)) return false;
          ws();
          if (peek(',')) {
            ++p_;
            continue;
          }
          if (peek('}')) {
            ++p_;
            return true;
          }
          return fail("expected ',' or '}'");
        }
      }
      case '[': {
        ++p_;
        ws();
        if (peek(']')) {
          ++p_;
          return true;
        }
        while (true) {
          if (!skip(depth + 1)) return false;
          ws();
          if (peek(',')) {
            ++p_;
            continue;
          }
          if (peek(']')) {
            ++p_;
            return true;
          }
          return fail("expected ',' or ']'");
        }
      }
      case '"': {
        std::string_view s;
        return string(s, scratch_);
      }
      case 't': return literal("true", 4) || fail("invalid literal");
      case 'f': return literal("false", 5) || fail("invalid literal");
      case 'n': return literal("null", 4) || fail("invalid literal");
      default: {
        double d;
        return read_double(d);
      }
    }
  }

  const uint8_t* begin_;
  const uint8_t* p_;
  const uint8_t* end_;
  size_t max_out_;
  ByteBuf& out_;
  uint8_t* guess_;  // placeholder size per message type
  std::string scratch_, key_scratch_, bytes_;
};

// ---------------------------------------------------------------------------------------------
// protobuf -> JSON
// ---------------------------------------------------------------------------------------------

class Encoder {
 public:
  bool run(const Msg& msg, const uint8_t* p, size_t n, ByteBuf& out) {
    out_ = &out;
    error.clear();
    return message(msg, p, n, 0);
  }
  std::string error;

 private:
  bool message(const Msg& msg, const uint8_t* p, size_t n, int depth) {
    if (depth > kMaxDepth) return fail("nesting too deep");
    std::vector<Entry>& es = pool_[depth];
    es.clear();
    const uint8_t* end = p + n;
    pb::Field fld;
    while (p < end) {
      if (!pb::next_field(p, end, fld)) return fail("malformed protobuf");
      for (size_t i = 0; i < msg.count; ++i)
        if (msg.fields[i].num == fld.number) {
          es.push_back(Entry{static_cast<uint16_t>(i), fld.wire_type, fld.data,
                             fld.wire_type == pb::kLen ? static_cast<size_t>(fld.value) : 0, fld.value});
          break;
        }  // fields not in the schema are dropped: JSON has no way to carry unknown fields
    }
    putc('{');
    bool first = true;
    for (size_t fi = 0; fi < msg.count; ++fi) {
      const Field& fd = msg.fields[fi];
      const Entry* last = nullptr;
      size_t count = 0;
      for (const Entry& e : es)
        if (e.field == fi) {
          last = &e;
          ++count;
        }
      if (count == 0) continue;
      if (!first) putc(',');
      first = false;
      putc('"');
      put_sv(fd.camel);
      puts("\":");
      if ((fd.flags & kRep) == 0) {
        if (!value(fd, *last, depth)) return false;  // a repeated singular field: the last one wins
        continue;
      }
      putc('[');
      bool f1 = true;
      for (const Entry& e : es) {
        if (e.field != fi) continue;
        if ((fd.flags & kPacked) && e.wire == pb::kLen) {
          if (!packed(fd, e.data, e.len, f1)) return false;
          continue;
        }
        if (!f1) putc(',');
        f1 = false;
        if (!value(fd, e, depth)) return false;
      }
      putc(']');
    }
    putc('}');
    return true;
  }

  struct Entry {
    uint16_t field;
    uint8_t wire;
    const uint8_t* data;
    size_t len;
    uint64_t v;
  };

  bool fail(const char* m) {
    if (error.empty()) error = m;
    return false;
  }
  void putc(char c) {
    out_->grow_for(1);
    *out_->tail() = static_cast<uint8_t>(c);
    out_->commit(1);
  }
  template <size_t N>
  void puts(const char (&s)[N]) { out_->append(s, N - 1); }
  void put_sv(std::string_view s) { out_->append(s.data(), s.size()); }
  template <typename I>
  void number(I v, bool quoted) {
    char b[24];
    const auto r = std::to_chars(b, b + sizeof b, v);
    if (quoted) putc('"');
    out_->append(b, static_cast<size_t>(r.ptr - b));
    if (quoted) putc('"');
  }
  void dbl(double d) {
    if (std::isnan(d)) return puts("\"NaN\"");
    if (std::isinf(d)) {
      if (d > 0) puts("\"Infinity\"");
      else puts("\"-Infinity\"");
      return;
    }
    char b[32];
    const auto r = std::to_chars(b, b + sizeof b, d);
    out_->append(b, static_cast<size_t>(r.ptr - b));
  }

  static uint64_t le(const uint8_t* p, int n) {
    uint64_t v = 0;
    for (int i = 0; i < n; ++i) v |= static_cast<uint64_t>(p[i]) << (8 * i);
    return v;
  }

  // A JSON string, escaping as needed; invalid UTF-8 becomes U+FFFD so the output is valid JSON.
  void str(const uint8_t* p, size_t n) {
    static const char* hex = "0123456789abcdef";
    out_->grow_for(n + 2);
    putc('"');
    const uint8_t* end = p + n;
    while (p < end) {
      const uint8_t* run = p;
      p = scan_plain<true>(p, end);
      if (p > run) out_->append(run, static_cast<size_t>(p - run));
      if (p >= end) break;
      const uint8_t c = *p;
      if (c < 0x80) {
        ++p;
        switch (c) {
          case '"': puts("\\\""); break;
          case '\\': puts("\\\\"); break;
          case '\n': puts("\\n"); break;
          case '\r': puts("\\r"); break;
          case '\t': puts("\\t"); break;
          case '\b': puts("\\b"); break;
          case '\f': puts("\\f"); break;
          default: {
            const char esc[6] = {'\\', 'u', '0', '0', hex[c >> 4], hex[c & 15]};
            out_->append(esc, 6);
          }
        }
        continue;
      }
      const size_t len = utf8_len(p, end);
      if (len == 0) {
        puts("\\ufffd");
        ++p;
      } else {
        out_->append(p, len);
        p += len;
      }
    }
    putc('"');
  }
  static size_t utf8_len(const uint8_t* p, const uint8_t* end) {
    const uint8_t c = p[0];
    size_t n;
    uint32_t cp;
    if (c >= 0xC2 && c <= 0xDF) n = 2, cp = c & 0x1F;
    else if (c >= 0xE0 && c <= 0xEF) n = 3, cp = c & 0x0F;
    else if (c >= 0xF0 && c <= 0xF4) n = 4, cp = c & 0x07;
    else return 0;
    if (static_cast<size_t>(end - p) < n) return 0;
    for (size_t i = 1; i < n; ++i) {
      if ((p[i] & 0xC0) != 0x80) return 0;
      cp = (cp << 6) | (p[i] & 0x3F);
    }
    if ((n == 3 && (cp < 0x800 || (cp >= 0xD800 && cp <= 0xDFFF))) || (n == 4 && (cp < 0x10000 || cp > 0x10FFFF))) return 0;
    return n;
  }
  void base64(const uint8_t* p, size_t n) {
    static const char* a = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    putc('"');
    out_->grow_for((n + 2) / 3 * 4);
    size_t i = 0;
    for (; i + 3 <= n; i += 3) {
      const uint32_t v = static_cast<uint32_t>(p[i]) << 16 | static_cast<uint32_t>(p[i + 1]) << 8 | p[i + 2];
      const char q[4] = {a[v >> 18], a[(v >> 12) & 63], a[(v >> 6) & 63], a[v & 63]};
      out_->append(q, 4);
    }
    if (i < n) {
      uint32_t v = static_cast<uint32_t>(p[i]) << 16;
      if (i + 1 < n) v |= static_cast<uint32_t>(p[i + 1]) << 8;
      const char q[4] = {a[v >> 18], a[(v >> 12) & 63], i + 1 < n ? a[(v >> 6) & 63] : '=', '='};
      out_->append(q, 4);
    }
    putc('"');
  }

  bool value(const Field& fd, const Entry& e, int depth) {
    if (e.wire != wire_of(fd.type)) return fail("unexpected wire type for a known field");
    switch (fd.type) {
      case T::Message: return message(*fd.msg, e.data, e.len, depth + 1);
      case T::String: str(e.data, e.len); return true;
      case T::Bytes: base64(e.data, e.len); return true;
      case T::Id: {
        static const char* hex = "0123456789abcdef";
        putc('"');
        out_->grow_for(e.len * 2);
        for (size_t i = 0; i < e.len; ++i) {
          const char h[2] = {hex[e.data[i] >> 4], hex[e.data[i] & 15]};
          out_->append(h, 2);
        }
        putc('"');
        return true;
      }
      case T::Bool:
        if (e.v != 0) puts("true");
        else puts("false");
        return true;
      case T::Int32:
      case T::Enum: number(static_cast<int32_t>(e.v), false); return true;
      case T::Uint32: number(static_cast<uint32_t>(e.v), false); return true;
      case T::Int64: number(static_cast<int64_t>(e.v), true); return true;
      case T::Uint64: number(e.v, true); return true;
      case T::Sint32: {
        const uint32_t z = static_cast<uint32_t>(e.v);
        number(static_cast<int32_t>((z >> 1) ^ (0u - (z & 1))), false);
        return true;
      }
      case T::Fixed32: number(static_cast<uint32_t>(le(e.data, 4)), false); return true;
      case T::Fixed64: number(le(e.data, 8), true); return true;
      case T::Sfixed64: number(static_cast<int64_t>(le(e.data, 8)), true); return true;
      case T::Double: {
        const uint64_t bits = le(e.data, 8);
        double d;
        std::memcpy(&d, &bits, 8);
        dbl(d);
        return true;
      }
    }
    return fail("unsupported field type");
  }

  bool packed(const Field& fd, const uint8_t* p, size_t n, bool& first) {
    const uint8_t* end = p + n;
    while (p < end) {
      if (!first) putc(',');
      first = false;
      if (fd.type == T::Uint64 || fd.type == T::Int32 || fd.type == T::Int64) {
        uint64_t v;
        if (!pb::read_varint(p, end, v)) return fail("malformed packed field");
        if (fd.type == T::Int32) number(static_cast<int32_t>(v), false);
        else if (fd.type == T::Int64) number(static_cast<int64_t>(v), true);
        else number(v, true);
        continue;
      }
      if (end - p < 8) return fail("malformed packed field");
      const uint64_t bits = le(p, 8);
      p += 8;
      if (fd.type == T::Fixed64) {
        number(bits, true);
      } else {
        double d;
        std::memcpy(&d, &bits, 8);
        dbl(d);
      }
    }
    return true;
  }

  ByteBuf* out_ = nullptr;
  std::vector<Entry> pool_[kMaxDepth + 2];
};

}  // namespace

bool json_to_proto(Signal s, const uint8_t* json, size_t n, size_t max_out, ByteBuf& out, std::string* err) {
  out.clear();
  thread_local uint8_t guesses[kMsgTypes + 1] = {};
  if (guesses[0] == 0) std::memset(guesses, 1, sizeof guesses);
  Parser p(json, n, max_out, out, guesses);
  if (p.run(request_msg(s))) return true;
  if (err) *err = p.error;
  return false;
}

bool json_response_to_proto(Signal s, std::string_view json, ByteBuf& out) {
  uint8_t guesses[kMsgTypes + 1];
  std::memset(guesses, 1, sizeof guesses);
  Parser p(reinterpret_cast<const uint8_t*>(json.data()), json.size(), 1 << 20, out, guesses);
  return p.run(response_msg(s));
}

bool proto_to_json(Signal s, const uint8_t* pb, size_t n, ByteBuf& out, std::string* err) {
  out.clear();
  out.reserve(n * 2 + 64);
  thread_local Encoder enc;  // reused: it keeps one entry vector per nesting level
  if (enc.run(request_msg(s), pb, n, out)) return true;
  if (err) *err = "cannot encode as JSON: " + enc.error;
  return false;
}

std::string json_status(int grpc_code, std::string_view message) {
  std::string out = "{\"code\":" + std::to_string(grpc_code) + ",\"message\":";
  std::string esc = "\"";
  for (char c : message) {
    const auto u = static_cast<unsigned char>(c);
    if (c == '"' || c == '\\') {
      esc += '\\';
      esc += c;
    } else if (u < 0x20) {
      char h[8];
      std::snprintf(h, sizeof h, "\\u%04x", u);
      esc += h;
    } else {
      esc += c;
    }
  }
  esc += '"';
  return out + esc + "}";
}

}  // namespace otl
