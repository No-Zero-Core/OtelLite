#include "codec.hpp"

#include <zlib.h>

#include <algorithm>
#include <cstring>

#include "gzip.hpp"
#include "util.hpp"

#ifdef OTL_HAVE_ZSTD
#include <zstd.h>
#endif
#ifdef OTL_HAVE_SNAPPY
#include <snappy-c.h>
#endif
#ifdef OTL_HAVE_LZ4
#include <lz4frame.h>
#endif
#if defined(__ARM_FEATURE_CRC32)
#include <arm_acle.h>
#elif defined(__SSE4_2__)
#include <nmmintrin.h>
#endif

namespace otl {

namespace {

bool fail(std::string* err, const char* msg) {
  if (err) *err = msg;
  return false;
}

// How much to grow an output buffer by while decompressing: a guess from the input size, never past
// one byte over the limit (that byte is how "too large" is detected).
size_t next_chunk(size_t in_n, const ByteBuf& out, size_t max_out) {
  return std::min<size_t>(std::max<size_t>(in_n * 4, 64 * 1024), max_out + 1 - out.size());
}

}  // namespace

// ---- names -----------------------------------------------------------------------------------------

bool codec_from_http(std::string_view e, Codec& out) {
  e = trim(e);
  if (e.empty() || iequals(e, "identity")) out = Codec::None;
  else if (iequals(e, "gzip") || iequals(e, "x-gzip")) out = Codec::Gzip;
  else if (iequals(e, "deflate") || iequals(e, "zlib")) out = Codec::Zlib;
  else if (iequals(e, "zstd")) out = Codec::Zstd;
  else if (iequals(e, "snappy")) out = Codec::Snappy;
  else if (iequals(e, "x-snappy-framed")) out = Codec::SnappyFramed;
  else if (iequals(e, "lz4")) out = Codec::Lz4;
  else return false;
  return true;
}

bool codec_from_grpc(std::string_view e, Codec& out) {
  e = trim(e);
  if (e.empty() || iequals(e, "identity")) out = Codec::None;
  else if (iequals(e, "gzip")) out = Codec::Gzip;
  else if (iequals(e, "deflate")) out = Codec::Zlib;
  else if (iequals(e, "zstd")) out = Codec::Zstd;
  else if (iequals(e, "snappy")) out = Codec::SnappyFramed;  // grpc-go's snappy codec uses the framing format
  else return false;
  return true;
}

bool codec_from_config(std::string_view name, bool grpc, Codec& out) {
  if (name.empty() || name == "none") {
    out = Codec::None;
    return true;
  }
  if (grpc) {
    if (name == "gzip") out = Codec::Gzip;
    else if (name == "zstd") out = Codec::Zstd;
    else if (name == "snappy") out = Codec::SnappyFramed;
    else return false;
    return true;
  }
  if (name == "gzip") out = Codec::Gzip;
  else if (name == "zlib" || name == "deflate") out = Codec::Zlib;
  else if (name == "zstd") out = Codec::Zstd;
  else if (name == "snappy") out = Codec::Snappy;
  else if (name == "x-snappy-framed") out = Codec::SnappyFramed;
  else if (name == "lz4") out = Codec::Lz4;
  else return false;
  return true;
}

const char* http_encoding(Codec c) {
  switch (c) {
    case Codec::None: return "";
    case Codec::Gzip: return "gzip";
    case Codec::Zlib: return "deflate";
    case Codec::Zstd: return "zstd";
    case Codec::Snappy: return "snappy";
    case Codec::SnappyFramed: return "x-snappy-framed";
    case Codec::Lz4: return "lz4";
  }
  return "";
}

const char* grpc_encoding(Codec c) {
  switch (c) {
    case Codec::Gzip: return "gzip";
    case Codec::Zlib: return "deflate";
    case Codec::Zstd: return "zstd";
    case Codec::Snappy:
    case Codec::SnappyFramed: return "snappy";
    default: return "";
  }
}

const char* codec_name(Codec c) {
  switch (c) {
    case Codec::None: return "none";
    case Codec::Gzip: return "gzip";
    case Codec::Zlib: return "zlib";
    case Codec::Zstd: return "zstd";
    case Codec::Snappy: return "snappy";
    case Codec::SnappyFramed: return "x-snappy-framed";
    case Codec::Lz4: return "lz4";
  }
  return "?";
}

bool codec_available(Codec c) {
  switch (c) {
    case Codec::None:
    case Codec::Gzip:
    case Codec::Zlib: return true;
#ifdef OTL_HAVE_ZSTD
    case Codec::Zstd: return true;
#endif
#ifdef OTL_HAVE_SNAPPY
    case Codec::Snappy:
    case Codec::SnappyFramed: return true;
#endif
#ifdef OTL_HAVE_LZ4
    case Codec::Lz4: return true;
#endif
    default: return false;
  }
}

// ---- CRC-32C ---------------------------------------------------------------------------------------

uint32_t crc32c(const uint8_t* p, size_t n) {
  uint32_t c = ~0u;
#if defined(__ARM_FEATURE_CRC32)
  for (; n >= 8; p += 8, n -= 8) {
    uint64_t v;
    std::memcpy(&v, p, 8);
    c = __crc32cd(c, v);
  }
  for (; n > 0; --n) c = __crc32cb(c, *p++);
#elif defined(__SSE4_2__)
  uint64_t c64 = c;
  for (; n >= 8; p += 8, n -= 8) {
    uint64_t v;
    std::memcpy(&v, p, 8);
    c64 = _mm_crc32_u64(c64, v);
  }
  c = static_cast<uint32_t>(c64);
  for (; n > 0; --n) c = _mm_crc32_u8(c, *p++);
#else
  static const auto table = [] {
    struct T {
      uint32_t v[256];
    } t{};
    for (uint32_t i = 0; i < 256; ++i) {
      uint32_t x = i;
      for (int k = 0; k < 8; ++k) x = (x >> 1) ^ (0x82F63B78u & (0u - (x & 1)));
      t.v[i] = x;
    }
    return t;
  }();
  for (; n > 0; --n) c = table.v[(c ^ *p++) & 0xFF] ^ (c >> 8);
#endif
  return ~c;
}

namespace {

// ---- zstd ------------------------------------------------------------------------------------------
#ifdef OTL_HAVE_ZSTD
struct ZstdContexts {
  ZSTD_DCtx* d = nullptr;
  ZSTD_CCtx* c = nullptr;
  ~ZstdContexts() {
    ZSTD_freeDCtx(d);
    ZSTD_freeCCtx(c);
  }
};
thread_local ZstdContexts t_zstd;

bool zstd_decompress(const uint8_t* in, size_t n, size_t max_out, ByteBuf& out, std::string* err) {
  if (t_zstd.d == nullptr && (t_zstd.d = ZSTD_createDCtx()) == nullptr) return fail(err, "zstd: out of memory");
  ZSTD_DCtx* d = t_zstd.d;
  ZSTD_DCtx_reset(d, ZSTD_reset_session_and_parameters);
  // Bound the window a frame may ask for (as Go does): at least 8 MiB so frames from default
  // encoders decode, otherwise about the body limit.
  int wlog = 23;
  while (wlog < 31 && (size_t{1} << wlog) < max_out) ++wlog;
  ZSTD_DCtx_setParameter(d, ZSTD_d_windowLogMax, wlog);
  ZSTD_inBuffer ib{in, n, 0};
  out.clear();
  while (true) {
    if (out.size() > max_out) return fail(err, "decompressed body exceeds the size limit");
    out.grow_for(next_chunk(n, out, max_out));
    ZSTD_outBuffer ob{out.tail(), std::min(out.spare(), max_out + 1 - out.size()), 0};
    const size_t r = ZSTD_decompressStream(d, &ob, &ib);
    out.commit(ob.pos);
    if (ZSTD_isError(r)) {
      if (err) *err = std::string("invalid zstd body: ") + ZSTD_getErrorName(r);
      return false;
    }
    if (r == 0 && ib.pos == ib.size) break;              // last frame complete
    if (ib.pos == ib.size && ob.pos < ob.size) return fail(err, "truncated zstd body");
  }
  if (out.size() > max_out) return fail(err, "decompressed body exceeds the size limit");
  return true;
}

bool zstd_compress(const uint8_t* in, size_t n, ByteBuf& out, int level, std::string* err) {
  if (t_zstd.c == nullptr && (t_zstd.c = ZSTD_createCCtx()) == nullptr) return fail(err, "zstd: out of memory");
  ZSTD_CCtx_reset(t_zstd.c, ZSTD_reset_session_only);
  ZSTD_CCtx_setParameter(t_zstd.c, ZSTD_c_compressionLevel, level == 0 ? 1 : level);  // Go: SpeedFastest
  out.clear();
  out.reserve(ZSTD_compressBound(n));
  const size_t r = ZSTD_compress2(t_zstd.c, out.tail(), out.spare(), in, n);
  if (ZSTD_isError(r)) {
    if (err) *err = std::string("zstd: ") + ZSTD_getErrorName(r);
    return false;
  }
  out.commit(r);
  return true;
}
#endif

// ---- snappy ----------------------------------------------------------------------------------------
#ifdef OTL_HAVE_SNAPPY
constexpr uint8_t kSnappyStreamId[10] = {0xff, 0x06, 0x00, 0x00, 's', 'N', 'a', 'P', 'p', 'Y'};
constexpr size_t kSnappyMaxChunk = 65536;  // uncompressed bytes per framed chunk

uint32_t masked_crc(const uint8_t* p, size_t n) {
  const uint32_t c = crc32c(p, n);
  return ((c >> 15) | (c << 17)) + 0xa282ead8u;
}
uint32_t le32(const uint8_t* p) {
  return static_cast<uint32_t>(p[0]) | static_cast<uint32_t>(p[1]) << 8 | static_cast<uint32_t>(p[2]) << 16 |
         static_cast<uint32_t>(p[3]) << 24;
}
void put_le32(uint8_t* p, uint32_t v) {
  for (int i = 0; i < 4; ++i) p[i] = static_cast<uint8_t>(v >> (8 * i));
}

bool snappy_block_decompress(const uint8_t* in, size_t n, size_t max_out, ByteBuf& out, std::string* err) {
  size_t len = 0;
  if (snappy_uncompressed_length(reinterpret_cast<const char*>(in), n, &len) != SNAPPY_OK)
    return fail(err, "invalid snappy body");
  if (len > max_out) return fail(err, "decompressed body exceeds the size limit");
  out.clear();
  out.reserve(std::max<size_t>(len, 1));
  if (snappy_uncompress(reinterpret_cast<const char*>(in), n, reinterpret_cast<char*>(out.tail()), &len) != SNAPPY_OK)
    return fail(err, "invalid snappy body");
  out.commit(len);
  return true;
}

bool snappy_framed_decompress(const uint8_t* in, size_t n, size_t max_out, ByteBuf& out, std::string* err) {
  out.clear();
  const uint8_t* p = in;
  const uint8_t* end = in + n;
  bool seen_id = false;
  while (p < end) {
    if (end - p < 4) return fail(err, "truncated snappy frame");
    const uint8_t type = p[0];
    const size_t len = static_cast<size_t>(p[1]) | static_cast<size_t>(p[2]) << 8 | static_cast<size_t>(p[3]) << 16;
    p += 4;
    if (static_cast<size_t>(end - p) < len) return fail(err, "truncated snappy frame");
    const uint8_t* chunk = p;
    p += len;
    if (type == 0xff) {
      if (len != 6 || std::memcmp(chunk, kSnappyStreamId + 4, 6) != 0) return fail(err, "invalid snappy stream identifier");
      seen_id = true;
      continue;
    }
    if (!seen_id) return fail(err, "snappy frame without a stream identifier");
    if (type == 0x00 || type == 0x01) {
      if (len < 4) return fail(err, "invalid snappy chunk");
      const uint32_t want = le32(chunk);
      const uint8_t* data = chunk + 4;
      const size_t dlen = len - 4;
      size_t ulen = dlen;
      if (type == 0x00 &&
          snappy_uncompressed_length(reinterpret_cast<const char*>(data), dlen, &ulen) != SNAPPY_OK)
        return fail(err, "invalid snappy chunk");
      if (ulen > kSnappyMaxChunk) return fail(err, "invalid snappy chunk");
      if (out.size() + ulen > max_out) return fail(err, "decompressed body exceeds the size limit");
      out.grow_for(std::max<size_t>(ulen, 1));
      uint8_t* dst = out.tail();
      if (type == 0x00) {
        if (snappy_uncompress(reinterpret_cast<const char*>(data), dlen, reinterpret_cast<char*>(dst), &ulen) != SNAPPY_OK)
          return fail(err, "invalid snappy chunk");
      } else {
        std::memcpy(dst, data, ulen);
      }
      if (masked_crc(dst, ulen) != want) return fail(err, "snappy chunk checksum mismatch");
      out.commit(ulen);
    } else if (type <= 0x7f) {
      return fail(err, "unsupported snappy chunk type");  // reserved unskippable
    }
    // 0x80-0xfe: skippable (padding and reserved) chunks
  }
  if (!seen_id) return fail(err, "empty snappy stream");
  return true;
}

bool snappy_block_compress(const uint8_t* in, size_t n, ByteBuf& out) {
  out.clear();
  size_t len = snappy_max_compressed_length(n);
  out.reserve(len);
  if (snappy_compress(reinterpret_cast<const char*>(in), n, reinterpret_cast<char*>(out.tail()), &len) != SNAPPY_OK)
    return false;
  out.commit(len);
  return true;
}

bool snappy_framed_compress(const uint8_t* in, size_t n, ByteBuf& out) {
  out.clear();
  out.reserve(sizeof kSnappyStreamId + snappy_max_compressed_length(n) + (n / kSnappyMaxChunk + 1) * 8);
  out.append(kSnappyStreamId, sizeof kSnappyStreamId);
  for (size_t off = 0; off < n || (n == 0 && off == 0); off += kSnappyMaxChunk) {
    const size_t clen_in = std::min(kSnappyMaxChunk, n - off);
    const uint8_t* chunk = in + off;
    out.grow_for(8 + std::max(snappy_max_compressed_length(clen_in), clen_in));
    uint8_t* hdr = out.tail();
    size_t clen = snappy_max_compressed_length(clen_in);
    if (snappy_compress(reinterpret_cast<const char*>(chunk), clen_in, reinterpret_cast<char*>(hdr + 8), &clen) != SNAPPY_OK)
      return false;
    uint8_t type = 0x00;
    if (clen >= clen_in - clen_in / 8) {  // not worth it (as Go's writer decides): store the chunk as is
      type = 0x01;
      std::memcpy(hdr + 8, chunk, clen_in);
      clen = clen_in;
    }
    const size_t len = clen + 4;
    hdr[0] = type;
    hdr[1] = static_cast<uint8_t>(len);
    hdr[2] = static_cast<uint8_t>(len >> 8);
    hdr[3] = static_cast<uint8_t>(len >> 16);
    put_le32(hdr + 4, masked_crc(chunk, clen_in));
    out.commit(8 + clen);
    if (n == 0) break;
  }
  return true;
}
#endif

// ---- lz4 -------------------------------------------------------------------------------------------
#ifdef OTL_HAVE_LZ4
struct Lz4Context {
  LZ4F_dctx* d = nullptr;
  ~Lz4Context() { clear(); }
  void clear() {
    if (d != nullptr) LZ4F_freeDecompressionContext(d);
    d = nullptr;
  }
};
thread_local Lz4Context t_lz4;

bool lz4_decompress(const uint8_t* in, size_t n, size_t max_out, ByteBuf& out, std::string* err) {
  if (t_lz4.d == nullptr && LZ4F_isError(LZ4F_createDecompressionContext(&t_lz4.d, LZ4F_VERSION)))
    return fail(err, "lz4: out of memory");
  LZ4F_resetDecompressionContext(t_lz4.d);
  out.clear();
  const uint8_t* p = in;
  size_t left = n;
  while (true) {
    if (out.size() > max_out) return fail(err, "decompressed body exceeds the size limit");
    out.grow_for(next_chunk(n, out, max_out));
    size_t dst = std::min(out.spare(), max_out + 1 - out.size());
    size_t src = left;
    const size_t r = LZ4F_decompress(t_lz4.d, out.tail(), &dst, p, &src, nullptr);
    out.commit(dst);
    p += src;
    left -= src;
    if (LZ4F_isError(r)) {
      if (err) *err = std::string("invalid lz4 body: ") + LZ4F_getErrorName(r);
      return false;
    }
    if (r == 0 && left == 0) break;  // last frame complete
    if (left == 0 && src == 0 && dst == 0) return fail(err, "truncated lz4 body");
  }
  if (out.size() > max_out) return fail(err, "decompressed body exceeds the size limit");
  return true;
}

bool lz4_compress(const uint8_t* in, size_t n, ByteBuf& out, std::string* err) {
  LZ4F_preferences_t prefs{};
  prefs.frameInfo.contentSize = n;
  out.clear();
  out.reserve(LZ4F_compressFrameBound(n, &prefs));
  const size_t r = LZ4F_compressFrame(out.tail(), out.spare(), in, n, &prefs);
  if (LZ4F_isError(r)) {
    if (err) *err = std::string("lz4: ") + LZ4F_getErrorName(r);
    return false;
  }
  out.commit(r);
  return true;
}
#endif

}  // namespace

// ---- dispatch --------------------------------------------------------------------------------------

bool decompress(Codec c, const uint8_t* in, size_t n, size_t max_out, ByteBuf& out, std::string* err) {
  switch (c) {
    case Codec::None:
      if (n > max_out) return fail(err, "body exceeds the size limit");
      out.clear();
      out.append(in, n);
      return true;
    case Codec::Gzip:
    case Codec::Zlib: return inflate_body(in, n, max_out, out, err);  // detects gzip or zlib headers
#ifdef OTL_HAVE_ZSTD
    case Codec::Zstd: return zstd_decompress(in, n, max_out, out, err);
#endif
#ifdef OTL_HAVE_SNAPPY
    case Codec::Snappy:  // block format, unless the body is a framed stream (Go accepts both)
      if (n >= sizeof kSnappyStreamId && std::memcmp(in, kSnappyStreamId, sizeof kSnappyStreamId) == 0)
        return snappy_framed_decompress(in, n, max_out, out, err);
      return snappy_block_decompress(in, n, max_out, out, err);
    case Codec::SnappyFramed: return snappy_framed_decompress(in, n, max_out, out, err);
#endif
#ifdef OTL_HAVE_LZ4
    case Codec::Lz4:
      if (lz4_decompress(in, n, max_out, out, err)) return true;
      // LZ4 1.9 can retain a partial frame's remaining size across a reset.
      t_lz4.clear();
      return false;
#endif
    default: break;
  }
  if (err) *err = std::string(codec_name(c)) + " is not supported by this build";
  return false;
}

bool compress(Codec c, const uint8_t* in, size_t n, ByteBuf& out, int level, std::string* err) {
  switch (c) {
    case Codec::None:
      out.clear();
      out.append(in, n);
      return true;
    case Codec::Gzip: return gzip_body(in, n, out, level == 0 ? 1 : level) || fail(err, "gzip: out of memory");
    case Codec::Zlib: return zlib_body(in, n, out, level == 0 ? 1 : level) || fail(err, "zlib: out of memory");
#ifdef OTL_HAVE_ZSTD
    case Codec::Zstd: return zstd_compress(in, n, out, level, err);
#endif
#ifdef OTL_HAVE_SNAPPY
    case Codec::Snappy: return snappy_block_compress(in, n, out) || fail(err, "snappy compression failed");
    case Codec::SnappyFramed: return snappy_framed_compress(in, n, out) || fail(err, "snappy compression failed");
#endif
#ifdef OTL_HAVE_LZ4
    case Codec::Lz4: return lz4_compress(in, n, out, err);
#endif
    default: break;
  }
  if (err) *err = std::string(codec_name(c)) + " is not supported by this build";
  return false;
}

}  // namespace otl
