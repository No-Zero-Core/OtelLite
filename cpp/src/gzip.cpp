#include "gzip.hpp"

#include <zlib.h>

#include <algorithm>

namespace otl {

namespace {

// One z_stream per thread, reset between uses. deflateInit allocates ~256 KiB of state (window,
// hash chains, pending buffer) and inflateInit ~40 KiB; doing that per export / per request costs
// CPU and leaves the allocator holding the churned blocks.
struct Deflater {
  z_stream zs{};
  int level = 0, wbits = 0;
  bool ok = false;
  ~Deflater() {
    if (ok) deflateEnd(&zs);
  }
  // wbits 15 + 16: gzip wrapper; 15: zlib wrapper ("deflate" in HTTP).
  z_stream* get(int lvl, int wb) {
    if (ok && lvl == level && wb == wbits && deflateReset(&zs) == Z_OK) return &zs;
    if (ok) deflateEnd(&zs);
    zs = z_stream{};
    ok = deflateInit2(&zs, lvl, Z_DEFLATED, wb, 8, Z_DEFAULT_STRATEGY) == Z_OK;
    level = lvl;
    wbits = wb;
    return ok ? &zs : nullptr;
  }
};

struct Inflater {
  z_stream zs{};
  bool ok = false;
  ~Inflater() {
    if (ok) inflateEnd(&zs);
  }
  z_stream* get() {
    if (ok && inflateReset(&zs) == Z_OK) return &zs;
    if (ok) inflateEnd(&zs);
    zs = z_stream{};
    ok = inflateInit2(&zs, 15 + 32) == Z_OK;  // +32: accept both gzip and zlib headers
    return ok ? &zs : nullptr;
  }
};

thread_local Deflater t_deflater;
thread_local Inflater t_inflater;

}  // namespace

bool inflate_body(const uint8_t* in, size_t n, size_t max_out, ByteBuf& out, std::string* err) {
  z_stream* zp = t_inflater.get();
  if (zp == nullptr) {
    if (err) *err = "inflateInit failed";
    return false;
  }
  z_stream& zs = *zp;
  zs.next_in = const_cast<Bytef*>(in);
  zs.avail_in = static_cast<uInt>(n);
  out.clear();
  int rc = Z_OK;
  while (rc != Z_STREAM_END) {
    if (out.size() >= max_out + 1) {
      if (err) *err = "decompressed body exceeds the size limit";
      return false;
    }
    out.grow_for(std::min<size_t>(std::max<size_t>(n * 4, 64 * 1024), max_out + 1 - out.size()));
    zs.next_out = out.tail();
    zs.avail_out = static_cast<uInt>(std::min<size_t>(out.spare(), max_out + 1 - out.size()));
    const uInt before = zs.avail_out;
    rc = inflate(&zs, Z_NO_FLUSH);
    out.commit(before - zs.avail_out);
    if (rc == Z_STREAM_END) {
      // gzip allows several members back to back, and Go reads them all: carry on with the next one.
      // Anything else after a gzip member is an error (as in Go); a zlib stream's trailing bytes are
      // ignored (as Go's zlib reader does).
      if (zs.avail_in == 0 || !(n >= 2 && in[0] == 0x1f && in[1] == 0x8b)) break;
      if (zs.avail_in < 2 || zs.next_in[0] != 0x1f || zs.next_in[1] != 0x8b) {
        if (err) *err = "invalid data after a gzip member";
        return false;
      }
      inflateReset(&zs);
      rc = Z_OK;
      continue;
    }
    if (rc != Z_OK && !(rc == Z_BUF_ERROR && zs.avail_in > 0)) {
      if (err) *err = rc == Z_BUF_ERROR ? "truncated compressed body" : "invalid compressed body";
      return false;
    }
  }
  if (out.size() > max_out) {
    if (err) *err = "decompressed body exceeds the size limit";
    return false;
  }
  return true;
}

namespace {
bool deflate_into(const uint8_t* in, size_t n, ByteBuf& out, int level, int wbits) {
  out.clear();
  z_stream* zp = t_deflater.get(level, wbits);
  if (zp == nullptr) return false;  // out of memory for the deflate state
  z_stream& zs = *zp;
  // Reserve the worst case without touching it: only the pages the compressed bytes land in become
  // resident (a zero-filled std::vector of deflateBound would dirty the whole batch size).
  out.reserve(deflateBound(&zs, static_cast<uLong>(n)) + 64);
  zs.next_in = const_cast<Bytef*>(in);
  zs.avail_in = static_cast<uInt>(n);
  zs.next_out = out.tail();
  zs.avail_out = static_cast<uInt>(out.spare());
  const int rc = deflate(&zs, Z_FINISH);
  out.commit(zs.total_out);
  return rc == Z_STREAM_END;
}
}  // namespace

bool gzip_body(const uint8_t* in, size_t n, ByteBuf& out, int level) { return deflate_into(in, n, out, level, 15 + 16); }
bool zlib_body(const uint8_t* in, size_t n, ByteBuf& out, int level) { return deflate_into(in, n, out, level, 15); }

bool gzip_body(const uint8_t* in, size_t n, std::vector<uint8_t>& out, int level) {
  ByteBuf b;
  if (!gzip_body(in, n, b, level)) return false;
  out.assign(b.data(), b.data() + b.size());
  return true;
}

}  // namespace otl
