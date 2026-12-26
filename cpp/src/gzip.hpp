#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "bytebuf.hpp"

namespace otl {

// Decompresses a gzip or zlib ("deflate") body, refusing to produce more than max_out bytes.
bool inflate_body(const uint8_t* in, size_t n, size_t max_out, ByteBuf& out, std::string* err);
// Compresses to gzip format. False only if zlib could not allocate its state.
bool gzip_body(const uint8_t* in, size_t n, ByteBuf& out, int level = 1);
bool gzip_body(const uint8_t* in, size_t n, std::vector<uint8_t>& out, int level = 1);  // copies
// Compresses to zlib format (HTTP "deflate").
bool zlib_body(const uint8_t* in, size_t n, ByteBuf& out, int level = 1);

}  // namespace otl
