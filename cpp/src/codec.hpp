#pragma once

// Body compression for OTLP over HTTP and gRPC, matching the Go Collector (confighttp/configgrpc):
//   HTTP Content-Encoding: gzip (x-gzip), deflate / zlib, zstd, snappy (block format; a framed body
//                          is detected and accepted too), x-snappy-framed, lz4 (frame format)
//   gRPC grpc-encoding:    gzip, zstd, snappy (framed format, as grpc-go's snappy codec writes it)
// zstd, snappy and lz4 need their libraries at build time; codec_available() says what was built in.

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

#include "bytebuf.hpp"

namespace otl {

enum class Codec : uint8_t { None, Gzip, Zlib, Zstd, Snappy, SnappyFramed, Lz4 };

// Content-Encoding value -> codec ("" and "identity" are None). False if not recognised.
bool codec_from_http(std::string_view content_encoding, Codec& out);
// grpc-encoding value -> codec ("identity" is None). False if not recognised.
bool codec_from_grpc(std::string_view grpc_encoding, Codec& out);
// An exporter's `compression` setting ("none" or "" is None), per protocol. False if unsupported.
bool codec_from_config(std::string_view name, bool grpc, Codec& out);

const char* http_encoding(Codec c);  // the Content-Encoding to send
const char* grpc_encoding(Codec c);  // the grpc-encoding to send
const char* codec_name(Codec c);     // for messages and config
bool codec_available(Codec c);

// Decompresses, producing at most max_out bytes (more is an error: decompression-bomb guard).
bool decompress(Codec c, const uint8_t* in, size_t n, size_t max_out, ByteBuf& out, std::string* err);
// Compresses `in` into `out` (replacing its contents). level 0 means the codec's fast default.
bool compress(Codec c, const uint8_t* in, size_t n, ByteBuf& out, int level = 0, std::string* err = nullptr);

// CRC-32C (Castagnoli), as used by the snappy framing format. Hardware-accelerated where available.
uint32_t crc32c(const uint8_t* p, size_t n);

}  // namespace otl
