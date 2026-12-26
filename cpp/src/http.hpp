#pragma once

// HTTP/1.1 message parsing, shared by the server (requests) and the client (responses).

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "bytebuf.hpp"

namespace otl::http {

enum class Parse { Incomplete, Ok, Bad, TooLarge, Unsupported };

struct RequestHead {
  std::string_view method, target, path, content_type, content_encoding;
  int minor = 1;
  int64_t content_length = -1;
  bool chunked = false;
  bool expect_continue = false;
  bool keep_alive = true;
  size_t size = 0;  // bytes of the head, including the terminating blank line
};

struct ResponseHead {
  int status = 0;
  int minor = 1;
  int64_t content_length = -1;
  bool chunked = false;
  bool keep_alive = true;
  int retry_after_s = -1;
  size_t size = 0;
};

Parse parse_request_head(const char* p, size_t n, size_t max_head, RequestHead& h);
Parse parse_response_head(const char* p, size_t n, size_t max_head, ResponseHead& h);

// Decodes a chunked body. Returns Incomplete until the whole body (and any trailers) has arrived.
// With out == nullptr it only checks completeness; `consumed` covers the body and trailers.
Parse decode_chunked(const char* p, size_t n, size_t max_body, ByteBuf* out, size_t& consumed);

// One header's value from a raw request head ("" if absent), case-insensitively; and all of them,
// with lower-cased names.
std::string_view header(std::string_view raw_head, std::string_view name);
void headers(std::string_view raw_head, std::vector<std::pair<std::string, std::string>>& out);

// "application/x-protobuf; charset=x" -> "application/x-protobuf"
std::string_view media_type(std::string_view content_type);
const char* reason_phrase(int status);
void append_response(std::string& out, int status, std::string_view content_type, std::string_view body,
                     bool keep_alive, std::string_view extra_headers);

}  // namespace otl::http
