#include "http.hpp"

#include <cctype>

#include <cstdio>
#include <cstring>

#include "util.hpp"

namespace otl::http {
namespace {

const char* find_crlf(const char* p, const char* end) {
  while (end - p >= 2) {
    const char* cr = static_cast<const char*>(std::memchr(p, '\r', static_cast<size_t>(end - p - 1)));
    if (cr == nullptr) return nullptr;
    if (cr[1] == '\n') return cr;
    p = cr + 1;
  }
  return nullptr;
}

bool parse_uint(std::string_view s, int64_t& out) {
  if (s.empty() || s.size() > 15) return false;
  int64_t v = 0;
  for (char c : s) {
    if (c < '0' || c > '9') return false;
    v = v * 10 + (c - '0');
  }
  out = v;
  return true;
}

bool has_token(std::string_view value, std::string_view token) {
  while (true) {
    const size_t comma = value.find(',');
    if (iequals(trim(value.substr(0, comma)), token)) return true;
    if (comma == std::string_view::npos) return false;
    value.remove_prefix(comma + 1);
  }
}

// Finds the end of the head. Returns nullptr and sets r when the head is not complete or too big.
const char* find_head_end(const char* p, size_t n, size_t max_head, Parse& r) {
  const size_t lim = n < max_head ? n : max_head;
  const void* hend = memmem(p, lim, "\r\n\r\n", 4);
  if (hend == nullptr) {
    r = n >= max_head ? Parse::TooLarge : Parse::Incomplete;
    return nullptr;
  }
  return static_cast<const char*>(hend);
}

// Calls on(name, value) for each header line in [p, end), where end is just past the CRLF of the
// last header line.
template <typename OnHeader>
Parse parse_header_lines(const char* p, const char* end, OnHeader&& on) {
  while (p < end) {
    const char* eol = find_crlf(p, end);
    if (eol == nullptr) return Parse::Bad;
    if (*p == ' ' || *p == '\t') return Parse::Bad;  // obsolete line folding
    const char* colon = static_cast<const char*>(std::memchr(p, ':', static_cast<size_t>(eol - p)));
    if (colon == nullptr || colon == p) return Parse::Bad;
    const std::string_view name(p, static_cast<size_t>(colon - p));
    for (char c : name)
      if (c == ' ' || c == '\t') return Parse::Bad;
    const Parse r = on(name, trim(std::string_view(colon + 1, static_cast<size_t>(eol - colon - 1))));
    if (r != Parse::Ok) return r;
    p = eol + 2;
  }
  return Parse::Ok;
}

}  // namespace

Parse parse_request_head(const char* p, size_t n, size_t max_head, RequestHead& h) {
  Parse r = Parse::Ok;
  const char* hend = find_head_end(p, n, max_head, r);
  if (hend == nullptr) return r;
  h = RequestHead{};
  h.size = static_cast<size_t>(hend - p) + 4;
  const char* hdr_end = hend + 2;
  const char* eol = find_crlf(p, hdr_end);
  const std::string_view line(p, static_cast<size_t>(eol - p));
  const size_t sp1 = line.find(' ');
  if (sp1 == std::string_view::npos || sp1 == 0) return Parse::Bad;
  const size_t sp2 = line.find(' ', sp1 + 1);
  if (sp2 == std::string_view::npos || sp2 == sp1 + 1) return Parse::Bad;
  h.method = line.substr(0, sp1);
  h.target = line.substr(sp1 + 1, sp2 - sp1 - 1);
  const std::string_view version = line.substr(sp2 + 1);
  if (version == "HTTP/1.1") h.minor = 1;
  else if (version == "HTTP/1.0") h.minor = 0;
  else return Parse::Bad;
  h.path = h.target.substr(0, h.target.find('?'));

  bool conn_close = false, conn_keep = false;
  r = parse_header_lines(eol + 2, hdr_end, [&](std::string_view name, std::string_view value) {
    if (iequals(name, "content-length")) {
      int64_t v;
      if (!parse_uint(value, v)) return Parse::Bad;
      if (h.content_length >= 0 && h.content_length != v) return Parse::Bad;
      h.content_length = v;
    } else if (iequals(name, "transfer-encoding")) {
      if (!iequals(value, "chunked")) return Parse::Unsupported;
      h.chunked = true;
    } else if (iequals(name, "content-type")) {
      h.content_type = value;
    } else if (iequals(name, "content-encoding")) {
      h.content_encoding = value;
    } else if (iequals(name, "connection")) {
      conn_close = conn_close || has_token(value, "close");
      conn_keep = conn_keep || has_token(value, "keep-alive");
    } else if (iequals(name, "expect")) {
      if (!iequals(value, "100-continue")) return Parse::Unsupported;
      h.expect_continue = true;
    }
    return Parse::Ok;
  });
  if (r != Parse::Ok) return r;
  if (h.chunked && h.content_length >= 0) return Parse::Bad;  // request smuggling guard (RFC 9112 6.3)
  h.keep_alive = h.minor == 1 ? !conn_close : (conn_keep && !conn_close);
  if (h.minor == 0) h.expect_continue = false;
  return Parse::Ok;
}

Parse parse_response_head(const char* p, size_t n, size_t max_head, ResponseHead& h) {
  Parse r = Parse::Ok;
  const char* hend = find_head_end(p, n, max_head, r);
  if (hend == nullptr) return r;
  h = ResponseHead{};
  h.size = static_cast<size_t>(hend - p) + 4;
  const char* hdr_end = hend + 2;
  const char* eol = find_crlf(p, hdr_end);
  const std::string_view line(p, static_cast<size_t>(eol - p));
  if (line.size() < 12 || line.substr(0, 7) != "HTTP/1." || line[8] != ' ') return Parse::Bad;
  h.minor = line[7] == '1' ? 1 : 0;
  int64_t status;
  if (!parse_uint(line.substr(9, 3), status) || (line.size() > 12 && line[12] != ' ')) return Parse::Bad;
  h.status = static_cast<int>(status);
  bool conn_close = false, conn_keep = false;
  r = parse_header_lines(eol + 2, hdr_end, [&](std::string_view name, std::string_view value) {
    if (iequals(name, "content-length")) {
      int64_t v;
      if (!parse_uint(value, v)) return Parse::Bad;
      h.content_length = v;
    } else if (iequals(name, "transfer-encoding")) {
      if (!iequals(value, "chunked")) return Parse::Unsupported;
      h.chunked = true;
    } else if (iequals(name, "connection")) {
      conn_close = conn_close || has_token(value, "close");
      conn_keep = conn_keep || has_token(value, "keep-alive");
    } else if (iequals(name, "retry-after")) {
      int64_t v;
      if (parse_uint(value, v)) h.retry_after_s = static_cast<int>(v);
    }
    return Parse::Ok;
  });
  if (r != Parse::Ok) return r;
  h.keep_alive = h.minor == 1 ? !conn_close : (conn_keep && !conn_close);
  if (!h.chunked && h.content_length < 0 && h.status != 204 && h.status != 304 && h.status >= 200)
    h.keep_alive = false;  // body is delimited by connection close
  return Parse::Ok;
}

Parse decode_chunked(const char* p, size_t n, size_t max_body, ByteBuf* out, size_t& consumed) {
  const char* const end = p + n;
  const char* q = p;
  uint64_t total = 0;
  while (true) {
    const char* eol = find_crlf(q, end);
    if (eol == nullptr) return (end - q) > 1024 ? Parse::Bad : Parse::Incomplete;
    if (eol - q > 1024) return Parse::Bad;
    uint64_t size = 0;
    const char* c = q;
    int digits = 0;
    for (; c < eol; ++c, ++digits) {
      const char ch = *c;
      int v;
      if (ch >= '0' && ch <= '9') v = ch - '0';
      else if (ch >= 'a' && ch <= 'f') v = ch - 'a' + 10;
      else if (ch >= 'A' && ch <= 'F') v = ch - 'A' + 10;
      else break;
      if (digits >= 15) return Parse::Bad;
      size = size * 16 + static_cast<uint64_t>(v);
    }
    if (digits == 0) return Parse::Bad;
    while (c < eol && (*c == ' ' || *c == '\t')) ++c;
    if (c < eol && *c != ';') return Parse::Bad;  // only a chunk extension may follow the size
    q = eol + 2;
    if (size == 0) {
      while (true) {  // trailer section ends with an empty line
        const char* t = find_crlf(q, end);
        if (t == nullptr) return (end - q) > 8192 ? Parse::Bad : Parse::Incomplete;
        const size_t len = static_cast<size_t>(t - q);
        q = t + 2;
        if (len == 0) {
          consumed = static_cast<size_t>(q - p);
          return Parse::Ok;
        }
        if (len > 8192) return Parse::Bad;
      }
    }
    total += size;
    if (total > max_body) return Parse::TooLarge;
    if (static_cast<uint64_t>(end - q) < size + 2) return Parse::Incomplete;
    if (q[size] != '\r' || q[size + 1] != '\n') return Parse::Bad;
    if (out != nullptr) out->append(q, size);
    q += size + 2;
  }
}

std::string_view media_type(std::string_view ct) { return trim(ct.substr(0, ct.find(';'))); }

const char* reason_phrase(int status) {
  switch (status) {
    case 100: return "Continue";
    case 200: return "OK";
    case 202: return "Accepted";
    case 204: return "No Content";
    case 400: return "Bad Request";
    case 404: return "Not Found";
    case 405: return "Method Not Allowed";
    case 408: return "Request Timeout";
    case 413: return "Payload Too Large";
    case 415: return "Unsupported Media Type";
    case 429: return "Too Many Requests";
    case 431: return "Request Header Fields Too Large";
    case 500: return "Internal Server Error";
    case 501: return "Not Implemented";
    case 502: return "Bad Gateway";
    case 503: return "Service Unavailable";
    case 504: return "Gateway Timeout";
    default: return "Unknown";
  }
}

void append_response(std::string& out, int status, std::string_view content_type, std::string_view body,
                     bool keep_alive, std::string_view extra_headers) {
  char line[96];
  int n = snprintf(line, sizeof line, "HTTP/1.1 %d %s\r\n", status, reason_phrase(status));
  out.append(line, static_cast<size_t>(n));
  if (!content_type.empty()) {
    out.append("Content-Type: ");
    out.append(content_type);
    out.append("\r\n");
  }
  n = snprintf(line, sizeof line, "Content-Length: %zu\r\n", body.size());
  out.append(line, static_cast<size_t>(n));
  if (!keep_alive) out.append("Connection: close\r\n");
  out.append(extra_headers);
  out.append("\r\n");
  out.append(body);
}

std::string_view header(std::string_view raw, std::string_view name) {
  size_t pos = raw.find("\r\n");
  while (pos != std::string_view::npos && pos + 2 < raw.size()) {
    const size_t start = pos + 2;
    const size_t end = raw.find("\r\n", start);
    const std::string_view line = raw.substr(start, end == std::string_view::npos ? std::string_view::npos : end - start);
    const size_t colon = line.find(':');
    if (colon != std::string_view::npos && iequals(trim(line.substr(0, colon)), name)) return trim(line.substr(colon + 1));
    pos = end;
  }
  return {};
}

void headers(std::string_view raw, std::vector<std::pair<std::string, std::string>>& out) {
  out.clear();
  size_t pos = raw.find("\r\n");
  while (pos != std::string_view::npos && pos + 2 < raw.size()) {
    const size_t start = pos + 2;
    const size_t end = raw.find("\r\n", start);
    const std::string_view line = raw.substr(start, end == std::string_view::npos ? std::string_view::npos : end - start);
    const size_t colon = line.find(':');
    if (colon != std::string_view::npos) {
      std::string n(trim(line.substr(0, colon)));
      for (char& c : n) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
      out.emplace_back(std::move(n), std::string(trim(line.substr(colon + 1))));
    }
    pos = end;
  }
}

}  // namespace otl::http
