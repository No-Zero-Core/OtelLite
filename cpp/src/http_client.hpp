#pragma once

// Blocking HTTP/1.1 client with one persistent (keep-alive) connection. Used by exporter threads
// and the load generator; each thread owns its own client.

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

#include "bytebuf.hpp"
#include "net.hpp"

namespace otl {

class HttpClient {
 public:
  struct Result {
    int status = -1;  // -1: network error (see `error`)
    std::string error;
    std::string body;  // first 4 KiB of the response body
    int retry_after_s = -1;
  };

  HttpClient(std::string host, int port, int timeout_ms, net::TlsOptions tls = {});
  ~HttpClient();
  HttpClient(const HttpClient&) = delete;
  HttpClient& operator=(const HttpClient&) = delete;

  // `extra_headers`: complete "Name: value\r\n" lines (e.g. authentication).
  Result post(std::string_view path, std::string_view content_type, std::string_view content_encoding,
              const uint8_t* body, size_t len, std::string_view extra_headers = {});
  Result get(std::string_view path, std::string_view extra_headers = {});
  // Keep up to this much of each response body (default 4 KiB; scrapers need whole bodies).
  void set_body_limit(size_t n) { keep_body_ = n; }
  // Send requests through an HTTP proxy (proxy_url). Plain HTTP targets use absolute-form request
  // URIs; TLS targets (which need a CONNECT tunnel) are refused for now.
  void set_proxy(std::string host, int port) {
    proxy_host_ = std::move(host);
    proxy_port_ = port;
  }
  void close();

 private:
  enum class Outcome { Done, Stale, Failed };
  Result send(std::string_view method, std::string_view path, std::string_view content_type,
              std::string_view content_encoding, const uint8_t* body, size_t len, std::string_view extra);
  Outcome attempt(std::string_view method, std::string_view path, std::string_view content_type,
                  std::string_view content_encoding, const uint8_t* body, size_t len, std::string_view extra,
                  bool reused, Result& out);
  bool connect(std::string& err);
  bool read_more(std::string& err, bool& eof);
  size_t keep_body_ = 4096;

  std::string host_;
  std::string host_header_;
  std::string proxy_host_;
  int proxy_port_ = 0;
  int port_;
  int timeout_ms_;
  net::TlsOptions tls_;
  std::unique_ptr<net::Stream> stream_;
  ByteBuf buf_;
  std::string head_;
};

}  // namespace otl
