#include "http_client.hpp"

#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/uio.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstring>

#include "http.hpp"

namespace otl {
namespace {


}  // namespace

HttpClient::HttpClient(std::string host, int port, int timeout_ms, net::TlsOptions tls)
    : host_(std::move(host)), port_(port), timeout_ms_(timeout_ms), tls_(std::move(tls)) {
  if (tls_.enabled && tls_.alpn.empty()) tls_.alpn = "http/1.1";
  const bool v6 = host_.find(':') != std::string::npos;
  host_header_ = (v6 ? "[" + host_ + "]" : host_) + ":" + std::to_string(port_);
}

HttpClient::~HttpClient() { close(); }

void HttpClient::close() {
  stream_.reset();
}

bool HttpClient::connect(std::string& err) {
  if (!proxy_host_.empty()) {
    if (tls_.enabled) {
      err = "proxy_url with a TLS endpoint (CONNECT tunnel) is not supported yet";
      return false;
    }
    stream_ = net::Stream::connect(proxy_host_, proxy_port_, timeout_ms_, tls_, err);
    return stream_ != nullptr;
  }
  stream_ = net::Stream::connect(host_, port_, timeout_ms_, tls_, err);
  return stream_ != nullptr;
}

bool HttpClient::read_more(std::string& err, bool& eof) {
  buf_.grow_for(64 * 1024);
  const ssize_t n = stream_->read(buf_.tail(), buf_.spare(), err);
  if (n > 0) {
    buf_.commit(static_cast<size_t>(n));
    return true;
  }
  if (n == 0) {
    eof = true;
    err = "connection closed by server";
  }
  return false;
}

HttpClient::Outcome HttpClient::attempt(std::string_view method, std::string_view path, std::string_view ct,
                                        std::string_view ce, const uint8_t* body, size_t len, std::string_view extra,
                                        bool reused, Result& out) {
  head_.clear();
  head_.append(method).append(" ");
  if (!proxy_host_.empty()) head_.append("http://").append(host_header_);  // absolute-form, for the proxy
  head_.append(path).append(" HTTP/1.1\r\nHost: ").append(host_header_).append("\r\n");
  if (!ct.empty()) head_.append("Content-Type: ").append(ct).append("\r\n");
  if (!ce.empty()) head_.append("Content-Encoding: ").append(ce).append("\r\n");
  if (method == "POST" || len > 0) {
    char tmp[48];
    const int n = snprintf(tmp, sizeof tmp, "Content-Length: %zu\r\n", len);
    head_.append(tmp, static_cast<size_t>(n));
  }
  head_.append(extra);
  head_.append("User-Agent: otel-lite-cpp/0.1\r\n\r\n");

  std::string err;
  iovec iov[2] = {{head_.data(), head_.size()}, {const_cast<uint8_t*>(body), len}};
  if (!stream_->write_all(iov, len > 0 ? 2 : 1, err)) {
    close();
    if (reused) return Outcome::Stale;
    out.error = err;
    return Outcome::Failed;
  }

  buf_.clear();
  http::ResponseHead rh;
  while (true) {
    const http::Parse r =
        http::parse_response_head(reinterpret_cast<const char*>(buf_.data()), buf_.size(), 64 * 1024, rh);
    if (r == http::Parse::Ok) {
      if (rh.status == 100) {  // interim response
        buf_.consume_front(rh.size);
        continue;
      }
      break;
    }
    if (r != http::Parse::Incomplete) {
      close();
      out.error = "malformed HTTP response";
      return Outcome::Failed;
    }
    bool eof = false;
    if (!read_more(err, eof)) {
      const bool nothing = buf_.empty();
      close();
      if (reused && nothing) return Outcome::Stale;  // server closed an idle keep-alive connection
      out.error = err;
      return Outcome::Failed;
    }
  }

  const char* data = reinterpret_cast<const char*>(buf_.data());
  bool keep = rh.keep_alive;
  if (rh.chunked) {
    while (true) {
      size_t consumed = 0;
      data = reinterpret_cast<const char*>(buf_.data());
      const http::Parse r = http::decode_chunked(data + rh.size, buf_.size() - rh.size, 64u << 20, nullptr, consumed);
      if (r == http::Parse::Ok) {
        ByteBuf b;
        http::decode_chunked(data + rh.size, buf_.size() - rh.size, 64u << 20, &b, consumed);
        out.body.assign(reinterpret_cast<const char*>(b.data()), std::min(b.size(), keep_body_));
        break;
      }
      bool eof = false;
      if (r != http::Parse::Incomplete || !read_more(err, eof)) {
        close();
        out.error = r != http::Parse::Incomplete ? "malformed chunked response" : err;
        return Outcome::Failed;
      }
    }
  } else if (rh.content_length >= 0) {
    const size_t need = rh.size + static_cast<size_t>(rh.content_length);
    while (buf_.size() < need) {
      bool eof = false;
      if (!read_more(err, eof)) {
        close();
        out.error = err;
        return Outcome::Failed;
      }
    }
    data = reinterpret_cast<const char*>(buf_.data());
    out.body.assign(data + rh.size, std::min(static_cast<size_t>(rh.content_length), keep_body_));
  } else {
    while (true) {  // body runs until the server closes the connection
      bool eof = false;
      if (!read_more(err, eof)) {
        if (eof) break;
        close();
        out.error = err;
        return Outcome::Failed;
      }
    }
    data = reinterpret_cast<const char*>(buf_.data());
    out.body.assign(data + rh.size, std::min(buf_.size() - rh.size, keep_body_));
    keep = false;
  }
  out.status = rh.status;
  out.retry_after_s = rh.retry_after_s;
  if (!keep) close();
  if (buf_.capacity() > (1u << 20)) buf_.release();
  return Outcome::Done;
}

HttpClient::Result HttpClient::send(std::string_view method, std::string_view path, std::string_view ct,
                                    std::string_view ce, const uint8_t* body, size_t len, std::string_view extra) {
  Result out;
  for (int i = 0; i < 2; ++i) {
    const bool reused = stream_ != nullptr;
    if (!reused && !connect(out.error)) return out;
    if (attempt(method, path, ct, ce, body, len, extra, reused, out) != Outcome::Stale) return out;
  }
  return out;
}

HttpClient::Result HttpClient::post(std::string_view path, std::string_view content_type,
                                    std::string_view content_encoding, const uint8_t* body, size_t len,
                                    std::string_view extra_headers) {
  return send("POST", path, content_type, content_encoding, body, len, extra_headers);
}

HttpClient::Result HttpClient::get(std::string_view path, std::string_view extra) { return send("GET", path, {}, {}, nullptr, 0, extra); }

}  // namespace otl
