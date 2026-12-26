#include "net.hpp"

#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>

namespace otl::net {

#ifdef MSG_NOSIGNAL
constexpr int kSendFlags = MSG_NOSIGNAL;
#else
constexpr int kSendFlags = 0;
#endif

int connect_tcp(const std::string& host, int port, int timeout_ms, std::string& err) {
  addrinfo hints{};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  hints.ai_flags = AI_NUMERICSERV;
  addrinfo* res = nullptr;
  const int rc = getaddrinfo(host.c_str(), std::to_string(port).c_str(), &hints, &res);
  if (rc != 0) {
    err = "resolve " + host + ": " + gai_strerror(rc);
    return -1;
  }
  err = "no addresses for " + host;
  for (addrinfo* ai = res; ai != nullptr; ai = ai->ai_next) {
    const int fd = ::socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
    if (fd < 0) {
      err = std::strerror(errno);
      continue;
    }
    const int fl = fcntl(fd, F_GETFL, 0);
    fcntl(fd, F_SETFL, fl | O_NONBLOCK);
    int r = ::connect(fd, ai->ai_addr, ai->ai_addrlen);
    if (r < 0 && errno == EINPROGRESS) {
      pollfd pfd{fd, POLLOUT, 0};
      r = ::poll(&pfd, 1, timeout_ms);
      if (r == 1) {
        int soerr = 0;
        socklen_t l = sizeof soerr;
        getsockopt(fd, SOL_SOCKET, SO_ERROR, &soerr, &l);
        errno = soerr;
        r = soerr == 0 ? 0 : -1;
      } else {
        if (r == 0) errno = ETIMEDOUT;
        r = -1;
      }
    }
    if (r == 0) {
      fcntl(fd, F_SETFL, fl & ~O_NONBLOCK);
      int one = 1;
      setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
#ifdef SO_NOSIGPIPE
      setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof one);
#endif
      timeval tv{timeout_ms / 1000, static_cast<decltype(tv.tv_usec)>((timeout_ms % 1000) * 1000)};
      setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
      setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
      freeaddrinfo(res);
      return fd;
    }
    err = "connect " + host + ":" + std::to_string(port) + ": " + std::strerror(errno);
    ::close(fd);
  }
  freeaddrinfo(res);
  return -1;
}

bool write_all(int fd, iovec* iov, int cnt, std::string& err) {
  while (cnt > 0) {
    msghdr msg{};
    msg.msg_iov = iov;
    msg.msg_iovlen = cnt > 64 ? 64 : cnt;  // IOV_MAX is at least 1024; keep batches modest
    const ssize_t n = ::sendmsg(fd, &msg, kSendFlags);
    if (n < 0) {
      if (errno == EINTR) continue;
      err = (errno == EAGAIN || errno == EWOULDBLOCK) ? "write timed out" : std::strerror(errno);
      return false;
    }
    size_t left = static_cast<size_t>(n);
    while (cnt > 0 && left >= iov->iov_len) {
      left -= iov->iov_len;
      ++iov;
      --cnt;
    }
    if (cnt > 0) {
      iov->iov_base = static_cast<char*>(iov->iov_base) + left;
      iov->iov_len -= left;
    }
  }
  return true;
}

}  // namespace otl::net

// ---- streams (TCP or TLS) ------------------------------------------------------------------------

#ifdef OTL_HAVE_OPENSSL
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>

#include <map>
#include <mutex>
#include <tuple>
#endif

namespace otl::net {

#ifdef OTL_HAVE_OPENSSL
namespace {

std::string ssl_error(const char* what) {
  std::string out = what;
  unsigned long e;
  char buf[256];
  while ((e = ERR_get_error()) != 0) {
    ERR_error_string_n(e, buf, sizeof buf);
    out += std::string(": ") + buf;
  }
  return out;
}

// Contexts are cached per configuration: loading the CA bundle per connection would be slow.
SSL_CTX* context_for(const TlsOptions& t, std::string& err) {
  static std::mutex mu;
  static std::map<std::tuple<bool, std::string, std::string, std::string, std::string>, SSL_CTX*> cache;
  const auto key = std::make_tuple(t.insecure_skip_verify, t.ca_file, t.cert_file, t.key_file, t.alpn);
  std::lock_guard<std::mutex> lk(mu);
  if (auto it = cache.find(key); it != cache.end()) return it->second;
  SSL_CTX* ctx = SSL_CTX_new(TLS_client_method());
  if (ctx == nullptr) {
    err = ssl_error("SSL_CTX_new");
    return nullptr;
  }
  SSL_CTX_set_min_proto_version(ctx, TLS1_2_VERSION);
  if (!t.insecure_skip_verify) {
    SSL_CTX_set_verify(ctx, SSL_VERIFY_PEER, nullptr);
    const int ok = t.ca_file.empty() ? SSL_CTX_set_default_verify_paths(ctx)
                                     : SSL_CTX_load_verify_locations(ctx, t.ca_file.c_str(), nullptr);
    if (ok != 1) {
      err = ssl_error(("loading CA certificates" + (t.ca_file.empty() ? std::string() : " from " + t.ca_file)).c_str());
      SSL_CTX_free(ctx);
      return nullptr;
    }
  }
  if (!t.cert_file.empty()) {
    if (SSL_CTX_use_certificate_chain_file(ctx, t.cert_file.c_str()) != 1 ||
        SSL_CTX_use_PrivateKey_file(ctx, t.key_file.c_str(), SSL_FILETYPE_PEM) != 1) {
      err = ssl_error(("loading client certificate " + t.cert_file).c_str());
      SSL_CTX_free(ctx);
      return nullptr;
    }
  }
  if (!t.alpn.empty()) {
    std::string wire(1, static_cast<char>(t.alpn.size()));
    wire += t.alpn;
    SSL_CTX_set_alpn_protos(ctx, reinterpret_cast<const unsigned char*>(wire.data()), static_cast<unsigned>(wire.size()));
  }
  cache[key] = ctx;
  return ctx;
}

}  // namespace
#endif

#ifdef OTL_HAVE_OPENSSL
namespace {
int tls_version(const std::string& v) {
  if (v == "1.0") return TLS1_VERSION;
  if (v == "1.1") return TLS1_1_VERSION;
  if (v == "1.3") return TLS1_3_VERSION;
  return TLS1_2_VERSION;
}
int alpn_select(SSL*, const unsigned char** out, unsigned char* outlen, const unsigned char* in, unsigned inlen, void* arg) {
  const bool h2 = arg != nullptr;
  const unsigned char* http11 = nullptr;
  for (unsigned i = 0; i < inlen;) {
    const unsigned len = in[i];
    if (i + 1 + len > inlen) break;
    const unsigned char* p = in + i + 1;
    if (h2 && len == 2 && std::memcmp(p, "h2", 2) == 0) {
      *out = p;
      *outlen = 2;
      return SSL_TLSEXT_ERR_OK;
    }
    if (len == 8 && std::memcmp(p, "http/1.1", 8) == 0) http11 = p;
    i += 1 + len;
  }
  if (http11 != nullptr) {
    *out = http11;
    *outlen = 8;
    return SSL_TLSEXT_ERR_OK;
  }
  return SSL_TLSEXT_ERR_NOACK;
}
}  // namespace
#endif

void* server_tls_context(const ServerTlsOptions& t, bool h2, std::string& err) {
#ifdef OTL_HAVE_OPENSSL
  static std::mutex mu;
  static std::map<std::tuple<std::string, std::string, std::string, std::string, std::string, bool>, SSL_CTX*> cache;
  const auto key = std::make_tuple(t.cert_file, t.key_file, t.client_ca_file, t.min_version, t.max_version, h2);
  std::lock_guard<std::mutex> lk(mu);
  if (auto it = cache.find(key); it != cache.end()) return it->second;
  SSL_CTX* ctx = SSL_CTX_new(TLS_server_method());
  if (ctx == nullptr) {
    err = ssl_error("SSL_CTX_new");
    return nullptr;
  }
  SSL_CTX_set_min_proto_version(ctx, tls_version(t.min_version));
  if (!t.max_version.empty()) SSL_CTX_set_max_proto_version(ctx, tls_version(t.max_version));
  SSL_CTX_set_mode(ctx, SSL_MODE_ENABLE_PARTIAL_WRITE | SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER);
  if (SSL_CTX_use_certificate_chain_file(ctx, t.cert_file.c_str()) != 1 ||
      SSL_CTX_use_PrivateKey_file(ctx, t.key_file.c_str(), SSL_FILETYPE_PEM) != 1 || SSL_CTX_check_private_key(ctx) != 1) {
    err = ssl_error(("loading server certificate " + t.cert_file).c_str());
    SSL_CTX_free(ctx);
    return nullptr;
  }
  if (!t.client_ca_file.empty()) {
    if (SSL_CTX_load_verify_locations(ctx, t.client_ca_file.c_str(), nullptr) != 1) {
      err = ssl_error(("loading client CA " + t.client_ca_file).c_str());
      SSL_CTX_free(ctx);
      return nullptr;
    }
    SSL_CTX_set_verify(ctx, SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, nullptr);
  }
  SSL_CTX_set_alpn_select_cb(ctx, alpn_select, h2 ? reinterpret_cast<void*>(1) : nullptr);
  cache[key] = ctx;
  return ctx;
#else
  (void)t;
  (void)h2;
  err = "TLS requested but this build has no OpenSSL";
  return nullptr;
#endif
}

void* tls_server_new(void* ctx, int fd) {
#ifdef OTL_HAVE_OPENSSL
  SSL* ssl = SSL_new(static_cast<SSL_CTX*>(ctx));
  if (ssl == nullptr) return nullptr;
  SSL_set_fd(ssl, fd);
  SSL_set_accept_state(ssl);
  return ssl;
#else
  (void)ctx;
  (void)fd;
  return nullptr;
#endif
}

ssize_t tls_read(void* s, void* buf, size_t n, int& want) {
#ifdef OTL_HAVE_OPENSSL
  SSL* ssl = static_cast<SSL*>(s);
  ERR_clear_error();
  const int r = SSL_read(ssl, buf, static_cast<int>(std::min<size_t>(n, 1 << 30)));
  if (r > 0) return r;
  const int e = SSL_get_error(ssl, r);
  want = e == SSL_ERROR_WANT_READ ? 1 : e == SSL_ERROR_WANT_WRITE ? 2 : 0;
  if (e == SSL_ERROR_ZERO_RETURN) return 0;
  if (e == SSL_ERROR_SYSCALL && r == 0) return 0;
  return -1;
#else
  (void)s, (void)buf, (void)n;
  want = 0;
  return -1;
#endif
}

ssize_t tls_write(void* s, const void* buf, size_t n, int& want) {
#ifdef OTL_HAVE_OPENSSL
  SSL* ssl = static_cast<SSL*>(s);
  ERR_clear_error();
  const int r = SSL_write(ssl, buf, static_cast<int>(std::min<size_t>(n, 1 << 30)));
  if (r > 0) return r;
  const int e = SSL_get_error(ssl, r);
  want = e == SSL_ERROR_WANT_READ ? 1 : e == SSL_ERROR_WANT_WRITE ? 2 : 0;
  return -1;
#else
  (void)s, (void)buf, (void)n;
  want = 0;
  return -1;
#endif
}

size_t tls_pending(void* s) {
#ifdef OTL_HAVE_OPENSSL
  return static_cast<size_t>(SSL_pending(static_cast<SSL*>(s)));
#else
  (void)s;
  return 0;
#endif
}

void tls_close(void* s) {
#ifdef OTL_HAVE_OPENSSL
  if (s == nullptr) return;
  SSL_shutdown(static_cast<SSL*>(s));
  SSL_free(static_cast<SSL*>(s));
#else
  (void)s;
#endif
}

bool tls_available() {
#ifdef OTL_HAVE_OPENSSL
  return true;
#else
  return false;
#endif
}

bool prepare_tls(const TlsOptions& tls, std::string& err) {
#ifdef OTL_HAVE_OPENSSL
  return context_for(tls, err) != nullptr;
#else
  (void)tls;
  err = "TLS requested but this build has no OpenSSL";
  return false;
#endif
}

std::unique_ptr<Stream> Stream::connect(const std::string& host, int port, int timeout_ms, const TlsOptions& tls,
                                        std::string& err) {
  std::unique_ptr<Stream> s(new Stream());
  s->fd_ = connect_tcp(host, port, timeout_ms, err);
  if (s->fd_ < 0) return nullptr;
  if (!tls.enabled) return s;
#ifdef OTL_HAVE_OPENSSL
  SSL_CTX* ctx = context_for(tls, err);
  if (ctx == nullptr) return nullptr;
  SSL* ssl = SSL_new(ctx);
  s->ssl_ = ssl;
  SSL_set_fd(ssl, s->fd_);
  const std::string name = tls.server_name.empty() ? host : tls.server_name;
  SSL_set_tlsext_host_name(ssl, name.c_str());
  if (!tls.insecure_skip_verify) SSL_set1_host(ssl, name.c_str());  // hostname (or IP) verification
  ERR_clear_error();
  if (SSL_connect(ssl) != 1) {
    const long vr = SSL_get_verify_result(ssl);
    err = vr != X509_V_OK ? std::string("TLS certificate verification failed: ") + X509_verify_cert_error_string(vr)
                          : ssl_error("TLS handshake failed");
    return nullptr;
  }
  return s;
#else
  err = "TLS requested but this build has no OpenSSL";
  return nullptr;
#endif
}

Stream::~Stream() {
#ifdef OTL_HAVE_OPENSSL
  if (ssl_ != nullptr) {
    SSL_shutdown(static_cast<SSL*>(ssl_));
    SSL_free(static_cast<SSL*>(ssl_));
  }
#endif
  if (fd_ >= 0) ::close(fd_);
}

std::string Stream::alpn() const {
#ifdef OTL_HAVE_OPENSSL
  if (ssl_ != nullptr) {
    const unsigned char* p = nullptr;
    unsigned n = 0;
    SSL_get0_alpn_selected(static_cast<SSL*>(ssl_), &p, &n);
    return std::string(reinterpret_cast<const char*>(p), n);
  }
#endif
  return {};
}

bool Stream::write_all(iovec* iov, int count, std::string& err) {
  if (ssl_ == nullptr) return net::write_all(fd_, iov, count, err);
#ifdef OTL_HAVE_OPENSSL
  for (int i = 0; i < count; ++i) {
    const char* p = static_cast<const char*>(iov[i].iov_base);
    size_t left = iov[i].iov_len;
    while (left > 0) {
      const int chunk = static_cast<int>(std::min<size_t>(left, 1 << 20));
      const int n = SSL_write(static_cast<SSL*>(ssl_), p, chunk);
      if (n <= 0) {
        err = ssl_error("TLS write");
        return false;
      }
      p += n;
      left -= static_cast<size_t>(n);
    }
  }
  return true;
#else
  return false;
#endif
}

ssize_t Stream::read(void* buf, size_t n, std::string& err) {
  if (ssl_ == nullptr) {
    while (true) {
      const ssize_t r = ::recv(fd_, buf, n, 0);
      if (r >= 0) return r;
      if (errno == EINTR) continue;
      err = (errno == EAGAIN || errno == EWOULDBLOCK) ? "response timed out" : std::strerror(errno);
      return -1;
    }
  }
#ifdef OTL_HAVE_OPENSSL
  const int r = SSL_read(static_cast<SSL*>(ssl_), buf, static_cast<int>(std::min<size_t>(n, 1 << 30)));
  if (r > 0) return r;
  const int e = SSL_get_error(static_cast<SSL*>(ssl_), r);
  if (e == SSL_ERROR_ZERO_RETURN) return 0;
  if (e == SSL_ERROR_SYSCALL && (errno == EAGAIN || errno == EWOULDBLOCK)) err = "response timed out";
  else if (e == SSL_ERROR_SYSCALL && r == 0) return 0;  // peer closed without close_notify
  else err = ssl_error("TLS read");
  return -1;
#else
  return -1;
#endif
}

}  // namespace otl::net
