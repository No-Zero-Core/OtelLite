#pragma once

// Blocking client connections, plain TCP or TLS (OpenSSL), shared by the HTTP/1.1 and HTTP/2
// clients.

#include <sys/types.h>
#include <sys/uio.h>

#include <memory>
#include <string>

namespace otl::net {

struct TlsOptions {
  bool enabled = false;
  bool insecure_skip_verify = false;  // accept any certificate (testing only)
  std::string ca_file;                // trust these CAs instead of the system's
  std::string cert_file, key_file;    // client certificate (mutual TLS)
  std::string server_name;            // SNI / verification name override
  std::string alpn;                   // e.g. "h2" for gRPC
};

bool tls_available();

// ---- server side (receivers) ----
struct ServerTlsOptions {
  std::string cert_file, key_file;
  std::string client_ca_file;  // set: require and verify client certificates (mutual TLS)
  std::string min_version = "1.2", max_version;
};
// A server context (cached per settings). With h2, ALPN offers "h2" (gRPC) as well as http/1.1.
void* server_tls_context(const ServerTlsOptions& t, bool h2, std::string& err);
// Per-connection TLS on a non-blocking socket. read/write return bytes, 0 when the peer closed, or
// -1 with `want` set to 1 (wait for readable), 2 (wait for writable) or 0 (a hard error).
void* tls_server_new(void* ctx, int fd);
ssize_t tls_read(void* ssl, void* buf, size_t n, int& want);
ssize_t tls_write(void* ssl, const void* buf, size_t n, int& want);
size_t tls_pending(void* ssl);
void tls_close(void* ssl);
// Loads the certificates `tls` names into a cached client context, so configuration errors (a
// missing CA file, a key that doesn't match its certificate) surface before the first connection.
bool prepare_tls(const TlsOptions& tls, std::string& err);

// Connects with a timeout and returns a blocking socket with TCP_NODELAY, SIGPIPE suppressed and
// send/receive timeouts set, or -1 with `err` filled in.
int connect_tcp(const std::string& host, int port, int timeout_ms, std::string& err);

// Writes every byte of the iovec array (adjusting it as it goes). False on error or timeout.
bool write_all(int fd, iovec* iov, int count, std::string& err);

// A connected stream: TCP, optionally wrapped in TLS.
class Stream {
 public:
  static std::unique_ptr<Stream> connect(const std::string& host, int port, int timeout_ms, const TlsOptions& tls,
                                         std::string& err);
  ~Stream();
  Stream(const Stream&) = delete;
  Stream& operator=(const Stream&) = delete;

  bool write_all(iovec* iov, int count, std::string& err);
  // >0: bytes read; 0: the peer closed; <0: error or timeout (see err).
  ssize_t read(void* buf, size_t n, std::string& err);
  bool is_tls() const { return ssl_ != nullptr; }
  std::string alpn() const;  // the negotiated protocol, if any

 private:
  Stream() = default;
  int fd_ = -1;
  void* ssl_ = nullptr;  // SSL*, when TLS
};

}  // namespace otl::net
