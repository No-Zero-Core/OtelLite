#pragma once

// Multi-threaded HTTP/1.1 server. An acceptor thread hands each new connection to the worker with
// the fewest connections; each worker runs its own event loop, and handlers run on the worker that
// owns the connection, so per-worker state (batchers, scratch buffers) needs no locks.

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "grpc.hpp"
#include "net.hpp"

namespace otl {

struct HttpRequest {
  std::string_view method, path, content_type, content_encoding;
  const uint8_t* body = nullptr;
  size_t body_size = 0;
  int listener = 0;          // index of the address it arrived on (0 = primary, then also_listen)
  std::string_view peer_ip{};
  std::string_view raw_head;  // the request line and headers, for handlers that need other headers
};

struct HttpResponse {
  int status = 200;
  std::string_view content_type;  // must point at storage that outlives the handler call
  std::string body;
  std::string extra_headers;  // complete "Name: value\r\n" lines
  bool close = false;
  void reset() {
    status = 200;
    content_type = {};
    body.clear();
    extra_headers.clear();
    close = false;
  }
};

// Settings of one listening address (all optional).
struct ListenerOptions {
  bool capture_peer = false;
  bool tls = false;
  net::ServerTlsOptions tls_options;
  size_t max_body = 0;                // 0: the server's max_body
  int64_t idle_timeout_ms = 0;        // 0: the server's idle_timeout_ms
  int64_t read_header_timeout_ms = 0; // a request head must arrive within this
  int64_t write_timeout_ms = 0;       // a response must drain within this
  uint32_t max_concurrent_streams = 0;  // HTTP/2 (0: 256)
  int64_t max_connection_age_ms = 0;    // HTTP/2: GOAWAY after this long (gRPC keepalive server_parameters)
  int64_t max_connection_age_grace_ms = 0;
  int64_t max_connection_idle_ms = 0;   // HTTP/2: GOAWAY after this long without streams
};

struct HttpServerConfig {
  std::string host = "127.0.0.1";
  int port = 0;
  int workers = 1;
  size_t max_body = 20u << 20;
  size_t max_head = 64u << 10;
  int tick_ms = 50;
  int64_t idle_timeout_ms = 120000;
  std::vector<std::string> also_listen;  // more "host:port" (or "unix:/path") addresses, same workers
  std::vector<ListenerOptions> listeners;  // per listener (primary first); missing entries: defaults
};

class HttpServer {
 public:
  using Handler = std::function<void(int worker, const HttpRequest&, HttpResponse&)>;
  using Tick = std::function<void(int worker, int64_t now_ns)>;

  HttpServer(HttpServerConfig cfg, Handler handler, Tick tick = nullptr);
  ~HttpServer();
  HttpServer(const HttpServer&) = delete;
  HttpServer& operator=(const HttpServer&) = delete;

  bool start(std::string* err);
  void stop();  // stops accepting, closes connections, joins workers
  int port() const { return port_; }
  const std::vector<int>& ports() const { return ports_; }  // primary first, then also_listen
  // Enables HTTP/2 (h2c) for gRPC: connections that open with the HTTP/2 preface go to this handler.
  void set_grpc_handler(GrpcHandler h) { grpc_ = std::move(h); }
  // Open connections per worker (for tests and diagnostics).
  std::vector<int> worker_connections() const;

 private:
  struct Loop;
  struct Inbox;
  void accept_loop();
  void dispatch(int fd, int listener);

  HttpServerConfig cfg_;
  Handler handler_;
  Tick tick_;
  GrpcHandler grpc_;
  std::vector<int> listen_fds_;
  std::vector<int> ports_;
  int port_ = 0;
  bool open_listener(const std::string& host, int port, std::string* err);
  bool open_unix_listener(const std::string& path, std::string* err);
  const ListenerOptions& opts(int listener) const;
  std::vector<void*> tls_ctx_;  // per listener (null: plaintext)
  ListenerOptions default_opts_;
  std::atomic<bool> stop_{false};
  std::vector<std::unique_ptr<Inbox>> inboxes_;  // one per worker
  std::vector<std::thread> threads_;
  std::thread acceptor_;
  int stop_r_ = -1, stop_w_ = -1;  // wakes the acceptor promptly on stop()
  unsigned next_ = 0;              // rotating tie-break for dispatch
};

}  // namespace otl
