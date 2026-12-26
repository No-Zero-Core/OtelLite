#include "http_server.hpp"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <mutex>

#include "bytebuf.hpp"
#include "h2.hpp"
#include "http.hpp"
#include "poller.hpp"
#include "util.hpp"

namespace otl {
namespace {

#ifdef MSG_NOSIGNAL
constexpr int kSendFlags = MSG_NOSIGNAL;
#else
constexpr int kSendFlags = 0;
#endif

constexpr size_t kScratch = 256 * 1024;    // per-worker read buffer
constexpr size_t kKeepConnBuf = 64 * 1024;  // larger per-connection buffers are freed when idle
constexpr size_t kMaxSpare = 32u << 20;     // each worker keeps one large body buffer up to this size

bool set_nonblocking(int fd) {
  const int fl = fcntl(fd, F_GETFL, 0);
  return fl >= 0 && fcntl(fd, F_SETFL, fl | O_NONBLOCK) == 0;
}

// A connection only owns a buffer while it holds a partial request; complete requests are parsed
// straight out of the worker's shared scratch buffer, so idle connections cost almost nothing.
struct Conn {
  std::string peer_ip;
  int fd = -1;
  int listener = 0;
  size_t index = 0;
  ByteBuf in;  // unprocessed bytes, always starting at a request boundary
  std::string out;
  size_t wpos = 0;
  http::RequestHead head;
  bool head_known = false;
  bool continue_sent = false;
  bool close_after_write = false;
  bool writing = false;
  bool dead = false;
  bool peer_closed = false;
  bool discard_input = false;  // error response: drain the rest of the request before closing
  bool lingering = false;      // write side shut down, reading and discarding until EOF
  bool sniffed = false;        // protocol decided (HTTP/1.1, or HTTP/2 after the preface)
  std::unique_ptr<h2::Session> h2;
  int64_t linger_until = 0;
  int64_t last_active = 0;
  int64_t created = 0;
  int64_t head_started = 0;    // first byte of a pending request head (read_header_timeout)
  int64_t write_started = 0;   // when output started waiting for the socket (write_timeout)
  int64_t closing_at = 0;      // HTTP/2: close after a GOAWAY's grace period
  void* ssl = nullptr;         // TLS connection (receivers with tls)
  bool tls_read_wants_write = false;
};

// Socket I/O for plaintext or TLS connections; -1 with errno EAGAIN when the call would block.
ssize_t conn_recv(Conn* c, void* buf, size_t n) {
  if (c->ssl == nullptr) return ::recv(c->fd, buf, n, 0);
  int want = 0;
  const ssize_t r = net::tls_read(c->ssl, buf, n, want);
  if (r >= 0) {
    c->tls_read_wants_write = false;
    return r;
  }
  c->tls_read_wants_write = want == 2;
  errno = want != 0 ? EAGAIN : ECONNRESET;
  return -1;
}

ssize_t conn_send(Conn* c, const void* buf, size_t n) {
  if (c->ssl == nullptr) return ::send(c->fd, buf, n, kSendFlags);
  int want = 0;
  const ssize_t r = net::tls_write(c->ssl, buf, n, want);
  if (r >= 0) return r;
  errno = want != 0 ? EAGAIN : ECONNRESET;
  return -1;
}

constexpr int64_t kLingerNs = 2'000'000'000;

}  // namespace

// New connections waiting to be picked up by one worker. The acceptor writes a byte to the pipe
// only when the inbox goes from empty to non-empty; the worker drains the pipe and then takes
// everything in the inbox, so no wake-up is lost.
struct HttpServer::Inbox {
  std::mutex mu;
  std::vector<std::pair<int, int>> fds;  // (socket, listener index)
  int wake_r = -1;
  int wake_w = -1;
  std::atomic<int> conns{0};  // open connections owned by the worker (for least-loaded dispatch)
  ~Inbox() {
    for (const auto& f : fds) ::close(f.first);
    if (wake_r >= 0) ::close(wake_r);
    if (wake_w >= 0) ::close(wake_w);
  }
};

struct HttpServer::Loop {
  HttpServer& srv;
  const int idx;
  Inbox& inbox;
  Poller poller;
  std::vector<Conn*> conns;
  std::vector<Conn*> dead;
  std::vector<std::pair<int, int>> incoming;
  HttpResponse resp;
  ByteBuf scratch;
  ByteBuf chunked;
  ByteBuf big_spare;  // reused for large request bodies instead of malloc/free (and page faults) each time
  char wake_tag = 0;

  Loop(HttpServer& s, int i) : srv(s), idx(i), inbox(*s.inboxes_[static_cast<size_t>(i)]) { scratch.reserve(kScratch); }
  ~Loop() {
    for (Conn* c : conns) {
      if (c->ssl) net::tls_close(c->ssl);
      ::close(c->fd);
      delete c;
    }
    for (Conn* c : dead) delete c;
  }

  void run() {
    if (!poller.ok() || !poller.add_read(inbox.wake_r, &wake_tag)) {
      logf("error", "http worker %d: cannot set up event loop", idx);
      return;
    }
    std::vector<Poller::Event> evs(256);
    const int64_t tick_ns = static_cast<int64_t>(srv.cfg_.tick_ms) * 1000000;
    int64_t next_tick = mono_ns() + tick_ns;
    int64_t next_idle_scan = mono_ns() + 1000000000;
    while (!srv.stop_.load(std::memory_order_relaxed)) {
      int64_t now = mono_ns();
      const int timeout_ms = static_cast<int>(std::max<int64_t>(0, (next_tick - now + 999999) / 1000000));
      const int n = poller.wait(evs.data(), static_cast<int>(evs.size()), timeout_ms);
      now = mono_ns();
      for (int i = 0; i < n; ++i) {
        const Poller::Event& e = evs[i];
        if (e.udata == &wake_tag) {
          take_incoming(now);
          continue;
        }
        Conn* c = static_cast<Conn*>(e.udata);
        if (c->dead) continue;
        if (e.readable || (e.writable && c->tls_read_wants_write)) on_read(c, now);
        if (!c->dead && e.writable) flush(c);
        if (!c->dead && e.eof && !e.readable && !e.writable) close_conn(c);
      }
      reap();
      if (now >= next_tick) {
        if (srv.tick_) srv.tick_(idx, now);
        next_tick = now + tick_ns;
      }
      if (now >= next_idle_scan) {
        next_idle_scan = now + 1000000000;
        for (size_t i = conns.size(); i-- > 0;) {
          Conn* c = conns[i];
          const ListenerOptions& o = srv.opts(c->listener);
          const int64_t idle = (o.idle_timeout_ms > 0 ? o.idle_timeout_ms : srv.cfg_.idle_timeout_ms) * 1000000;
          bool close = now - c->last_active > idle || (c->lingering && now > c->linger_until) ||
                       (c->closing_at != 0 && now >= c->closing_at);
          if (o.read_header_timeout_ms > 0 && c->head_started != 0 && !c->head_known &&
              now - c->head_started > o.read_header_timeout_ms * 1000000)
            close = true;
          if (o.write_timeout_ms > 0 && c->write_started != 0 && now - c->write_started > o.write_timeout_ms * 1000000) close = true;
          if (close) {
            close_conn(c);
            continue;
          }
          // gRPC keepalive server parameters: retire old (or idle) HTTP/2 connections with a GOAWAY.
          if (c->h2 && c->closing_at == 0 &&
              ((o.max_connection_age_ms > 0 && now - c->created > o.max_connection_age_ms * 1000000) ||
               (o.max_connection_idle_ms > 0 && now - c->last_active > o.max_connection_idle_ms * 1000000))) {
            c->h2->goaway(c->out);
            c->closing_at = now + std::max<int64_t>(o.max_connection_age_grace_ms, 1000) * 1000000;
            flush(c);
          }
        }
        reap();
      }
    }
  }

  void reap() {
    for (Conn* c : dead) delete c;
    dead.clear();
  }

  void take_incoming(int64_t now) {
    char drain[256];
    while (::read(inbox.wake_r, drain, sizeof drain) > 0) {
    }
    {
      std::lock_guard<std::mutex> lk(inbox.mu);
      incoming.swap(inbox.fds);
    }
    for (const auto& [fd, listener] : incoming) {
      Conn* c = new Conn;
      c->fd = fd;
      c->listener = listener;
      if (srv.opts(listener).capture_peer) {
        sockaddr_storage address{};
        socklen_t len = sizeof address;
        char host[NI_MAXHOST];
        auto* addr = reinterpret_cast<sockaddr*>(&address);
        if (::getpeername(fd, addr, &len) == 0 && (addr->sa_family == AF_INET || addr->sa_family == AF_INET6) &&
            ::getnameinfo(addr, len, host, sizeof host, nullptr, 0, NI_NUMERICHOST) == 0)
          c->peer_ip = host;
      }
      c->last_active = now;
      c->created = now;
      if (static_cast<size_t>(listener) < srv.tls_ctx_.size() && srv.tls_ctx_[static_cast<size_t>(listener)] != nullptr) {
        c->ssl = net::tls_server_new(srv.tls_ctx_[static_cast<size_t>(listener)], fd);
        if (!c->ssl) {
          ::close(fd);
          inbox.conns.fetch_sub(1);
          delete c;
          continue;
        }
      }
      c->index = conns.size();
      conns.push_back(c);
      if (!poller.add(fd, c)) close_conn(c);
    }
    incoming.clear();
  }

  // Grows a connection's buffer to hold a whole body, reusing the worker's spare large buffer.
  void reserve_body(Conn* c, size_t total) {
    if (total <= c->in.capacity()) return;
    if (big_spare.capacity() >= total) {
      big_spare.clear();
      big_spare.append(c->in.data(), c->in.size());
      std::swap(c->in, big_spare);
      big_spare.release();  // now holds the connection's old, small buffer
    } else {
      c->in.reserve(total);
    }
  }

  // An emptied large buffer becomes the worker's spare (keeping the larger of the two).
  void recycle(Conn* c) {
    if (c->in.capacity() <= kKeepConnBuf) return;
    if (c->in.capacity() <= kMaxSpare && c->in.capacity() > big_spare.capacity()) big_spare = std::move(c->in);
    else c->in.release();
  }

  void on_read(Conn* c, int64_t now) {
    c->last_active = now;
    if (c->lingering) {  // after an error response: swallow input so the close does not send RST
      for (int iter = 0; iter < 16; ++iter) {
        const ssize_t r = conn_recv(c, scratch.data(), scratch.capacity());
        if (r > 0) continue;
        if (r < 0 && errno == EINTR) continue;
        if (r < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return;
        break;
      }
      close_conn(c);
      return;
    }
    for (int iter = 0; iter < (c->ssl != nullptr ? 64 : 4) && !c->dead && !c->close_after_write; ++iter) {
      const bool direct = c->in.empty();
      size_t space;
      ssize_t r;
      if (direct) {
        space = scratch.capacity();
        r = conn_recv(c, scratch.data(), space);
      } else {
        size_t need = 16 * 1024;
        if (c->head_known && !c->head.chunked && c->head.content_length >= 0) {
          const size_t total = c->head.size + static_cast<size_t>(c->head.content_length);
          if (total > c->in.size()) need = std::max(need, total - c->in.size());
          if (c->in.spare() < need) reserve_body(c, c->in.size() + need);  // one buffer per body, reused
        } else if (c->in.spare() < need) {
          c->in.reserve(std::max(c->in.size() + need, c->in.capacity() * 2));
        }
        space = c->in.spare();
        r = conn_recv(c, c->in.tail(), space);
      }
      if (r == 0) {
        c->peer_closed = true;
        break;
      }
      if (r < 0) {
        if (errno == EINTR) continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK) break;
        close_conn(c);
        return;
      }
      const size_t got = static_cast<size_t>(r);
      if (direct) {
        const size_t used = process(c, reinterpret_cast<const char*>(scratch.data()), got);
        if (!c->dead && !c->close_after_write && used < got) c->in.append(scratch.data() + used, got - used);
      } else {
        c->in.commit(got);
        const size_t used = process(c, reinterpret_cast<const char*>(c->in.data()), c->in.size());
        c->in.consume_front(used);
        if (c->close_after_write) c->in.clear();
        if (c->in.empty()) recycle(c);
      }
      // Drained the socket for now (TLS: unless OpenSSL still holds decrypted bytes, which the
      // poller cannot see).
      if (got < space && !(c->ssl != nullptr && net::tls_pending(c->ssl) > 0)) break;
    }
    if (!c->dead && !c->in.empty() && !c->head_known && c->head_started == 0) c->head_started = now;
    if (c->in.empty() || c->head_known) c->head_started = 0;
    if (c->dead) return;
    flush(c);
    if (!c->dead && c->peer_closed) {
      if (c->wpos < c->out.size()) c->close_after_write = true;
      else close_conn(c);
    }
  }

  void send_continue(Conn* c) {
    if (c->head.expect_continue && !c->continue_sent) {
      c->out.append("HTTP/1.1 100 Continue\r\n\r\n");
      c->continue_sent = true;
    }
  }

  // Handles every complete request in [base, base+avail). Returns the bytes consumed.
  size_t process(Conn* c, const char* base, size_t avail) {
    if (!c->sniffed) {
      // HTTP/2 with prior knowledge (how OTLP/gRPC clients connect) opens with a fixed preface; no
      // HTTP/1.1 request can start with it, so one port can serve both protocols.
      const size_t k = std::min(avail, h2::kPreface.size());
      if (srv.grpc_ && std::memcmp(base, h2::kPreface.data(), k) == 0) {
        if (avail < h2::kPreface.size()) return 0;  // wait for the rest of the preface
        const ListenerOptions& o = srv.opts(c->listener);
        c->h2 = std::make_unique<h2::Session>(&srv.grpc_, idx, o.max_body > 0 ? o.max_body : srv.cfg_.max_body, c->listener,
                                              o.max_concurrent_streams);
        c->h2->peer_ip = c->peer_ip;
        c->h2->server_preface(c->out);
        c->sniffed = true;
        return h2::kPreface.size() + process_h2(c, base + h2::kPreface.size(), avail - h2::kPreface.size());
      }
      c->sniffed = true;
    }
    if (c->h2) return process_h2(c, base, avail);
    size_t used = 0;
    while (used < avail && !c->close_after_write) {
      const char* p = base + used;
      const size_t n = avail - used;
      if (!c->head_known) {
        const http::Parse r = http::parse_request_head(p, n, srv.cfg_.max_head, c->head);
        if (r == http::Parse::Incomplete) break;
        if (r != http::Parse::Ok) {
          fail(c, r == http::Parse::TooLarge ? 431 : r == http::Parse::Unsupported ? 501 : 400);
          return avail;
        }
        if (!c->head.chunked && c->head.content_length > static_cast<int64_t>(max_body(c))) {
          fail(c, 413);
          return avail;
        }
        c->head_known = true;
        c->continue_sent = false;
      }
      const uint8_t* body;
      size_t body_size, total;
      if (c->head.chunked) {
        size_t consumed = 0;
        const char* b = p + c->head.size;
        const size_t bn = n - c->head.size;
        http::Parse r = http::decode_chunked(b, bn, max_body(c), nullptr, consumed);
        if (r == http::Parse::Incomplete) {
          send_continue(c);
          break;
        }
        if (r != http::Parse::Ok) {
          fail(c, r == http::Parse::TooLarge ? 413 : 400);
          return avail;
        }
        chunked.clear();
        http::decode_chunked(b, bn, max_body(c), &chunked, consumed);
        body = chunked.data();
        body_size = chunked.size();
        total = c->head.size + consumed;
      } else {
        const size_t cl = c->head.content_length > 0 ? static_cast<size_t>(c->head.content_length) : 0;
        if (n < c->head.size + cl) {
          send_continue(c);
          break;
        }
        body = reinterpret_cast<const uint8_t*>(p) + c->head.size;
        body_size = cl;
        total = c->head.size + cl;
      }
      // The head may have been parsed from a buffer that has since moved: refresh its views.
      http::parse_request_head(p, n, srv.cfg_.max_head, c->head);
      HttpRequest req;
      req.method = c->head.method;
      req.path = c->head.path;
      req.content_type = c->head.content_type;
      req.content_encoding = c->head.content_encoding;
      req.body = body;
      req.body_size = body_size;
      req.listener = c->listener;
      req.peer_ip = c->peer_ip;
      req.raw_head = std::string_view(p, c->head.size);
      resp.reset();
      srv.handler_(idx, req, resp);
      const bool keep = c->head.keep_alive && !resp.close;
      http::append_response(c->out, resp.status, resp.content_type, resp.body, keep, resp.extra_headers);
      used += total;
      c->head_known = false;
      if (!keep) c->close_after_write = true;
    }
    return used;
  }

  size_t max_body(const Conn* c) const {
    const ListenerOptions& o = srv.opts(c->listener);
    return o.max_body > 0 ? o.max_body : srv.cfg_.max_body;
  }

  size_t process_h2(Conn* c, const char* base, size_t avail) {
    const ssize_t r = c->h2->process(reinterpret_cast<const uint8_t*>(base), avail, c->out);
    if (r < 0) {  // connection error: GOAWAY is queued
      c->close_after_write = true;
      return avail;
    }
    return static_cast<size_t>(r);
  }

  void fail(Conn* c, int status) {
    http::append_response(c->out, status, "text/plain", http::reason_phrase(status), false, {});
    c->close_after_write = true;
    c->discard_input = true;
    c->head_known = false;
  }

  void flush(Conn* c) {
    while (c->wpos < c->out.size()) {
      const ssize_t w = conn_send(c, c->out.data() + c->wpos, c->out.size() - c->wpos);
      if (w > 0) {
        c->wpos += static_cast<size_t>(w);
        continue;
      }
      if (w < 0 && errno == EINTR) continue;
      if (w < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
        if (c->write_started == 0) c->write_started = mono_ns();
        if (!c->writing) {
          poller.set_write(c->fd, c, true);
          c->writing = true;
        }
        return;
      }
      close_conn(c);
      return;
    }
    c->out.clear();
    c->wpos = 0;
    c->write_started = 0;
    if (c->writing) {
      poller.set_write(c->fd, c, false);
      c->writing = false;
    }
    if (!c->close_after_write) return;
    if (c->discard_input && !c->peer_closed && c->ssl == nullptr) {
      ::shutdown(c->fd, SHUT_WR);
      c->lingering = true;
      c->linger_until = mono_ns() + kLingerNs;
      c->in.release();
      return;
    }
    close_conn(c);
  }

  void close_conn(Conn* c) {
    if (c->dead) return;
    poller.remove(c->fd);
    if (c->ssl != nullptr) {
      net::tls_close(c->ssl);
      c->ssl = nullptr;
    }
    ::close(c->fd);
    c->dead = true;
    inbox.conns.fetch_sub(1, std::memory_order_relaxed);
    Conn* last = conns.back();
    conns[c->index] = last;
    last->index = c->index;
    conns.pop_back();
    dead.push_back(c);
  }
};

HttpServer::HttpServer(HttpServerConfig cfg, Handler handler, Tick tick)
    : cfg_(std::move(cfg)), handler_(std::move(handler)), tick_(std::move(tick)) {}

HttpServer::~HttpServer() { stop(); }

bool HttpServer::open_listener(const std::string& host, int port_num, std::string* err) {
  addrinfo hints{};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  hints.ai_flags = AI_PASSIVE | AI_NUMERICSERV;
  addrinfo* res = nullptr;
  const std::string port = std::to_string(port_num);
  const int rc = getaddrinfo(host.empty() ? nullptr : host.c_str(), port.c_str(), &hints, &res);
  if (rc != 0) {
    if (err) *err = std::string("resolve ") + host + ": " + gai_strerror(rc);
    return false;
  }
  int fd = -1, last_errno = 0;
  for (addrinfo* ai = res; ai != nullptr; ai = ai->ai_next) {
    fd = ::socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
    if (fd < 0) {
      last_errno = errno;
      continue;
    }
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    if (::bind(fd, ai->ai_addr, ai->ai_addrlen) == 0 && ::listen(fd, 4096) == 0) break;
    last_errno = errno;
    ::close(fd);
    fd = -1;
  }
  freeaddrinfo(res);
  if (fd < 0) {
    if (err) *err = "listen on " + host + ":" + port + ": " + std::strerror(last_errno);
    return false;
  }
  set_nonblocking(fd);
  sockaddr_storage ss{};
  socklen_t len = sizeof ss;
  getsockname(fd, reinterpret_cast<sockaddr*>(&ss), &len);
  ports_.push_back(ntohs(ss.ss_family == AF_INET6 ? reinterpret_cast<sockaddr_in6*>(&ss)->sin6_port
                                                  : reinterpret_cast<sockaddr_in*>(&ss)->sin_port));
  listen_fds_.push_back(fd);
  return true;
}

const ListenerOptions& HttpServer::opts(int listener) const {
  return static_cast<size_t>(listener) < cfg_.listeners.size() ? cfg_.listeners[static_cast<size_t>(listener)] : default_opts_;
}

bool HttpServer::open_unix_listener(const std::string& path, std::string* err) {
  const int fd = ::socket(AF_UNIX, SOCK_STREAM, 0);
  sockaddr_un sa{};
  sa.sun_family = AF_UNIX;
  if (fd < 0 || path.size() >= sizeof sa.sun_path) {
    if (err) *err = "unix socket " + path + ": " + (fd < 0 ? std::strerror(errno) : "path too long");
    if (fd >= 0) ::close(fd);
    return false;
  }
  std::memcpy(sa.sun_path, path.c_str(), path.size() + 1);
  ::unlink(path.c_str());
  if (::bind(fd, reinterpret_cast<sockaddr*>(&sa), sizeof sa) != 0 || ::listen(fd, 4096) != 0) {
    if (err) *err = "listen on unix:" + path + ": " + std::strerror(errno);
    ::close(fd);
    return false;
  }
  set_nonblocking(fd);
  ports_.push_back(0);
  listen_fds_.push_back(fd);
  return true;
}

bool HttpServer::start(std::string* err) {
  auto fail = [&] {
    for (int fd : listen_fds_) ::close(fd);
    listen_fds_.clear();
    ports_.clear();
    return false;
  };
  if (cfg_.host.rfind("unix:", 0) == 0 ? !open_unix_listener(cfg_.host.substr(5), err) : !open_listener(cfg_.host, cfg_.port, err))
    return fail();
  for (const std::string& addr : cfg_.also_listen) {
    if (addr.rfind("unix:", 0) == 0) {
      if (!open_unix_listener(addr.substr(5), err)) return fail();
      continue;
    }
    std::string host;
    int port = 0;
    if (!split_host_port(addr, host, port)) {
      if (err) *err = "invalid listen address: " + addr;
      return fail();
    }
    if (!open_listener(host, port, err)) return fail();
  }
  port_ = ports_.front();
  tls_ctx_.assign(listen_fds_.size(), nullptr);
  for (size_t i = 0; i < listen_fds_.size(); ++i) {
    const ListenerOptions& o = opts(static_cast<int>(i));
    if (!o.tls) continue;
    std::string terr;
    tls_ctx_[i] = net::server_tls_context(o.tls_options, static_cast<bool>(grpc_), terr);
    if (tls_ctx_[i] == nullptr) {
      if (err) *err = terr;
      return fail();
    }
  }
  stop_ = false;
  const int workers = std::max(1, cfg_.workers);
  for (int i = 0; i < workers; ++i) {
    auto ib = std::make_unique<Inbox>();
    int p[2];
    if (::pipe(p) != 0) {
      if (err) *err = std::string("pipe: ") + std::strerror(errno);
      inboxes_.clear();
      return fail();
    }
    set_nonblocking(p[0]);
    set_nonblocking(p[1]);
    fcntl(p[0], F_SETFD, FD_CLOEXEC);
    fcntl(p[1], F_SETFD, FD_CLOEXEC);
    ib->wake_r = p[0];
    ib->wake_w = p[1];
    inboxes_.push_back(std::move(ib));
  }
  for (int i = 0; i < workers; ++i)
    threads_.emplace_back([this, i] {
      Loop loop(*this, i);
      loop.run();
    });
  int sp[2];
  if (::pipe(sp) == 0) {
    stop_r_ = sp[0];
    stop_w_ = sp[1];
  }
  acceptor_ = std::thread([this] { accept_loop(); });
  return true;
}

std::vector<int> HttpServer::worker_connections() const {
  std::vector<int> v;
  for (const auto& ib : inboxes_) v.push_back(ib->conns.load(std::memory_order_relaxed));
  return v;
}

// A single acceptor balances connections across workers. Letting every worker accept from the
// shared socket clumps connections onto whichever worker wakes first (3 of 10 workers sat idle
// under load), and OTLP clients keep connections open, so an early imbalance lasts.
void HttpServer::accept_loop() {
  std::vector<pollfd> pfds;
  for (int fd : listen_fds_) pfds.push_back({fd, POLLIN, 0});
  if (stop_r_ >= 0) pfds.push_back({stop_r_, POLLIN, 0});
  while (!stop_.load(std::memory_order_relaxed)) {
    if (::poll(pfds.data(), static_cast<nfds_t>(pfds.size()), 100) <= 0) continue;
    for (size_t i = 0; i < listen_fds_.size(); ++i) {
      if ((pfds[i].revents & POLLIN) == 0) continue;
      while (true) {
        const int fd = ::accept(listen_fds_[i], nullptr, nullptr);
        if (fd >= 0) {
          dispatch(fd, static_cast<int>(i));
          continue;
        }
        if (errno == EINTR) continue;
        if (errno == EMFILE || errno == ENFILE || errno == ENOBUFS || errno == ENOMEM) {
          logf("warn", "accept: %s; backing off", std::strerror(errno));
          std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        break;
      }
    }
  }
}

void HttpServer::dispatch(int fd, int listener) {
  set_nonblocking(fd);
  int one = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);  // (fails harmlessly on unix sockets)
#ifdef SO_NOSIGPIPE
  setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof one);
#endif
  const size_t n = inboxes_.size();
  size_t best = next_++ % n;
  int best_load = inboxes_[best]->conns.load(std::memory_order_relaxed);
  for (size_t k = 1; k < n && best_load > 0; ++k) {
    const size_t i = (best + k) % n;
    const int load = inboxes_[i]->conns.load(std::memory_order_relaxed);
    if (load < best_load) {
      best = i;
      best_load = load;
    }
  }
  Inbox& ib = *inboxes_[best];
  ib.conns.fetch_add(1, std::memory_order_relaxed);
  bool wake;
  {
    std::lock_guard<std::mutex> lk(ib.mu);
    wake = ib.fds.empty();
    ib.fds.emplace_back(fd, listener);
  }
  if (wake) {
    const char b = 1;
    (void)!::write(ib.wake_w, &b, 1);
  }
}

void HttpServer::stop() {
  stop_ = true;
  if (stop_w_ >= 0) (void)!::write(stop_w_, "x", 1);
  if (acceptor_.joinable()) acceptor_.join();
  for (int* fd : {&stop_r_, &stop_w_})
    if (*fd >= 0) {
      ::close(*fd);
      *fd = -1;
    }
  for (auto& t : threads_) t.join();
  threads_.clear();
  inboxes_.clear();  // closes wake pipes and any connections never picked up
  for (int fd : listen_fds_) ::close(fd);
  listen_fds_.clear();
}

}  // namespace otl
