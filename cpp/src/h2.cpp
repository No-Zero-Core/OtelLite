#include "h2.hpp"

#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>

#include "net.hpp"
#include "util.hpp"

namespace otl {

// ---- gRPC helpers -----------------------------------------------------------------------------

namespace grpc {

const char* export_path(Signal s) {
  switch (s) {
    case Signal::Traces: return "/opentelemetry.proto.collector.trace.v1.TraceService/Export";
    case Signal::Metrics: return "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export";
    case Signal::Logs: return "/opentelemetry.proto.collector.logs.v1.LogsService/Export";
    case Signal::Profiles: return "/opentelemetry.proto.collector.profiles.v1development.ProfilesService/Export";
  }
  return "/";
}

bool signal_from_export_path(std::string_view path, Signal& out) {
  for (Signal s : kAllSignals)
    if (path == export_path(s)) {
      out = s;
      return true;
    }
  return false;
}

std::string percent_encode(std::string_view s) {
  static const char* kHex = "0123456789ABCDEF";
  std::string out;
  for (unsigned char c : s) {
    if (c >= 0x20 && c <= 0x7E && c != '%') {
      out.push_back(static_cast<char>(c));
    } else {
      out.push_back('%');
      out.push_back(kHex[c >> 4]);
      out.push_back(kHex[c & 15]);
    }
  }
  return out;
}

std::string percent_decode(std::string_view s) {
  auto hex = [](char c) -> int {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
  };
  std::string out;
  for (size_t i = 0; i < s.size(); ++i) {
    if (s[i] == '%' && i + 2 < s.size() && hex(s[i + 1]) >= 0 && hex(s[i + 2]) >= 0) {
      out.push_back(static_cast<char>(hex(s[i + 1]) * 16 + hex(s[i + 2])));
      i += 2;
    } else {
      out.push_back(s[i]);
    }
  }
  return out;
}

}  // namespace grpc

namespace h2 {
namespace {

constexpr uint32_t kOurMaxFrame = 1u << 20;      // largest frame we accept (we advertise it)
constexpr int64_t kOurWindow = 1 << 24;          // per-stream and connection receive window
constexpr int64_t kReplenishAt = 1 << 20;        // return window credit in 1 MiB steps
constexpr size_t kMaxConcurrentStreams = 256;
constexpr size_t kMaxHeaderBlock = 64 * 1024;

uint32_t be32(const uint8_t* p) {
  return (uint32_t{p[0]} << 24) | (uint32_t{p[1]} << 16) | (uint32_t{p[2]} << 8) | p[3];
}
void put_be32(std::string& out, uint32_t v) {
  out.push_back(static_cast<char>(v >> 24));
  out.push_back(static_cast<char>(v >> 16));
  out.push_back(static_cast<char>(v >> 8));
  out.push_back(static_cast<char>(v));
}
void append_settings(std::string& out, std::initializer_list<std::pair<uint16_t, uint32_t>> params) {
  std::string p;
  for (const auto& [id, v] : params) {
    p.push_back(static_cast<char>(id >> 8));
    p.push_back(static_cast<char>(id));
    put_be32(p, v);
  }
  append_frame(out, kSettings, 0, 0, p);
}
void append_window_update(std::string& out, uint32_t stream, uint32_t increment) {
  std::string p;
  put_be32(p, increment & 0x7FFFFFFF);
  append_frame(out, kWindowUpdate, 0, stream, p);
}
void append_rst(std::string& out, uint32_t stream, uint32_t code) {
  std::string p;
  put_be32(p, code);
  append_frame(out, kRstStream, 0, stream, p);
}

// Strips padding (and the priority block on HEADERS). False if the lengths do not add up.
bool frame_payload(const FrameHeader& h, const uint8_t*& p, uint32_t& len) {
  len = h.length;
  size_t pad = 0;
  if (h.flags & kPadded) {
    if (len < 1) return false;
    pad = p[0];
    ++p;
    --len;
  }
  if (h.type == kHeaders && (h.flags & kPriorityFlag)) {
    if (len < 5) return false;
    p += 5;
    len -= 5;
  }
  if (pad > len) return false;
  len -= static_cast<uint32_t>(pad);
  return true;
}

std::string_view header_value(const std::vector<hpack::Header>& hs, std::string_view name) {
  for (const auto& h : hs)
    if (h.name == name) return h.value;
  return {};
}

// grpc-status-details-bin is a base64 google.rpc.Status; a RetryInfo detail is identified by its type URL.
bool has_retry_info(std::string_view b64) {
  std::string bin;
  uint32_t acc = 0;
  int bits = 0;
  for (char c : b64) {
    int v;
    if (c >= 'A' && c <= 'Z') v = c - 'A';
    else if (c >= 'a' && c <= 'z') v = c - 'a' + 26;
    else if (c >= '0' && c <= '9') v = c - '0' + 52;
    else if (c == '+' || c == '-') v = 62;
    else if (c == '/' || c == '_') v = 63;
    else continue;  // padding
    acc = (acc << 6) | static_cast<uint32_t>(v);
    bits += 6;
    if (bits >= 8) {
      bits -= 8;
      bin.push_back(static_cast<char>(acc >> bits));
    }
  }
  return bin.find("google.rpc.RetryInfo") != std::string::npos;
}

// Precomputed HPACK blocks for the common responses.
const std::string& ok_headers_block() {
  static const std::string b = [] {
    std::string s;
    hpack::encode_indexed(s, hpack::kStatus200);
    hpack::encode_literal(s, hpack::kContentType, "application/grpc");
    return s;
  }();
  return b;
}
const std::string& ok_trailers_block() {
  static const std::string b = [] {
    std::string s;
    hpack::encode_literal(s, "grpc-status", "0");
    return s;
  }();
  return b;
}

}  // namespace

void write_frame_header(uint8_t* b, uint32_t length, uint8_t type, uint8_t flags, uint32_t stream) {
  b[0] = static_cast<uint8_t>(length >> 16);
  b[1] = static_cast<uint8_t>(length >> 8);
  b[2] = static_cast<uint8_t>(length);
  b[3] = type;
  b[4] = flags;
  b[5] = static_cast<uint8_t>((stream >> 24) & 0x7F);
  b[6] = static_cast<uint8_t>(stream >> 16);
  b[7] = static_cast<uint8_t>(stream >> 8);
  b[8] = static_cast<uint8_t>(stream);
}

void append_frame(std::string& out, uint8_t type, uint8_t flags, uint32_t stream, std::string_view payload) {
  uint8_t hdr[9];
  write_frame_header(hdr, static_cast<uint32_t>(payload.size()), type, flags, stream);
  out.append(reinterpret_cast<const char*>(hdr), 9);
  out.append(payload);
}

// ---- server session -----------------------------------------------------------------------------

struct Session::Stream {
  uint32_t id = 0;
  std::string path, content_type, encoding;
  std::vector<std::pair<std::string, std::string>> headers;  // regular (non-pseudo) request headers
  ByteBuf data;
  int64_t unacked = 0;
  bool too_large = false;
};

Session::Session(const GrpcHandler* handler, int worker, size_t max_message, int listener, uint32_t max_streams)
    : handler_(handler), worker_(worker), max_message_(max_message), listener_(listener),
      max_streams_(max_streams > 0 ? max_streams : static_cast<uint32_t>(kMaxConcurrentStreams)) {}
Session::~Session() = default;

void Session::goaway(std::string& out) {
  std::string p;
  for (int i = 3; i >= 0; --i) p.push_back(static_cast<char>((last_stream_ >> (8 * i)) & 0xFF));
  for (int i = 0; i < 4; ++i) p.push_back(0);  // NO_ERROR
  append_frame(out, kGoaway, 0, 0, p);
}

void Session::server_preface(std::string& out) const {
  append_settings(out, {{kSettingsMaxConcurrentStreams, max_streams_},
                        {kSettingsInitialWindowSize, static_cast<uint32_t>(kOurWindow)},
                        {kSettingsMaxFrameSize, kOurMaxFrame}});
  append_window_update(out, 0, static_cast<uint32_t>(kOurWindow - 65535));
}

Session::Stream* Session::find(uint32_t id) {
  for (auto& s : streams_)
    if (s->id == id) return s.get();
  return nullptr;
}

void Session::erase(uint32_t id) {
  for (size_t i = 0; i < streams_.size(); ++i)
    if (streams_[i]->id == id) {
      streams_[i] = std::move(streams_.back());
      streams_.pop_back();
      return;
    }
}

bool Session::connection_error(uint32_t code, std::string& out) {
  std::string p;
  put_be32(p, last_stream_);
  put_be32(p, code);
  append_frame(out, kGoaway, 0, 0, p);
  return false;
}

ssize_t Session::process(const uint8_t* p, size_t n, std::string& out) {
  size_t used = 0;
  while (n - used >= 9) {
    const FrameHeader h = read_frame_header(p + used);
    if (h.length > kOurMaxFrame) {
      connection_error(kFrameSizeError, out);
      return -1;
    }
    if (n - used < 9 + static_cast<size_t>(h.length)) break;
    if (!on_frame(h, p + used + 9, out)) return -1;
    used += 9 + h.length;
  }
  return static_cast<ssize_t>(used);
}

bool Session::on_frame(const FrameHeader& h, const uint8_t* p, std::string& out) {
  if (cont_stream_ != 0 && h.type != kContinuation) return connection_error(kProtocolError, out);
  switch (h.type) {
    case kSettings: {
      if (h.stream != 0) return connection_error(kProtocolError, out);
      if (h.flags & kAck) return h.length == 0 || connection_error(kFrameSizeError, out);
      if (h.length % 6 != 0) return connection_error(kFrameSizeError, out);
      for (uint32_t i = 0; i < h.length; i += 6) {
        const uint16_t id = static_cast<uint16_t>((p[i] << 8) | p[i + 1]);
        const uint32_t v = be32(p + i + 2);
        if (id == kSettingsInitialWindowSize && v > 0x7FFFFFFF) return connection_error(kFlowControlError, out);
        if (id == kSettingsMaxFrameSize && (v < 16384 || v > 16777215)) return connection_error(kProtocolError, out);
        if (id == kSettingsEnablePush && v > 1) return connection_error(kProtocolError, out);
      }
      append_frame(out, kSettings, kAck, 0, {});
      return true;
    }
    case kPing:
      if (h.stream != 0) return connection_error(kProtocolError, out);
      if (h.length != 8) return connection_error(kFrameSizeError, out);
      if (!(h.flags & kAck)) append_frame(out, kPing, kAck, 0, {reinterpret_cast<const char*>(p), 8});
      return true;
    case kWindowUpdate:
      // Our responses are a few bytes, well inside any window, so send credit is not tracked.
      if (h.length != 4) return connection_error(kFrameSizeError, out);
      return true;
    case kPriority:
      return h.length == 5 || connection_error(kFrameSizeError, out);
    case kRstStream:
      if (h.stream == 0) return connection_error(kProtocolError, out);
      erase(h.stream);
      return true;
    case kGoaway:
      goaway_ = true;
      return true;
    case kPushPromise:
      return connection_error(kProtocolError, out);  // clients must not push
    case kHeaders: {
      if (h.stream == 0 || (h.stream & 1) == 0) return connection_error(kProtocolError, out);
      uint32_t len;
      if (!frame_payload(h, p, len)) return connection_error(kProtocolError, out);
      if (find(h.stream) == nullptr) {  // a new stream (otherwise: trailers on an open one)
        if (h.stream <= last_stream_) return connection_error(kProtocolError, out);
        last_stream_ = h.stream;
        if (streams_.size() >= max_streams_) {
          append_rst(out, h.stream, kRefusedStream);
          // The block must still be decoded to keep the HPACK table in sync.
        } else {
          auto s = std::make_unique<Stream>();
          s->id = h.stream;
          streams_.push_back(std::move(s));
        }
      }
      block_.assign(reinterpret_cast<const char*>(p), len);
      if (h.flags & kEndHeaders) return on_header_block(h.stream, (h.flags & kEndStream) != 0, out);
      cont_stream_ = h.stream;
      cont_end_stream_ = (h.flags & kEndStream) != 0;
      return true;
    }
    case kContinuation:
      if (h.stream == 0 || h.stream != cont_stream_) return connection_error(kProtocolError, out);
      block_.append(reinterpret_cast<const char*>(p), h.length);
      if (block_.size() > kMaxHeaderBlock) return connection_error(kProtocolError, out);
      if (h.flags & kEndHeaders) {
        cont_stream_ = 0;
        return on_header_block(h.stream, cont_end_stream_, out);
      }
      return true;
    case kData: {
      if (h.stream == 0) return connection_error(kProtocolError, out);
      conn_unacked_ += h.length;  // flow control counts the whole frame, padding included
      Stream* s = find(h.stream);
      uint32_t len;
      if (!frame_payload(h, p, len)) return connection_error(kProtocolError, out);
      if (s != nullptr) {
        if (!s->too_large) {
          if (s->data.size() + len > max_message_ + 5) {
            s->too_large = true;
            s->data.release();
          } else {
            s->data.append(p, len);
          }
        }
        s->unacked += h.length;
        if (h.flags & kEndStream) {
          dispatch(*s, out);
          erase(h.stream);
        } else if (s->unacked >= kReplenishAt) {
          append_window_update(out, h.stream, static_cast<uint32_t>(s->unacked));
          s->unacked = 0;
        }
      }
      if (conn_unacked_ >= kReplenishAt) {
        append_window_update(out, 0, static_cast<uint32_t>(conn_unacked_));
        conn_unacked_ = 0;
      }
      return true;
    }
    default:
      return true;  // unknown frame types are ignored
  }
}

bool Session::on_header_block(uint32_t id, bool end_stream, std::string& out) {
  headers_.clear();
  if (!dec_.decode(reinterpret_cast<const uint8_t*>(block_.data()), block_.size(), headers_))
    return connection_error(kCompressionError, out);
  Stream* s = find(id);
  if (s == nullptr) return true;  // refused stream
  if (s->path.empty()) {          // request headers (a second block would be trailers)
    s->path = std::string(header_value(headers_, ":path"));
    s->content_type = std::string(header_value(headers_, "content-type"));
    s->encoding = std::string(header_value(headers_, "grpc-encoding"));
    for (const hpack::Header& h : headers_)
      if (!h.name.empty() && h.name[0] != ':') s->headers.emplace_back(h.name, h.value);
    if (s->path.empty() || header_value(headers_, ":method") != "POST") {
      append_rst(out, id, kProtocolError);
      erase(id);
      return true;
    }
  }
  if (end_stream) {
    dispatch(*s, out);
    erase(id);
  }
  return true;
}

void Session::dispatch(Stream& s, std::string& out) {
  resp_.reset();
  GrpcRequest req{s.path, s.content_type, s.encoding};
  req.listener = listener_;
  req.peer_ip = peer_ip;
  req.headers = &s.headers;
  const size_t n = s.data.size();
  if (s.content_type.compare(0, 16, "application/grpc") != 0) {
    // Not gRPC: answer with HTTP 415, as the gRPC spec asks.
    std::string b;
    hpack::encode_literal(b, ":status", "415");
    append_frame(out, kHeaders, kEndHeaders | kEndStream, s.id, b);
    return;
  }
  if (s.too_large) {
    resp_.status = grpc::kResourceExhausted;
    resp_.message = "message larger than the maximum allowed";
  } else if (n < 5 || be32(s.data.data() + 1) != n - 5) {
    resp_.status = grpc::kInternal;
    resp_.message = "expected exactly one length-prefixed message";
  } else if (handler_ == nullptr || !*handler_) {
    resp_.status = grpc::kUnimplemented;
  } else {
    req.compressed = (s.data.data()[0] & 1) != 0;
    req.message = s.data.data() + 5;
    req.message_size = n - 5;
    (*handler_)(worker_, req, resp_);
  }
  respond(s.id, resp_, out);
}

void Session::respond(uint32_t id, const GrpcResponse& r, std::string& out) {
  if (r.status == grpc::kOk) {
    append_frame(out, kHeaders, kEndHeaders, id, ok_headers_block());
    std::string msg(5, '\0');
    msg[1] = static_cast<char>(r.payload.size() >> 24);
    msg[2] = static_cast<char>(r.payload.size() >> 16);
    msg[3] = static_cast<char>(r.payload.size() >> 8);
    msg[4] = static_cast<char>(r.payload.size());
    msg += r.payload;
    append_frame(out, kData, 0, id, msg);
    append_frame(out, kHeaders, kEndHeaders | kEndStream, id, ok_trailers_block());
    return;
  }
  // Errors: a single "trailers-only" HEADERS frame.
  std::string b = ok_headers_block();
  hpack::encode_literal(b, "grpc-status", std::to_string(r.status));
  if (!r.message.empty()) hpack::encode_literal(b, "grpc-message", grpc::percent_encode(r.message));
  append_frame(out, kHeaders, kEndHeaders | kEndStream, id, b);
}

// ---- client -----------------------------------------------------------------------------------

GrpcClient::GrpcClient(std::string host, int port, int timeout_ms, net::TlsOptions tls)
    : host_(std::move(host)), port_(port), timeout_ms_(timeout_ms), tls_(std::move(tls)) {
  if (tls_.enabled && tls_.alpn.empty()) tls_.alpn = "h2";  // gRPC over TLS negotiates HTTP/2 with ALPN
  authority_ = (host_.find(':') != std::string::npos ? "[" + host_ + "]" : host_) + ":" + std::to_string(port_);
}

GrpcClient::~GrpcClient() { close(); }

void GrpcClient::close() { stream_.reset(); }

bool GrpcClient::connect(std::string& err) {
  close();
  stream_ = net::Stream::connect(host_, port_, timeout_ms_, tls_, err);
  if (stream_ == nullptr) return false;
  if (tls_.enabled && stream_->alpn() != "h2") {
    err = "server did not negotiate HTTP/2 (ALPN h2) over TLS";
    stream_.reset();
    return false;
  }
  dec_ = hpack::Decoder();
  rbuf_.clear();
  next_stream_ = 1;
  conn_window_ = 65535;
  peer_initial_window_ = 65535;
  peer_max_frame_ = 16384;
  goaway_ = false;
  goaway_last_ = 0x7FFFFFFF;
  cont_stream_ = 0;
  wbuf_.assign(kPreface);
  append_settings(wbuf_, {{kSettingsEnablePush, 0}, {kSettingsInitialWindowSize, static_cast<uint32_t>(kOurWindow)}});
  append_window_update(wbuf_, 0, static_cast<uint32_t>(kOurWindow - 65535));
  return flush(err);
}

bool GrpcClient::flush(std::string& err) {
  if (wbuf_.empty()) return true;
  iovec iov{wbuf_.data(), wbuf_.size()};
  const bool ok = stream_->write_all(&iov, 1, err);
  wbuf_.clear();
  return ok;
}

bool GrpcClient::pump(std::string& err) {
  rbuf_.grow_for(64 * 1024);
  const ssize_t r = stream_->read(rbuf_.tail(), rbuf_.spare(), err);
  if (r == 0) err = "connection closed by server";
  if (r <= 0) return false;
  got_bytes_ = true;
  rbuf_.commit(static_cast<size_t>(r));
  size_t used = 0;
  while (rbuf_.size() - used >= 9) {
    const FrameHeader h = read_frame_header(rbuf_.data() + used);
    if (h.length > (1u << 24)) {
      err = "frame too large";
      return false;
    }
    if (rbuf_.size() - used < 9 + static_cast<size_t>(h.length)) break;
    if (!on_frame(h, rbuf_.data() + used + 9, err)) return false;
    used += 9 + h.length;
  }
  rbuf_.consume_front(used);
  return flush(err);  // SETTINGS/PING acknowledgements, window updates
}

bool GrpcClient::on_frame(const FrameHeader& h, const uint8_t* p, std::string& err) {
  if (cont_stream_ != 0 && h.type != kContinuation) {
    err = "protocol error: expected CONTINUATION";
    return false;
  }
  switch (h.type) {
    case kSettings:
      if (h.flags & kAck) return true;
      for (uint32_t i = 0; i + 6 <= h.length; i += 6) {
        const uint16_t id = static_cast<uint16_t>((p[i] << 8) | p[i + 1]);
        const uint32_t v = be32(p + i + 2);
        if (id == kSettingsInitialWindowSize) {
          stream_window_ += static_cast<int64_t>(v) - peer_initial_window_;
          peer_initial_window_ = v;
        } else if (id == kSettingsMaxFrameSize) {
          peer_max_frame_ = std::clamp<uint32_t>(v, 16384, 16777215);
        }
      }
      append_frame(wbuf_, kSettings, kAck, 0, {});
      return true;
    case kPing:
      if (!(h.flags & kAck) && h.length == 8) append_frame(wbuf_, kPing, kAck, 0, {reinterpret_cast<const char*>(p), 8});
      return true;
    case kWindowUpdate: {
      if (h.length != 4) return true;
      const int64_t inc = be32(p) & 0x7FFFFFFF;
      if (h.stream == 0) conn_window_ += inc;
      else if (h.stream == cur_) stream_window_ += inc;
      return true;
    }
    case kGoaway:
      if (h.length >= 8) {
        goaway_ = true;
        goaway_last_ = be32(p) & 0x7FFFFFFF;
        if (cur_ > goaway_last_) done_ = true;  // our call was not processed: safe to retry
      }
      return true;
    case kRstStream:
      // After a complete response, RST_STREAM(NO_ERROR) only tells us to stop sending the request
      // body (servers do this when they answer early, e.g. "message too large"): not an error.
      if (h.stream == cur_ && h.length == 4 && !(done_ && grpc_status_ >= 0)) {
        reset_ = true;
        reset_code_ = be32(p);
        done_ = true;
      }
      return true;
    case kHeaders: {
      uint32_t len;
      if (!frame_payload(h, p, len)) {
        err = "malformed HEADERS frame";
        return false;
      }
      block_.assign(reinterpret_cast<const char*>(p), len);
      const bool end_stream = (h.flags & kEndStream) != 0;
      if (h.flags & kEndHeaders) return on_header_block(h.stream == cur_, end_stream, err);
      cont_stream_ = h.stream;
      cont_end_stream_ = end_stream;
      return true;
    }
    case kContinuation:
      block_.append(reinterpret_cast<const char*>(p), h.length);
      if (h.flags & kEndHeaders) {
        const bool ours = cont_stream_ == cur_;
        cont_stream_ = 0;
        return on_header_block(ours, cont_end_stream_, err);
      }
      return true;
    case kData:
      // Response messages are tiny (an Export*ServiceResponse); we advertised a 16 MiB window, so no
      // WINDOW_UPDATE is needed for them. Kept for partial-success reporting.
      if (h.stream == cur_) {
        size_t off = 0, len = h.length;
        if ((h.flags & 0x8) != 0 && len > 0) {  // PADDED
          const size_t pad = p[0];
          off = 1;
          len = pad + 1 <= len ? len - pad - 1 : 0;
        }
        if (resp_data_.size() < (64u << 10)) resp_data_.append(reinterpret_cast<const char*>(p) + off, len);
        if (h.flags & kEndStream) done_ = true;
      }
      return true;
    default:
      return true;
  }
}

bool GrpcClient::on_header_block(bool ours, bool end_stream, std::string& err) {
  headers_.clear();
  // Every block is decoded, ours or not, to keep the HPACK dynamic table in sync.
  if (!dec_.decode(reinterpret_cast<const uint8_t*>(block_.data()), block_.size(), headers_)) {
    err = "HPACK decoding failed";
    return false;
  }
  if (!ours) return true;
  for (const auto& hd : headers_) {
    if (hd.name == ":status") http_status_ = std::atoi(hd.value.c_str());
    else if (hd.name == "grpc-status") grpc_status_ = std::atoi(hd.value.c_str());
    else if (hd.name == "grpc-message") grpc_message_ = grpc::percent_decode(hd.value);
    else if (hd.name == "grpc-status-details-bin") retry_info_ = has_retry_info(hd.value);
  }
  got_headers_ = true;
  if (end_stream) done_ = true;
  return true;
}

GrpcClient::Outcome GrpcClient::attempt(std::string_view path, const uint8_t* message, size_t n, std::string_view encoding,
                                        const Headers* headers, bool reused, Result& out) {
  if (next_stream_ > 0x7FFFFFF0 || goaway_) {
    std::string err;
    if (!connect(err)) {
      out.error = err;
      return Outcome::Failed;
    }
    reused = false;
  }
  cur_ = next_stream_;
  next_stream_ += 2;
  stream_window_ = peer_initial_window_;
  done_ = got_headers_ = reset_ = got_bytes_ = retry_info_ = false;
  reset_code_ = 0;
  http_status_ = 0;
  grpc_status_ = -1;
  grpc_message_.clear();
  resp_data_.clear();

  std::string block;
  hpack::encode_indexed(block, hpack::kMethodPost);
  hpack::encode_indexed(block, hpack::kSchemeHttp);
  hpack::encode_literal(block, hpack::kPath, path);
  hpack::encode_literal(block, hpack::kAuthority, authority_);
  hpack::encode_literal(block, hpack::kContentType, "application/grpc");
  hpack::encode_literal(block, "te", "trailers");
  if (!encoding.empty()) hpack::encode_literal(block, "grpc-encoding", encoding);
  hpack::encode_literal(block, hpack::kUserAgent, "otel-lite-cpp/0.1 grpc");
  if (headers != nullptr)
    for (const auto& [name, value] : *headers) hpack::encode_literal(block, name, value);
  append_frame(wbuf_, kHeaders, kEndHeaders, cur_, block);

  // The body is the 5-byte gRPC prefix followed by the message, sent as DATA frames within the
  // server's frame size and flow-control windows, written with gathered writes (no copies).
  uint8_t prefix[5] = {static_cast<uint8_t>(encoding.empty() ? 0 : 1), static_cast<uint8_t>(n >> 24),
                       static_cast<uint8_t>(n >> 16), static_cast<uint8_t>(n >> 8), static_cast<uint8_t>(n)};
  const size_t total = 5 + n;
  size_t sent = 0;
  std::string err;
  std::vector<uint8_t> hdrs;  // frame headers for one batch of frames
  std::vector<iovec> iov;
  while (sent < total && !done_) {
    const int64_t window = std::min(conn_window_, stream_window_);
    if (window <= 0) {
      if (!flush(err) || !pump(err)) {
        out.error = err;
        close();
        return reused && !got_bytes_ ? Outcome::Retry : Outcome::Failed;
      }
      continue;
    }
    if (!wbuf_.empty()) iov.push_back({wbuf_.data(), wbuf_.size()});
    int64_t budget = window;
    hdrs.resize(9 * 64);
    int frames = 0;
    while (sent < total && budget > 0 && frames < 64) {
      const size_t chunk = static_cast<size_t>(std::min<int64_t>({budget, peer_max_frame_, static_cast<int64_t>(total - sent)}));
      uint8_t* fh = hdrs.data() + 9 * frames++;
      write_frame_header(fh, static_cast<uint32_t>(chunk), kData, sent + chunk == total ? kEndStream : 0, cur_);
      iov.push_back({fh, 9});
      size_t off = sent, left = chunk;
      if (off < 5) {
        const size_t k = std::min<size_t>(5 - off, left);
        iov.push_back({prefix + off, k});
        off += k;
        left -= k;
      }
      if (left > 0) iov.push_back({const_cast<uint8_t*>(message) + (off - 5), left});
      sent += chunk;
      budget -= static_cast<int64_t>(chunk);
      conn_window_ -= static_cast<int64_t>(chunk);
      stream_window_ -= static_cast<int64_t>(chunk);
    }
    const bool ok = stream_->write_all(iov.data(), static_cast<int>(iov.size()), err);
    iov.clear();
    wbuf_.clear();
    if (!ok) {
      out.error = err;
      close();
      return reused && !got_bytes_ ? Outcome::Retry : Outcome::Failed;
    }
  }
  if (!flush(err)) {
    out.error = err;
    close();
    return reused && !got_bytes_ ? Outcome::Retry : Outcome::Failed;
  }
  while (!done_) {
    if (!pump(err)) {
      out.error = err;
      close();
      return reused && !got_bytes_ ? Outcome::Retry : Outcome::Failed;
    }
  }
  if (goaway_ && cur_ > goaway_last_) {
    out.status = grpc::kUnavailable;
    out.message = "server is shutting down (GOAWAY)";
    return Outcome::Done;
  }
  if (reset_ && grpc_status_ < 0) {
    out.status = reset_code_ == kRefusedStream ? grpc::kUnavailable : reset_code_ == kCancel ? grpc::kCancelled : grpc::kInternal;
    out.message = "stream reset by server (code " + std::to_string(reset_code_) + ")";
    return Outcome::Done;
  }
  if (http_status_ != 200) {  // gRPC's mapping of HTTP statuses
    out.status = http_status_ == 401   ? grpc::kUnauthenticated
                 : http_status_ == 403 ? grpc::kPermissionDenied
                 : http_status_ == 404 ? grpc::kUnimplemented
                 : (http_status_ == 429 || http_status_ == 502 || http_status_ == 503 || http_status_ == 504)
                     ? grpc::kUnavailable
                     : grpc::kUnknown;
    out.message = "HTTP status " + std::to_string(http_status_);
    return Outcome::Done;
  }
  out.status = grpc_status_ >= 0 ? grpc_status_ : grpc::kUnknown;
  out.message = grpc_message_;
  out.retry_info = retry_info_;
  if (resp_data_.size() >= 5) out.payload = resp_data_.substr(5);
  return Outcome::Done;
}

GrpcClient::Result GrpcClient::call(std::string_view path, const uint8_t* message, size_t n, std::string_view encoding,
                                    const Headers* headers) {
  Result out;
  for (int i = 0; i < 2; ++i) {
    const bool reused = stream_ != nullptr;
    if (!reused && !connect(out.error)) return out;
    out = Result{};
    if (attempt(path, message, n, encoding, headers, reused, out) != Outcome::Retry) return out;
  }
  return out;
}

}  // namespace h2
}  // namespace otl
