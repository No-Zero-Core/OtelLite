#pragma once

// HTTP/2 (RFC 9113) for OTLP/gRPC, over cleartext with prior knowledge (h2c), as OTLP/gRPC
// clients use it: a server-side session driven by the HTTP server's event loop, and a blocking
// client for exporters.

#include <sys/types.h>

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "bytebuf.hpp"
#include "grpc.hpp"
#include "hpack.hpp"
#include "net.hpp"

namespace otl::h2 {

constexpr std::string_view kPreface{"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n", 24};

constexpr uint8_t kData = 0, kHeaders = 1, kPriority = 2, kRstStream = 3, kSettings = 4, kPushPromise = 5, kPing = 6,
                  kGoaway = 7, kWindowUpdate = 8, kContinuation = 9;
constexpr uint8_t kEndStream = 0x1, kAck = 0x1, kEndHeaders = 0x4, kPadded = 0x8, kPriorityFlag = 0x20;
constexpr uint32_t kNoError = 0, kProtocolError = 1, kInternalError = 2, kFlowControlError = 3, kStreamClosed = 5,
                   kFrameSizeError = 6, kRefusedStream = 7, kCancel = 8, kCompressionError = 9;
constexpr uint16_t kSettingsHeaderTableSize = 1, kSettingsEnablePush = 2, kSettingsMaxConcurrentStreams = 3,
                   kSettingsInitialWindowSize = 4, kSettingsMaxFrameSize = 5;

struct FrameHeader {
  uint32_t length = 0;
  uint8_t type = 0;
  uint8_t flags = 0;
  uint32_t stream = 0;
};

inline FrameHeader read_frame_header(const uint8_t* p) {
  return FrameHeader{(uint32_t{p[0]} << 16) | (uint32_t{p[1]} << 8) | p[2], p[3], p[4],
                     ((uint32_t{p[5]} << 24) | (uint32_t{p[6]} << 16) | (uint32_t{p[7]} << 8) | p[8]) & 0x7FFFFFFF};
}
void write_frame_header(uint8_t* b, uint32_t length, uint8_t type, uint8_t flags, uint32_t stream);
void append_frame(std::string& out, uint8_t type, uint8_t flags, uint32_t stream, std::string_view payload);

// Server side of one HTTP/2 connection. Unary gRPC calls are dispatched to the handler when their
// request stream ends; responses are appended to the connection's output.
class Session {
 public:
  Session(const GrpcHandler* handler, int worker, size_t max_message, int listener = 0, uint32_t max_streams = 0);
  ~Session();
  std::string_view peer_ip{};  // owned by the connection

  // Our connection preface: SETTINGS (large windows, big frames) and a connection WINDOW_UPDATE.
  void server_preface(std::string& out) const;
  // A graceful GOAWAY (the client finishes its current calls and reconnects).
  void goaway(std::string& out);
  // Consumes complete frames from [p, p+n) and returns the bytes used, or -1 after a connection
  // error (a GOAWAY has been appended: write it, then close).
  ssize_t process(const uint8_t* p, size_t n, std::string& out);
  bool peer_going_away() const { return goaway_; }

 private:
  struct Stream;
  bool on_frame(const FrameHeader& h, const uint8_t* p, std::string& out);
  bool on_header_block(uint32_t id, bool end_stream, std::string& out);
  void dispatch(Stream& s, std::string& out);
  void respond(uint32_t id, const GrpcResponse& r, std::string& out);
  bool connection_error(uint32_t code, std::string& out);
  Stream* find(uint32_t id);
  void erase(uint32_t id);

  const GrpcHandler* handler_;
  int worker_;
  size_t max_message_;
  int listener_;
  hpack::Decoder dec_;
  std::vector<std::unique_ptr<Stream>> streams_;
  std::vector<hpack::Header> headers_;
  GrpcResponse resp_;
  std::string block_;          // header block being assembled across CONTINUATION frames
  uint32_t cont_stream_ = 0;   // stream whose header block is incomplete, or 0
  bool cont_end_stream_ = false;
  uint32_t last_stream_ = 0;
  uint32_t max_streams_ = 256;
  int64_t conn_unacked_ = 0;   // received DATA bytes not yet returned with WINDOW_UPDATE
  bool goaway_ = false;
};

// Blocking OTLP/gRPC client over one HTTP/2 connection (one call at a time; each exporter thread
// owns one). Reconnects as needed.
class GrpcClient {
 public:
  struct Result {
    int status = -1;  // gRPC status, or -1 for a network/protocol failure (see `error`)
    std::string message;
    std::string error;
    bool retry_info = false;  // the server asked for a retry (google.rpc.RetryInfo in the status details)
    std::string payload;      // the response message (an Export*ServiceResponse), without the gRPC prefix
  };

  GrpcClient(std::string host, int port, int timeout_ms, net::TlsOptions tls = {});
  ~GrpcClient();
  GrpcClient(const GrpcClient&) = delete;
  GrpcClient& operator=(const GrpcClient&) = delete;

  using Headers = std::vector<std::pair<std::string, std::string>>;
  // Unary call; `message` is the (already compressed, if `gzip`) serialized request. `headers` are
  // extra request metadata (lowercase names), e.g. authentication.
  // `encoding`: the grpc-encoding the message is compressed with ("" = uncompressed).
  Result call(std::string_view path, const uint8_t* message, size_t n, std::string_view encoding,
              const Headers* headers = nullptr);
  void close();

 private:
  enum class Outcome { Done, Retry, Failed };
  Outcome attempt(std::string_view path, const uint8_t* message, size_t n, std::string_view encoding, const Headers* headers,
                  bool reused, Result& out);
  bool connect(std::string& err);
  bool flush(std::string& err);
  bool pump(std::string& err);  // reads once and handles every complete frame
  bool on_frame(const FrameHeader& h, const uint8_t* p, std::string& err);
  bool on_header_block(bool ours, bool end_stream, std::string& err);

  std::string host_, authority_;
  int port_;
  int timeout_ms_;
  net::TlsOptions tls_;
  std::unique_ptr<net::Stream> stream_;
  hpack::Decoder dec_;
  ByteBuf rbuf_;
  std::string wbuf_;
  std::vector<hpack::Header> headers_;
  std::string block_;
  uint32_t cont_stream_ = 0;
  bool cont_end_stream_ = false;
  uint32_t next_stream_ = 1;
  int64_t conn_window_ = 65535;          // what we may still send on the connection
  int64_t peer_initial_window_ = 65535;  // the server's SETTINGS_INITIAL_WINDOW_SIZE
  uint32_t peer_max_frame_ = 16384;
  bool goaway_ = false;
  uint32_t goaway_last_ = 0x7FFFFFFF;
  // state of the call in progress
  uint32_t cur_ = 0;
  int64_t stream_window_ = 0;
  bool done_ = false, got_headers_ = false, reset_ = false, got_bytes_ = false;
  uint32_t reset_code_ = 0;
  int http_status_ = 0, grpc_status_ = -1;
  std::string grpc_message_;
  std::string resp_data_;  // DATA received on the current stream (the response message)
  bool retry_info_ = false;  // trailers carried a google.rpc.RetryInfo detail
};

}  // namespace otl::h2
