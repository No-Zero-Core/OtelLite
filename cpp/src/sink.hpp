#pragma once

// A fake OTLP/HTTP backend for tests and benchmarks. It fully validates every request it gets
// (so it proves the collector's output is well-formed OTLP), counts items, and can be told to
// fail requests to exercise retries.

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "codec.hpp"
#include "http_server.hpp"
#include "otlp.hpp"

namespace otl {

struct SinkConfig {
  std::string listen = "127.0.0.1:5318";
  int workers = 4;
  int fail_first = 0;     // fail this many export requests before succeeding
  int fail_status = 503;  // status used for failures
  double fail_rate = 0;   // fraction of requests to fail at random
  int delay_ms = 0;       // simulated backend latency
  bool validate = true;   // false: only count items (cheap), for throughput benchmarks
};

class Sink {
 public:
  struct Snapshot {
    uint64_t requests = 0, ok = 0, failed = 0, invalid = 0, bytes = 0;
    uint64_t items[kSignalCount] = {};
    uint64_t max_items = 0, min_items = 0;
    uint64_t tagged = 0;  // requests with an "x-test: yes" header (OTLP/HTTP)
    uint64_t json = 0;    // requests in OTLP/JSON
    uint64_t by_codec[7] = {};  // requests per compression (indexed by Codec)
  };

  explicit Sink(SinkConfig cfg);
  ~Sink();
  bool start(std::string* err);
  void stop();
  int port() const { return server_ ? server_->port() : 0; }
  Snapshot snapshot() const;
  void reset();
  std::string json() const;

 private:
  struct WorkerState;
  void handle(int worker, const HttpRequest& req, HttpResponse& resp);
  void handle_grpc(int worker, const GrpcRequest& req, GrpcResponse& resp);
  // Shared by both protocols: 0 = ok, otherwise an HTTP-style failure status (and `why`).
  int receive(int worker, Signal s, const uint8_t* body, size_t len, Codec codec, bool json, std::string& why);

  SinkConfig cfg_;
  std::unique_ptr<HttpServer> server_;
  std::vector<std::unique_ptr<WorkerState>> ws_;
  std::atomic<uint64_t> requests_{0}, ok_{0}, failed_{0}, invalid_{0}, bytes_{0};
  std::atomic<uint64_t> items_[kSignalCount]{};
  std::atomic<uint64_t> max_items_{0}, min_items_{UINT64_MAX};
  std::atomic<int> fail_left_{0};
  std::atomic<bool> validate_{true};
  std::atomic<uint64_t> tagged_{0};
  std::atomic<uint64_t> json_{0};
  std::atomic<uint64_t> by_codec_[7]{};
};

}  // namespace otl
