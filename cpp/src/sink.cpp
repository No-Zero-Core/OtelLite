#include "sink.hpp"

#include <chrono>
#include <cstdio>
#include <thread>

#include "bytebuf.hpp"
#include "codec.hpp"
#include "http.hpp"
#include "otlp_json.hpp"
#include "util.hpp"

namespace otl {

struct Sink::WorkerState {
  ParsedRequest parsed;
  ByteBuf inflated, transcoded;
  std::string err;
  uint64_t rng = 0;
};

Sink::Sink(SinkConfig cfg) : cfg_(std::move(cfg)), fail_left_(cfg_.fail_first), validate_(cfg_.validate) {}

Sink::~Sink() { stop(); }

bool Sink::start(std::string* err) {
  HttpServerConfig sc;
  if (!split_host_port(cfg_.listen, sc.host, sc.port)) {
    if (err) *err = "invalid listen address: " + cfg_.listen;
    return false;
  }
  sc.workers = cfg_.workers;
  sc.max_body = 256u << 20;
  for (int i = 0; i < sc.workers; ++i) {
    auto ws = std::make_unique<WorkerState>();
    ws->rng = 0x2545F4914F6CDD1Dull * static_cast<uint64_t>(i + 1);
    ws_.push_back(std::move(ws));
  }
  server_ = std::make_unique<HttpServer>(sc, [this](int w, const HttpRequest& r, HttpResponse& p) { handle(w, r, p); });
  server_->set_grpc_handler([this](int w, const GrpcRequest& r, GrpcResponse& p) { handle_grpc(w, r, p); });
  if (!server_->start(err)) {
    server_.reset();
    return false;
  }
  return true;
}

void Sink::stop() {
  if (server_) server_->stop();
}

void Sink::handle(int w, const HttpRequest& req, HttpResponse& resp) {
  if (req.path == "/stats") {
    resp.content_type = "application/json";
    resp.body = json();
    return;
  }
  if (req.path == "/reset") {
    reset();
    return;
  }
  if (req.path == "/mode/count" || req.path == "/mode/validate") {
    validate_ = req.path == "/mode/validate";
    return;
  }
  Signal s;
  if (!signal_from_path(req.path, s)) {
    resp.status = 404;
    return;
  }
  const bool json = iequals(http::media_type(req.content_type), "application/json");
  Codec codec;
  if (!codec_from_http(req.content_encoding, codec)) {
    resp.status = 415;
    resp.body = "unsupported content-encoding";
    return;
  }
  if (req.raw_head.find("\r\nx-test: yes\r\n") != std::string_view::npos ||
      req.raw_head.find("\r\nX-Test: yes\r\n") != std::string_view::npos)
    tagged_.fetch_add(1, std::memory_order_relaxed);
  std::string why;
  const int st = receive(w, s, req.body, req.body_size, codec, json, why);
  if (st != 0) {
    resp.status = st;
    resp.body = why;
    return;
  }
  resp.content_type = json ? "application/json" : "application/x-protobuf";
  if (json) resp.body = "{}";
}

void Sink::handle_grpc(int w, const GrpcRequest& req, GrpcResponse& resp) {
  Signal s;
  if (!grpc::signal_from_export_path(req.path, s)) {
    resp.status = grpc::kUnimplemented;
    return;
  }
  Codec codec = Codec::None;
  if (req.compressed && !codec_from_grpc(req.encoding, codec)) {
    resp.status = grpc::kUnimplemented;
    resp.message = "unsupported grpc-encoding";
    return;
  }
  std::string why;
  const int st = receive(w, s, req.message, req.message_size, codec, false, why);
  if (st != 0) {
    resp.status = st == 400 ? grpc::kInvalidArgument : st == 503 || st == 429 ? grpc::kUnavailable : grpc::kInternal;
    resp.message = why;
  }
}

int Sink::receive(int w, Signal s, const uint8_t* body, size_t len, Codec codec, bool json, std::string& why) {
  WorkerState& ws = *ws_[static_cast<size_t>(w)];
  requests_.fetch_add(1, std::memory_order_relaxed);
  if (cfg_.delay_ms > 0) std::this_thread::sleep_for(std::chrono::milliseconds(cfg_.delay_ms));
  bool fail = fail_left_.load(std::memory_order_relaxed) > 0 && fail_left_.fetch_sub(1, std::memory_order_relaxed) > 0;
  if (!fail && cfg_.fail_rate > 0) {
    ws.rng ^= ws.rng << 13;
    ws.rng ^= ws.rng >> 7;
    ws.rng ^= ws.rng << 17;
    fail = static_cast<double>(ws.rng % 1000000) / 1e6 < cfg_.fail_rate;
  }
  if (fail) {
    failed_.fetch_add(1, std::memory_order_relaxed);
    why = "injected failure";
    return cfg_.fail_status;
  }
  by_codec_[static_cast<int>(codec)].fetch_add(1, std::memory_order_relaxed);
  if (json) json_.fetch_add(1, std::memory_order_relaxed);
  if (codec != Codec::None) {
    if (!decompress(codec, body, len, 256u << 20, ws.inflated, &ws.err)) {
      invalid_.fetch_add(1, std::memory_order_relaxed);
      logf("warn", "sink: undecodable %s body: %s", codec_name(codec), ws.err.c_str());
      why = ws.err;
      return 400;
    }
    body = ws.inflated.data();
    len = ws.inflated.size();
  }
  if (json) {
    if (!json_to_proto(s, body, len, 256u << 20, ws.transcoded, &ws.err)) {
      invalid_.fetch_add(1, std::memory_order_relaxed);
      logf("warn", "sink: invalid %s JSON: %s", signal_name(s), ws.err.c_str());
      why = ws.err;
      return 400;
    }
    body = ws.transcoded.data();
    len = ws.transcoded.size();
  }
  uint64_t n = 0;
  const bool validate = validate_.load(std::memory_order_relaxed);
  const bool ok = validate ? parse_request(s, body, len, ws.parsed, &ws.err) : count_request(s, body, len, n);
  if (!ok) {
    if (!validate) ws.err = "malformed request";
    invalid_.fetch_add(1, std::memory_order_relaxed);
    logf("warn", "sink: invalid %s request: %s", signal_name(s), ws.err.c_str());
    why = ws.err;
    return 400;
  }
  if (validate) n = ws.parsed.items;
  ok_.fetch_add(1, std::memory_order_relaxed);
  bytes_.fetch_add(len, std::memory_order_relaxed);
  items_[static_cast<int>(s)].fetch_add(n, std::memory_order_relaxed);
  uint64_t cur = max_items_.load(std::memory_order_relaxed);
  while (n > cur && !max_items_.compare_exchange_weak(cur, n)) {
  }
  cur = min_items_.load(std::memory_order_relaxed);
  while (n < cur && !min_items_.compare_exchange_weak(cur, n)) {
  }
  return 0;
}

Sink::Snapshot Sink::snapshot() const {
  Snapshot s;
  s.requests = requests_.load();
  s.ok = ok_.load();
  s.failed = failed_.load();
  s.invalid = invalid_.load();
  s.bytes = bytes_.load();
  for (int i = 0; i < kSignalCount; ++i) s.items[i] = items_[i].load();
  s.max_items = max_items_.load();
  s.tagged = tagged_.load();
  s.json = json_.load();
  for (int i = 0; i < 7; ++i) s.by_codec[i] = by_codec_[i].load();
  const uint64_t mn = min_items_.load();
  s.min_items = mn == UINT64_MAX ? 0 : mn;
  return s;
}

void Sink::reset() {
  requests_ = 0;
  ok_ = 0;
  failed_ = 0;
  invalid_ = 0;
  bytes_ = 0;
  for (auto& i : items_) i = 0;
  max_items_ = 0;
  min_items_ = UINT64_MAX;
  fail_left_ = cfg_.fail_first;
  json_ = 0;
  for (auto& c : by_codec_) c = 0;
}

std::string Sink::json() const {
  const Snapshot s = snapshot();
  char b[512];
  int n = snprintf(b, sizeof b,
           "{\"requests\":%llu,\"ok\":%llu,\"failed\":%llu,\"invalid\":%llu,\"bytes\":%llu,"
           "\"traces\":%llu,\"metrics\":%llu,\"logs\":%llu,\"profiles\":%llu,\"max_items\":%llu,\"min_items\":%llu,\"json\":%llu,\"encodings\":{",
           (unsigned long long)s.requests, (unsigned long long)s.ok, (unsigned long long)s.failed,
           (unsigned long long)s.invalid, (unsigned long long)s.bytes, (unsigned long long)s.items[0],
           (unsigned long long)s.items[1], (unsigned long long)s.items[2], (unsigned long long)s.items[3], (unsigned long long)s.max_items,
           (unsigned long long)s.min_items, (unsigned long long)s.json);
  std::string out(b, static_cast<size_t>(n));
  for (int i = 0; i < 7; ++i) {
    out += (i ? ",\"" : "\"");
    out += codec_name(static_cast<Codec>(i));
    out += "\":" + std::to_string(s.by_codec[i]);
  }
  return out + "}}";
}

}  // namespace otl
