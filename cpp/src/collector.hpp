#pragma once

// The collector: receivers, pipelines and exporters wired as in the OpenTelemetry Collector.
// - Receivers: OTLP over HTTP and gRPC on any number of addresses (TLS, CORS, auth, metadata), and
//   receivers that produce data (zipkin, hostmetrics, prometheus, filelog).
// - Each pipeline runs its data-changing processors (attributes, filter, transform, sampling, ...)
//   on a decoded copy, then batches on the raw protobuf path: per-worker batchers splice validated
//   requests (partitioned by client metadata when the batch processor has metadata_keys).
// - Each exporter has its own queue (bounded by queue_size, optionally on disk) and threads:
//   OTLP/HTTP, OTLP/gRPC, debug, nop, file, prometheus, loadbalancing, and connectors (forward,
//   routing, count), which feed other pipelines.
// - A memory budget covers everything buffered; requests wait, then are refused, when it is full.

#include <array>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

#include "batcher.hpp"
#include "buffer_pool.hpp"
#include "codec.hpp"
#include "components.hpp"
#include "grpc.hpp"
#include "http_server.hpp"
#include "net.hpp"
#include "pdata.hpp"
#include "processors.hpp"
#include "util.hpp"
#include "yaml.hpp"

namespace otl {

enum class ExporterKind { OtlpHttp, OtlpGrpc, Debug, Nop, Sink, Connector };

struct ExporterConfig {
  std::string name = "otlp_http";
  std::string type = "otlp_http";
  ExporterKind kind = ExporterKind::OtlpHttp;
  std::string endpoint = "http://127.0.0.1:5318";  // base URL (OTLP/HTTP) or host:port (OTLP/gRPC)
  std::string signal_endpoints[kSignalCount];      // OTLP/HTTP full URLs overriding endpoint + /v1/<signal>
  std::vector<std::pair<std::string, std::string>> headers;
  Codec compression = Codec::None;  // the config loader applies Go's default, gzip
  int compression_level = 0;         // 0: the codec's fast default
  bool json = false;                 // otlp_http `encoding: json`
  int timeout_ms = 30000;
  // sending_queue
  bool queue_enabled = true;
  int consumers = 10;
  int64_t queue_size = 1000;
  std::string queue_sizer = "requests";  // requests, items or bytes
  bool block_on_overflow = false;
  std::string storage;  // file_storage extension id: a persistent queue
  // retry_on_failure
  bool retry_enabled = true;
  int64_t retry_initial_ms = 5000;
  int64_t retry_max_interval_ms = 30000;
  int64_t retry_max_elapsed_ms = 300000;
  // OTLP client details
  size_t grpc_max_message = 4u << 20;  // gRPC servers' default limit; batches are cut to fit
  std::string auth;                    // authenticator extension id
  std::string proxy_url;               // OTLP/HTTP through an HTTP proxy (CONNECT for https)
  std::string authority;               // OTLP/gRPC :authority override
  std::string balancer_name;           // OTLP/gRPC: round_robin spreads consumers over resolved addresses
  int64_t keepalive_time_ms = 0;       // OTLP/gRPC: re-validate connections idle this long
  bool disable_keep_alives = false;    // OTLP/HTTP: a new connection per request
  int64_t idle_conn_timeout_ms = 0;    // OTLP/HTTP: reconnect after this long idle
  // debug exporter
  int verbosity = 0;  // 0 basic, 1 normal, 2 detailed
  int64_t sampling_initial = 2, sampling_thereafter = 1;
  net::TlsOptions tls;  // enabled for https:// endpoints and secure gRPC
  yaml::Node settings;  // file / prometheus / loadbalancing
};

struct ServerTls {
  bool enabled = false;
  net::ServerTlsOptions options;
};

struct Cors {
  std::vector<std::string> allowed_origins, allowed_headers, exposed_headers;
  int max_age = 0;
};

struct ReceiverConfig {
  std::string name = "otlp";
  std::string type = "otlp";
  std::string http = "127.0.0.1:4318";  // "" = no OTLP/HTTP listener ("unix:/path" for a unix socket)
  std::string grpc = "127.0.0.1:4317";  // "" = no OTLP/gRPC listener (HTTP/2 is also sniffed on `http`)
  // OTLP/HTTP
  ServerTls http_tls;
  Cors cors;
  std::string paths[kSignalCount];  // URL paths ("" = /v1/traces, ...)
  std::vector<std::pair<std::string, std::string>> response_headers;
  std::vector<Codec> http_codecs;  // accepted Content-Encodings (empty: all)
  bool http_include_metadata = false;
  std::string http_auth;
  size_t http_max_body = 0;  // 0: CollectorConfig::max_body
  int64_t read_header_timeout_ms = 0, write_timeout_ms = 0, idle_timeout_ms = 0;
  // OTLP/gRPC
  ServerTls grpc_tls;
  bool grpc_include_metadata = false;
  std::string grpc_auth;
  size_t grpc_max_message = 0;  // 0: CollectorConfig::max_body
  uint32_t max_concurrent_streams = 0;
  int64_t max_connection_idle_ms = 0, max_connection_age_ms = 0, max_connection_age_grace_ms = 0;
  yaml::Node settings;  // zipkin / hostmetrics / prometheus / filelog
};

struct ProcessorRef {
  std::string id, type;
  yaml::Node settings;
};

struct PipelineConfig {
  std::string name;  // "traces", "traces/2", ...
  Signal signal = Signal::Traces;
  std::vector<std::string> receivers;
  std::vector<std::string> exporters;
  bool batch = true;  // false: every request is exported as it is
  BatchConfig batch_cfg;
  std::vector<std::string> metadata_keys;  // batch processor: one batch stream per value combination
  int64_t metadata_cardinality_limit = 1000;
  std::vector<ProcessorRef> processors;  // data-changing processors, in order
};

struct ComponentConfig {
  std::string id, type;
  yaml::Node settings;
};

struct CollectorConfig {
  // ---- simple mode (used when `pipelines` is empty) ----
  std::string listen = "127.0.0.1:4318";
  std::string grpc_listen = "127.0.0.1:4317";
  std::string endpoint = "http://127.0.0.1:5318";
  bool grpc_export = false;
  size_t grpc_max_message = 4u << 20;
  BatchConfig batch;
  int exporters = 10;
  Codec export_compression = Codec::None;
  bool export_json = false;
  int export_timeout_ms = 30000;
  bool retry_enabled = true;
  int64_t retry_initial_ms = 5000;
  int64_t retry_max_interval_ms = 30000;
  int64_t retry_max_elapsed_ms = 300000;

  // ---- explicit graph ----
  std::vector<ReceiverConfig> receiver_list;
  std::vector<ExporterConfig> exporter_list;
  std::vector<PipelineConfig> pipelines;
  std::vector<ComponentConfig> connectors;
  std::vector<ComponentConfig> extensions;  // enabled ones (auth, file_storage, ...)

  // ---- global ----
  int workers = 0;  // 0 = one per CPU core
  size_t memory_limit = 512ull << 20;  // the budget for buffered data (memory_limiter soft limit)
  int64_t admission_wait_ms = 2000;    // how long a request may wait for memory before a 503
  size_t max_body = 20ull << 20;
  int64_t shutdown_timeout_ms = 10000;
  std::string health_listen;   // health_check extension (GET path); "" = off
  std::string health_path = "/";
  std::string metrics_listen;  // Prometheus self-metrics (GET /metrics), like Go's :8888; "" = off
  std::string zpages_listen;   // zpages extension; "" = off
  std::vector<std::string> feature_gates;

  // Fills receiver_list / exporter_list / pipelines from the simple-mode fields if empty.
  void build_graph();
};

struct CollectorStats {
  std::atomic<uint64_t> requests{0};          // export requests accepted
  std::atomic<uint64_t> refused{0};           // 503: memory limit
  std::atomic<uint64_t> rejected{0};          // 4xx: invalid requests
  std::atomic<uint64_t> unauthenticated{0};   // 401
  std::atomic<uint64_t> received_items[kSignalCount]{};
  std::atomic<uint64_t> exported_items[kSignalCount]{};  // summed over exporters
  std::atomic<uint64_t> exported_batches{0};
  std::atomic<uint64_t> export_failures{0};  // failed attempts (each may be retried)
  std::atomic<uint64_t> retries{0};
  std::atomic<uint64_t> dropped_items{0};    // gave up after retries / permanent error / queue full
  std::atomic<uint64_t> filtered_items{0};   // removed by processors
};

struct ExportClients;

class Collector {
 public:
  explicit Collector(CollectorConfig cfg);
  ~Collector();
  Collector(const Collector&) = delete;
  Collector& operator=(const Collector&) = delete;

  bool start(std::string* err);
  // Graceful: stops receiving, flushes every batcher, then waits (up to shutdown_timeout_ms of
  // retrying) for every export queue to drain. Persistent queues keep what is left for next time.
  void stop();

  int port() const { return server_ ? server_->port() : 0; }  // first listener
  int grpc_port() const;                                      // first OTLP/gRPC listener
  const std::vector<int>& ports() const;                      // every listener, in config order
  const CollectorStats& stats() const { return stats_; }
  // Items exported by one exporter (by name), per signal.
  uint64_t exported_by(const std::string& exporter, Signal s) const;
  // Prometheus text exposition of the collector's own metrics (Go-style otelcol_* names).
  std::string metrics_text() const;
  int admin_port(int i = 0) const { return admin_ && static_cast<size_t>(i) < admin_->ports().size() ? admin_->ports()[static_cast<size_t>(i)] : 0; }
  int receiver_port(const std::string& receiver) const;  // zipkin and others with their own listener
  int exporter_port(const std::string& exporter) const;  // prometheus exporter's scrape endpoint
  int64_t memory_in_use() const { return in_use_.load(std::memory_order_relaxed); }
  const CollectorConfig& config() const { return cfg_; }

 private:
  struct WorkerState;
  struct BatcherSet;
  struct Exporter;
  struct Pipeline;
  struct ListenerInfo {
    int receiver = 0;
    bool grpc = false;
  };
  enum class Ingest { Ok, Refused, Invalid, Unauthenticated };

  void handle(int worker, const HttpRequest& req, HttpResponse& resp);
  void handle_grpc(int worker, const GrpcRequest& req, GrpcResponse& resp);
  void handle_admin(const HttpRequest& req, HttpResponse& resp);
  Ingest ingest(int worker, int listener, Signal s, const uint8_t* body, size_t len, Codec codec, bool json,
                const Metadata* meta, std::string_view& why);
  // Validated data into one pipeline: processors, then the batcher. worker < 0: from outside the
  // receiver threads (connectors, producers, tail sampling); `prepaid` is already in the budget.
  void deliver(Pipeline& p, int worker, const uint8_t* data, size_t n, const ParsedRequest& parsed, const Metadata* meta,
               int64_t prepaid);
  void run_processors(Pipeline& p, size_t from, pd::Msg&& req, const Metadata* meta, int worker, int64_t prepaid);
  void submit_processed(Pipeline& p, const std::string& body, const Metadata* meta, int worker, int64_t prepaid);
  void to_batcher(Pipeline& p, int worker, const uint8_t* data, size_t n, const ParsedRequest& parsed, const Metadata* meta,
                  int64_t prepaid);
  // From producers and connectors: validate, reserve and deliver to the given pipelines.
  bool submit(const std::vector<int>& pipelines, Signal s, std::string_view data, const Metadata* meta, std::string& why,
              bool validated = false);
  void tick(int worker, int64_t now_ns);
  bool try_reserve(int64_t bytes);
  void emit(Pipeline& p, Batch&& b, std::shared_ptr<const Metadata> meta);
  void enqueue(Exporter& e, std::shared_ptr<const Batch> b);
  void export_loop(Exporter& e, int idx);
  // Exports one batch with retries; false if it should stay in a persistent queue (shutdown).
  bool export_batch(Exporter& e, ExportClients& c, const std::shared_ptr<const Batch>& batch, ByteBuf& zbuf, ByteBuf& jbuf, uint64_t& rng);
  void debug_export(Exporter& e, const Batch& b);
  std::string zpage(std::string_view path) const;

  CollectorConfig cfg_;
  std::unique_ptr<HttpServer> server_;
  std::unique_ptr<HttpServer> admin_;  // health, metrics and zpages, apart from the data path
  std::thread shared_ticker_;  // runs batch timeouts when there is no OTLP listener
  int health_listener_ = -1, metrics_listener_ = -1, zpages_listener_ = -1;
  int64_t started_wall_ns_ = 0;
  std::vector<std::unique_ptr<WorkerState>> workers_;
  std::vector<std::unique_ptr<Exporter>> exporters_;
  std::vector<std::unique_ptr<Pipeline>> pipelines_;
  std::vector<ListenerInfo> listeners_;  // per server listener: which receiver, which protocol
  // listener index -> signal -> pipelines that take its data
  std::vector<std::array<std::vector<int>, kSignalCount>> routes_;
  std::vector<int> grpc_listeners_;
  std::unordered_map<std::string, std::unique_ptr<Authenticator>> auth_;
  std::unordered_map<std::string, std::pair<std::string, bool>> storage_;  // file_storage id -> (directory, fsync)
  std::vector<std::unique_ptr<Connector>> connectors_;
  std::vector<std::pair<std::string, std::unique_ptr<Producer>>> producers_;
  std::mutex mu_;
  std::condition_variable stop_cv_;  // wakes exporters sleeping between retries
  std::atomic<int64_t> in_use_{0};
  int64_t next_trim_ns_ = 0;  // worker 0 only
  BufferPool pool_;            // batch bodies, recycled by the exporters
  std::atomic<bool> stopping_{false};
  std::atomic<int64_t> shutdown_deadline_{0};
  std::atomic<int64_t> last_drop_log_{0};
  CollectorStats stats_;
  bool started_ = false;
};

}  // namespace otl
