#include "collector.hpp"

#include <netdb.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <unordered_set>

#include "codec.hpp"
#include "gzip.hpp"
#include "h2.hpp"
#include "http.hpp"
#include "http_client.hpp"
#include "otlp_json.hpp"
#include "proto.hpp"

namespace otl {

namespace {
constexpr std::string_view kProtobuf = "application/x-protobuf";
constexpr std::string_view kJson = "application/json";

// gRPC status codes used in google.rpc.Status error bodies.
constexpr int kInvalidArgument = 3;
constexpr int kNotFound = 5;
constexpr int kUnimplemented = 12;
constexpr int kUnavailable = 14;
constexpr int kUnauthenticated = 16;

// An error response: a google.rpc.Status, in the request's encoding (as the Go receiver does).
void error(HttpResponse& resp, int http_status, int grpc_code, std::string_view msg, bool json = false) {
  resp.status = http_status;
  resp.content_type = json ? kJson : kProtobuf;
  resp.body = json ? json_status(grpc_code, msg) : encode_status(grpc_code, msg);
}

bool http_retryable(int status) { return status < 0 || status == 429 || status == 502 || status == 503 || status == 504; }

// An Export*ServiceResponse's partial_success: rejected items and the message.
bool partial_success(std::string_view body, int64_t& rejected, std::string& msg) {
  const uint8_t* p = reinterpret_cast<const uint8_t*>(body.data());
  const uint8_t* end = p + body.size();
  pb::Field f, g;
  while (p < end && pb::next_field(p, end, f)) {
    if (f.number != 1 || f.wire_type != pb::kLen) continue;
    for (const uint8_t* q = f.data; q < f.end && pb::next_field(q, f.end, g);) {
      if (g.number == 1 && g.wire_type == pb::kVarint) rejected = static_cast<int64_t>(g.value);
      if (g.number == 2 && g.wire_type == pb::kLen) msg.assign(reinterpret_cast<const char*>(g.data), g.payload_size());
    }
    return rejected > 0 || !msg.empty();
  }
  return false;
}

// "https://*.example.com" style patterns against an Origin.
bool origin_allowed(const std::vector<std::string>& allowed, std::string_view origin) {
  for (const std::string& a : allowed) {
    if (a == "*" || a == origin) return true;
    const size_t star = a.find('*');
    if (star != std::string::npos && origin.size() >= a.size() - 1 && origin.substr(0, star) == std::string_view(a).substr(0, star) &&
        origin.substr(origin.size() - (a.size() - star - 1)) == std::string_view(a).substr(star + 1))
      return true;
  }
  return false;
}

std::string lower(std::string s) {
  for (char& c : s) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  return s;
}

}  // namespace

// ---- configuration --------------------------------------------------------------------------------

void CollectorConfig::build_graph() {
  if (!pipelines.empty()) return;
  ReceiverConfig r;
  r.http = listen;
  r.grpc = grpc_listen;
  receiver_list = {r};
  ExporterConfig e;
  e.name = grpc_export ? "otlp_grpc" : "otlp_http";
  e.type = e.name;
  e.kind = grpc_export ? ExporterKind::OtlpGrpc : ExporterKind::OtlpHttp;
  e.endpoint = endpoint;
  e.compression = export_compression;
  e.json = export_json;
  e.timeout_ms = export_timeout_ms;
  e.consumers = exporters;
  e.queue_size = 1u << 20;  // command-line mode: the memory budget bounds the queue
  e.retry_enabled = retry_enabled;
  e.retry_initial_ms = retry_initial_ms;
  e.retry_max_interval_ms = retry_max_interval_ms;
  e.retry_max_elapsed_ms = retry_max_elapsed_ms;
  e.grpc_max_message = grpc_max_message;
  exporter_list = {e};
  for (Signal s : kAllSignals) {
    PipelineConfig p;
    p.name = signal_name(s);
    p.signal = s;
    p.receivers = {r.name};
    p.exporters = {e.name};
    p.batch_cfg = batch;
    p.batch = s != Signal::Profiles;
    pipelines.push_back(p);
  }
}

// ---- runtime structures ---------------------------------------------------------------------------

struct Collector::Exporter {
  ExporterConfig cfg;
  Url url[kSignalCount];       // where each signal goes (OTLP/HTTP), or host:port (OTLP/gRPC)
  std::string paths[kSignalCount];
  std::string header_lines;    // OTLP/HTTP: "Name: value\r\n" lines
  h2::GrpcClient::Headers grpc_headers;
  std::vector<std::string> addresses;  // OTLP/gRPC round_robin: resolved addresses
  Authenticator* auth = nullptr;
  std::unique_ptr<ExportSink> sink;
  int connector = -1;  // index into connectors_
  std::array<std::vector<int>, kSignalCount> connector_targets;  // pipelines a connector feeds, per output signal
  std::unique_ptr<DiskQueue> disk;
  std::string proxy_host;
  int proxy_port = 0;

  struct Item {
    std::shared_ptr<const Batch> batch;  // memory queue
    uint64_t seq = 0;                    // persistent queue
    uint64_t weight = 1;                 // by the queue sizer
  };
  std::mutex mu;
  std::condition_variable cv, space_cv;
  std::deque<Item> queue;
  int64_t queued_weight = 0;
  bool closed = false;
  std::vector<std::thread> threads;
  std::atomic<uint64_t> exported[kSignalCount]{};
  std::atomic<uint64_t> failed[kSignalCount]{};   // send attempts that failed
  std::atomic<uint64_t> dropped[kSignalCount]{};  // items given up on
  std::atomic<int64_t> queued{0};                 // queue size in configured units

  // A connector can build batches faster than an OTLP sink can consume them.
  // With two batches queued per worker, give exporters a chance to catch
  // up before allocating the next buffer. Queue size and overflow policy still
  // govern admission after the deadline, including during a prolonged outage.
  void pace(std::chrono::steady_clock::time_point deadline) {
    if (disk || (cfg.kind != ExporterKind::OtlpHttp && cfg.kind != ExporterKind::OtlpGrpc)) return;
    const auto backlog = 2 * static_cast<size_t>(std::max(1, cfg.consumers));
    std::unique_lock lock(mu);
    if (queue.size() >= backlog)
      space_cv.wait_until(lock, deadline, [&] { return closed || queue.size() < backlog; });
  }

  // debug exporter sampling
  std::mutex debug_mu;
  int64_t debug_window = 0, debug_count = 0;
};

struct Collector::BatcherSet {
  std::unique_ptr<Batcher> plain;
  std::unordered_map<std::string, std::unique_ptr<Batcher>> by_meta;  // metadata_keys partitions
  void tick(int64_t now) {
    if (plain) plain->tick(now);
    for (auto& [k, b] : by_meta) b->tick(now);
  }
  void flush() {
    if (plain) plain->flush();
    for (auto& [k, b] : by_meta) b->flush();
  }
};

struct Collector::Pipeline {
  PipelineConfig cfg;
  std::vector<Exporter*> exporters;
  std::vector<std::unique_ptr<Processor>> procs;
  RecordProcessor records;
  int index = 0;
  bool batched = true;
  std::mutex ext_mu;  // guards `ext`, the batchers for data from outside the receiver threads
  std::unique_ptr<BatcherSet> ext;
};

struct Collector::WorkerState {
  std::vector<BatcherSet> sets;  // one per pipeline
  ParsedRequest parsed;
  ByteBuf inflated, transcoded;
  std::string err;
  Metadata headers;
};

struct ExportClients {
  std::string grpc_host;
  std::unique_ptr<HttpClient> http[kSignalCount];
  std::unique_ptr<h2::GrpcClient> grpc;
  int64_t last_used = 0;
};

Collector::Collector(CollectorConfig cfg) : cfg_(std::move(cfg)) {}

Collector::~Collector() { stop(); }

int Collector::grpc_port() const {
  if (!server_) return 0;
  for (int l : grpc_listeners_)
    if (static_cast<size_t>(l) < server_->ports().size()) return server_->ports()[static_cast<size_t>(l)];
  return 0;
}

const std::vector<int>& Collector::ports() const {
  static const std::vector<int> none;
  return server_ ? server_->ports() : none;
}

uint64_t Collector::exported_by(const std::string& name, Signal s) const {
  for (const auto& e : exporters_)
    if (e->cfg.name == name) return e->exported[static_cast<int>(s)].load();
  return 0;
}

int Collector::receiver_port(const std::string& name) const {
  for (const auto& [n, p] : producers_)
    if (n == name) return p->port();
  return 0;
}

int Collector::exporter_port(const std::string& name) const {
  for (const auto& e : exporters_)
    if (e->cfg.name == name && e->sink) return e->sink->port();
  return 0;
}

bool Collector::start(std::string* err) {
  cfg_.build_graph();
  auto fail = [&](const std::string& m) {
    if (err) *err = m;
    stop();
    return false;
  };
  started_ = true;
  started_wall_ns_ = wall_ns();

  // Extensions the data path uses: authenticators and storage.
  for (const ComponentConfig& x : cfg_.extensions) {
    try {
      const cfg::Section s(&x.settings, "extensions::" + x.id);
      if (is_authenticator(x.type)) {
        auth_[x.id] = make_authenticator(x.type, s);
      } else if (x.type == "file_storage") {
        s.allow({"directory", "timeout", "fsync", "compaction", "create_directory", "directory_permissions", "recreate"});
        storage_[x.id] = {s.str("directory", "/var/lib/otelcol/file_storage"), s.boolean("fsync", false)};
      }
    } catch (const cfg::Error& e) {
      return fail(e.what());
    }
  }

  // Exporters.
  for (const ExporterConfig& ec : cfg_.exporter_list) {
    auto e = std::make_unique<Exporter>();
    e->cfg = ec;
    if (!ec.queue_enabled) {  // no queue: export in step with the pipeline (bounded, blocking)
      e->cfg.queue_size = std::max(1, ec.consumers);
      e->cfg.queue_sizer = "requests";
      e->cfg.block_on_overflow = true;
    }
    if (!ec.auth.empty()) {
      auto it = auth_.find(ec.auth);
      if (it == auth_.end()) return fail("exporter " + ec.name + ": authenticator " + ec.auth + " is not configured");
      if (!it->second->client()) return fail("exporter " + ec.name + ": " + ec.auth + " is not a client authenticator");
      e->auth = it->second.get();
    }
    if (!ec.storage.empty()) {
      auto it = storage_.find(ec.storage);
      if (it == storage_.end()) return fail("exporter " + ec.name + ": storage " + ec.storage + " is not configured");
      e->disk = std::make_unique<DiskQueue>();
      std::string derr, safe = ec.name;
      std::replace(safe.begin(), safe.end(), '/', '_');
      if (!e->disk->open(it->second.first + "/exporter_" + safe, it->second.second, derr)) return fail("exporter " + ec.name + ": " + derr);
      for (uint64_t seq : e->disk->recovered()) {
        DiskQueue::Item stored;
        if (!e->disk->load(seq, stored)) {
          logf("warn", "%s: cannot read queued batch %llu, retaining file", ec.name.c_str(), (unsigned long long)seq);
          continue;
        }
        Exporter::Item item;
        item.weight = std::max<uint64_t>(1, ec.queue_sizer == "bytes" ? stored.body.size() : ec.queue_sizer == "items" ? stored.items : 1);
        item.seq = seq;
        e->queue.push_back(item);
        e->queued_weight += item.weight;
        e->queued.fetch_add(static_cast<int64_t>(item.weight));
      }
      if (!e->queue.empty())
        logf("info", "exporter %s: resuming %zu batches from the persistent queue", ec.name.c_str(), e->queue.size());
    }
    if (ec.kind == ExporterKind::OtlpHttp || ec.kind == ExporterKind::OtlpGrpc) {
      for (int s = 0; s < kSignalCount; ++s) {
        std::string ep = ec.signal_endpoints[s].empty() ? ec.endpoint : ec.signal_endpoints[s];
        if (ec.kind == ExporterKind::OtlpGrpc && ep.find("://") == std::string::npos) ep = "http://" + ep;
        std::string perr;
        if (!parse_url(ep, e->url[s], &perr)) return fail("exporter " + ec.name + ": " + perr);
        if (e->url[s].tls) e->cfg.tls.enabled = true;
        e->paths[s] = ec.signal_endpoints[s].empty() ? e->url[s].base_path + signal_path(static_cast<Signal>(s))
                                                     : (e->url[s].base_path.empty() ? "/" : e->url[s].base_path);
      }
      if (e->cfg.tls.enabled && !net::tls_available()) return fail("exporter " + ec.name + ": TLS needs a build with OpenSSL");
      if (!codec_available(ec.compression))
        return fail("exporter " + ec.name + ": compression " + codec_name(ec.compression) + " is not available in this build");
      if (e->cfg.tls.enabled) {
        // Load the CA and client certificates now (as Go does), so a bad path fails at startup
        // instead of on every export. The prepared context is cached for the export clients.
        if (e->cfg.tls.alpn.empty()) e->cfg.tls.alpn = ec.kind == ExporterKind::OtlpGrpc ? "h2" : "http/1.1";
        std::string terr;
        if (!net::prepare_tls(e->cfg.tls, terr)) return fail("exporter " + ec.name + ": " + terr);
      }
      for (const auto& [k, v] : ec.headers) {
        e->header_lines += k + ": " + v + "\r\n";
        e->grpc_headers.emplace_back(lower(k), v);
      }
      if (!ec.proxy_url.empty()) {
        Url pu;
        std::string perr;
        if (!parse_url(ec.proxy_url, pu, &perr)) return fail("exporter " + ec.name + ": proxy_url: " + perr);
        e->proxy_host = pu.host;
        e->proxy_port = pu.port;
      }
      if (ec.kind == ExporterKind::OtlpGrpc && ec.balancer_name == "round_robin") {
        addrinfo hints{};
        hints.ai_socktype = SOCK_STREAM;
        addrinfo* res = nullptr;
        if (getaddrinfo(e->url[0].host.c_str(), nullptr, &hints, &res) == 0) {
          for (addrinfo* ai = res; ai != nullptr; ai = ai->ai_next) {
            char ip[64];
            if (getnameinfo(ai->ai_addr, ai->ai_addrlen, ip, sizeof ip, nullptr, 0, NI_NUMERICHOST) == 0 &&
                std::find(e->addresses.begin(), e->addresses.end(), ip) == e->addresses.end())
              e->addresses.emplace_back(ip);
          }
          freeaddrinfo(res);
        }
        if (e->cfg.tls.enabled && e->cfg.tls.server_name.empty()) e->cfg.tls.server_name = e->url[0].host;
      }
    } else if (ec.kind == ExporterKind::Sink) {
      try {
        e->sink = make_export_sink(ec.type, cfg::Section(&ec.settings, "exporters::" + ec.name));
      } catch (const cfg::Error& x) {
        return fail(x.what());
      }
      std::string serr;
      if (!e->sink->start(serr)) return fail("exporter " + ec.name + ": " + serr);
    }
    exporters_.push_back(std::move(e));
  }
  // Connectors: exporters in the pipelines that list them, receivers in the pipelines that use them.
  for (const ComponentConfig& cc : cfg_.connectors) {
    try {
      connectors_.push_back(make_connector(cc.type, cfg::Section(&cc.settings, "connectors::" + cc.id)));
    } catch (const cfg::Error& x) {
      return fail(x.what());
    }
    auto e = std::make_unique<Exporter>();
    e->cfg.name = cc.id;
    e->cfg.type = cc.type;
    e->cfg.kind = ExporterKind::Connector;
    // Stateless connectors can consume requests concurrently. Keep only a few
    // requests per worker so a downstream stall applies backpressure promptly.
    const auto cores = cfg_.workers > 0 ? static_cast<unsigned>(cfg_.workers) : std::thread::hardware_concurrency();
    e->cfg.consumers = static_cast<int>(std::clamp(cores, 1u, 4u));
    e->cfg.queue_size = 4 * e->cfg.consumers;
    e->cfg.block_on_overflow = true;  // connectors do not drop
    e->connector = static_cast<int>(connectors_.size()) - 1;
    exporters_.push_back(std::move(e));
  }
  auto find_exporter = [&](const std::string& n) -> Exporter* {
    for (auto& e : exporters_)
      if (e->cfg.name == n) return e.get();
    return nullptr;
  };

  // Listeners: every OTLP receiver address, in order. Listener 0 is the primary.
  HttpServerConfig sc;
  std::vector<std::string> addrs;
  for (size_t r = 0; r < cfg_.receiver_list.size(); ++r) {
    const ReceiverConfig& rc = cfg_.receiver_list[r];
    if (rc.type != "otlp") continue;
    for (int proto = 0; proto < 2; ++proto) {
      const std::string& a = proto == 0 ? rc.http : rc.grpc;
      if (a.empty()) continue;
      if (proto == 1) grpc_listeners_.push_back(static_cast<int>(addrs.size()));
      addrs.push_back(a);
      listeners_.push_back({static_cast<int>(r), proto == 1});
      ListenerOptions lo;
      for (const auto& pipe : cfg_.pipelines)
        if (std::find(pipe.receivers.begin(), pipe.receivers.end(), rc.name) != pipe.receivers.end())
          for (const auto& processor : pipe.processors)
            if (processor.type == "k8sattributes") lo.capture_peer = true;
      const ServerTls& tls = proto == 0 ? rc.http_tls : rc.grpc_tls;
      lo.tls = tls.enabled;
      lo.tls_options = tls.options;
      lo.max_body = proto == 0 ? rc.http_max_body : rc.grpc_max_message;
      lo.idle_timeout_ms = rc.idle_timeout_ms;
      lo.read_header_timeout_ms = rc.read_header_timeout_ms;
      lo.write_timeout_ms = rc.write_timeout_ms;
      if (proto == 1) {
        lo.max_concurrent_streams = rc.max_concurrent_streams;
        lo.max_connection_age_ms = rc.max_connection_age_ms;
        lo.max_connection_age_grace_ms = rc.max_connection_age_grace_ms;
        lo.max_connection_idle_ms = rc.max_connection_idle_ms;
      }
      sc.listeners.push_back(lo);
    }
    for (const std::string* a : {&rc.http_auth, &rc.grpc_auth})
      if (!a->empty()) {
        auto it = auth_.find(*a);
        if (it == auth_.end()) return fail("receiver " + rc.name + ": authenticator " + *a + " is not configured");
        if (!it->second->server()) return fail("receiver " + rc.name + ": " + *a + " is not a server authenticator");
      }
  }

  // Pipelines.
  for (const PipelineConfig& pc : cfg_.pipelines) {
    auto p = std::make_unique<Pipeline>();
    p->cfg = pc;
    p->index = static_cast<int>(pipelines_.size());
    p->batched = pc.batch && pc.signal != Signal::Profiles;
    if (pc.exporters.empty()) return fail("pipeline " + pc.name + " has no exporters");
    for (const std::string& n : pc.exporters) {
      Exporter* e = find_exporter(n);
      if (e == nullptr) return fail("pipeline " + pc.name + " references unknown exporter " + n);
      p->exporters.push_back(e);
      if (e->cfg.kind == ExporterKind::OtlpGrpc && e->cfg.grpc_max_message != 0 &&
          (p->cfg.batch_cfg.max_bytes == 0 || p->cfg.batch_cfg.max_bytes > e->cfg.grpc_max_message))
        p->cfg.batch_cfg.max_bytes = e->cfg.grpc_max_message;
    }
    if (!p->batched) {  // no batch processor: export each request as received
      p->cfg.batch_cfg.send_batch_size = 1;
      p->cfg.batch_cfg.send_batch_max_size = 0;
    }
    for (const ProcessorRef& pr : pc.processors) {
      try {
        p->procs.push_back(make_processor(pr.type, cfg::Section(&pr.settings, "processors::" + pr.id), pc.signal));
      } catch (const cfg::Error& x) {
        return fail(x.what());
      }
    }
    p->records = compile_records(pc.signal, p->procs);
    pipelines_.push_back(std::move(p));
  }
  // Routes: listener -> pipelines that take its data; connectors -> the pipelines they feed.
  routes_.assign(addrs.size(), {});
  for (const auto& p : pipelines_)
    for (const std::string& rn : p->cfg.receivers) {
      bool found = false;
      for (size_t l = 0; l < listeners_.size(); ++l)
        if (cfg_.receiver_list[static_cast<size_t>(listeners_[l].receiver)].name == rn) {
          routes_[l][static_cast<int>(p->cfg.signal)].push_back(p->index);
          found = true;
        }
      for (const auto& r : cfg_.receiver_list)
        if (r.name == rn && r.type != "otlp") found = true;
      if (Exporter* ce = find_exporter(rn); ce != nullptr && ce->cfg.kind == ExporterKind::Connector) {
        ce->connector_targets[static_cast<int>(p->cfg.signal)].push_back(p->index);
        found = true;
      }
      if (!found) return fail("pipeline " + p->cfg.name + " references unknown receiver " + rn);
    }

  if (!addrs.empty()) {
    const std::string& a0 = addrs[0];
    if (a0.rfind("unix:", 0) == 0) sc.host = a0;
    else if (!split_host_port(a0, sc.host, sc.port)) return fail("invalid listen address: " + a0);
    sc.also_listen.assign(addrs.begin() + 1, addrs.end());
  }
  sc.workers = cfg_.workers > 0 ? cfg_.workers : static_cast<int>(std::max(1u, std::thread::hardware_concurrency()));
  sc.max_body = cfg_.max_body;
  int64_t min_timeout = 200'000'000;
  for (const auto& p : pipelines_) min_timeout = std::min(min_timeout, p->cfg.batch_cfg.timeout_ns);
  sc.tick_ms = static_cast<int>(std::clamp<int64_t>(min_timeout / 4'000'000, 1, 50));
  // Idle pooled buffers: at most a quarter of the memory limit, and 64 MiB.
  pool_.set_max_retained(std::min<size_t>(cfg_.memory_limit / 4, size_t{64} << 20));
  auto make_set = [&](Pipeline* pp, bool shared = false) {
    BatcherSet bs;
    if (pp->cfg.metadata_keys.empty()) {
      auto flush = [this, pp, shared](Batch&& b) {
        if (shared && b.items >= pp->cfg.batch_cfg.send_batch_size && b.body.size() >= 64u << 10) {
          // One bounded wait across all destinations. Receiver-local batchers
          // and small requests stay off this path.
          const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(40);
          for (Exporter* e : pp->exporters) e->pace(deadline);
        }
        emit(*pp, std::move(b), nullptr);
      };
      bs.plain = std::make_unique<Batcher>(pp->cfg.signal, pp->cfg.batch_cfg, std::move(flush), &in_use_);
      bs.plain->set_pool(&pool_, shared);
    }
    return bs;
  };
  for (int i = 0; i < sc.workers; ++i) {
    auto ws = std::make_unique<WorkerState>();
    for (auto& p : pipelines_) ws->sets.push_back(make_set(p.get()));
    workers_.push_back(std::move(ws));
  }
  if (workers_.empty()) {  // no OTLP listener: still one worker state for the shared ticks
    auto ws = std::make_unique<WorkerState>();
    for (auto& p : pipelines_) ws->sets.push_back(make_set(p.get()));
    workers_.push_back(std::move(ws));
  }
  for (auto& p : pipelines_) p->ext = std::make_unique<BatcherSet>(make_set(p.get(), true));
  for (auto& e : exporters_) {
    const int n = (e->cfg.kind == ExporterKind::Debug || e->cfg.kind == ExporterKind::Nop) ? 1 : std::max(1, e->cfg.consumers);
    for (int i = 0; i < n; ++i) e->threads.emplace_back([this, ep = e.get(), i] { export_loop(*ep, i); });
  }
  // Processors that hold data release it into the rest of their pipeline.
  for (auto& p : pipelines_)
    for (size_t i = 0; i < p->procs.size(); ++i)
      if (p->procs[i]->holds_data())
        p->procs[i]->start([this, pp = p.get(), i](Signal, pd::Msg&& req) { run_processors(*pp, i + 1, std::move(req), nullptr, -1, 0); },
                           i + 1 == p->procs.size());

  if (!cfg_.health_listen.empty() || !cfg_.metrics_listen.empty() || !cfg_.zpages_listen.empty()) {
    HttpServerConfig ac;
    std::vector<std::string> admin_addrs;
    if (!cfg_.health_listen.empty()) {
      health_listener_ = static_cast<int>(admin_addrs.size());
      admin_addrs.push_back(cfg_.health_listen);
    }
    if (!cfg_.metrics_listen.empty()) {
      metrics_listener_ = static_cast<int>(admin_addrs.size());
      admin_addrs.push_back(cfg_.metrics_listen);
    }
    if (!cfg_.zpages_listen.empty()) {
      zpages_listener_ = static_cast<int>(admin_addrs.size());
      admin_addrs.push_back(cfg_.zpages_listen);
    }
    if (!split_host_port(admin_addrs[0], ac.host, ac.port)) return fail("invalid admin address: " + admin_addrs[0]);
    ac.also_listen.assign(admin_addrs.begin() + 1, admin_addrs.end());
    ac.workers = 1;
    ac.max_body = 64 * 1024;
    admin_ = std::make_unique<HttpServer>(ac, [this](int, const HttpRequest& r, HttpResponse& p) { handle_admin(r, p); });
    if (!admin_->start(err)) {
      admin_.reset();
      stop();
      return false;
    }
  }
  // Receivers that produce data themselves.
  for (const ReceiverConfig& rc : cfg_.receiver_list) {
    if (rc.type == "otlp" || rc.type == "nop") continue;
    std::unique_ptr<Producer> prod;
    try {
      prod = make_producer(rc.type, cfg::Section(&rc.settings, "receivers::" + rc.name));
    } catch (const cfg::Error& x) {
      return fail(x.what());
    }
    std::array<std::vector<int>, kSignalCount> targets;
    for (const auto& p : pipelines_)
      if (std::find(p->cfg.receivers.begin(), p->cfg.receivers.end(), rc.name) != p->cfg.receivers.end())
        targets[static_cast<int>(p->cfg.signal)].push_back(p->index);
    std::string perr;
    if (!prod->start([this, targets](Signal s, std::string&& data, std::string& why) {
          return submit(targets[static_cast<int>(s)], s, data, nullptr, why);
        }, perr))
      return fail("receiver " + rc.name + ": " + perr);
    producers_.emplace_back(rc.name, std::move(prod));
  }
  if (addrs.empty()) {  // no OTLP listener: a thread runs the shared batch timeouts
    shared_ticker_ = std::thread([this] {
      std::unique_lock<std::mutex> lk(mu_);
      while (!stopping_.load()) {
        stop_cv_.wait_for(lk, std::chrono::milliseconds(20));
        lk.unlock();
        tick(0, mono_ns());
        lk.lock();
      }
    });
    return true;
  }
  server_ = std::make_unique<HttpServer>(
      sc, [this](int w, const HttpRequest& r, HttpResponse& p) { handle(w, r, p); },
      [this](int w, int64_t now) { tick(w, now); });
  server_->set_grpc_handler([this](int w, const GrpcRequest& r, GrpcResponse& p) { handle_grpc(w, r, p); });
  if (!server_->start(err)) {
    server_.reset();
    stop();
    return false;
  }
  return true;
}

void Collector::stop() {
  if (!started_) return;
  started_ = false;
  shutdown_deadline_ = mono_ns() + cfg_.shutdown_timeout_ms * 1000000;
  stopping_ = true;  // the health check reports 503 from here on
  stop_cv_.notify_all();
  if (server_) server_->stop();  // no handler or tick runs after this returns
  if (shared_ticker_.joinable()) shared_ticker_.join();
  for (auto& [n, p] : producers_) p->stop();
  for (auto& ws : workers_)
    for (auto& bs : ws->sets) bs.flush();
  // Flush a pipeline only once all its input connectors have finished producing.
  std::unordered_set<Pipeline*> drained;
  auto drain_ready = [&] {
    for (auto& p : pipelines_) {
      if (drained.count(p.get())) continue;
      bool pending = false;
      for (const auto& e : exporters_)
        if (e->cfg.kind == ExporterKind::Connector && !e->closed &&
            std::count(p->cfg.receivers.begin(), p->cfg.receivers.end(), e->cfg.name)) pending = true;
      if (pending) continue;
      for (auto& proc : p->procs) proc->stop();
      if (p->ext) p->ext->flush();
      drained.insert(p.get());
    }
  };
  drain_ready();
  for (auto& e : exporters_) {
    if (e->cfg.kind != ExporterKind::Connector) continue;
    {
      std::lock_guard<std::mutex> lk(e->mu);
      e->closed = true;
    }
    e->cv.notify_all();
    e->space_cv.notify_all();
    for (auto& t : e->threads) t.join();
    e->threads.clear();
    drain_ready();
  }
  for (auto& e : exporters_) {
    {
      std::lock_guard<std::mutex> lk(e->mu);
      e->closed = true;
    }
    e->cv.notify_all();
    e->space_cv.notify_all();
  }
  stop_cv_.notify_all();
  for (auto& e : exporters_) {
    for (auto& t : e->threads) t.join();
    e->threads.clear();
    if (e->sink) e->sink->stop();
  }
  if (admin_) admin_->stop();
}

// ---- admin: health, metrics, zpages -----------------------------------------------------------------

void Collector::handle_admin(const HttpRequest& req, HttpResponse& resp) {
  if (req.listener == metrics_listener_ && req.path == "/metrics") {
    resp.content_type = "text/plain; version=0.0.4";
    resp.body = metrics_text();
    return;
  }
  if (req.listener == health_listener_ &&
      (req.path == cfg_.health_path || req.path == "/" || req.path == "/health" || req.path == "/health/status")) {
    const int64_t up_s = (wall_ns() - started_wall_ns_) / 1000000000;
    const bool ok = !stopping_.load();
    resp.status = ok ? 200 : 503;
    resp.content_type = "application/json";
    resp.body = std::string("{\"status\":\"") + (ok ? "Server available" : "Server not available") + "\",\"upSince\":\"" +
                std::to_string(started_wall_ns_ / 1000000000) + "\",\"uptime\":\"" + std::to_string(up_s) + "s\"}";
    return;
  }
  if (req.listener == zpages_listener_) {
    std::string page = zpage(req.path);
    if (!page.empty()) {
      resp.content_type = "text/html; charset=utf-8";
      resp.body = std::move(page);
      return;
    }
  }
  resp.status = 404;
}

std::string Collector::zpage(std::string_view path) const {
  auto esc = [](std::string_view s) {
    std::string o;
    for (char c : s) {
      if (c == '<') o += "&lt;";
      else if (c == '>') o += "&gt;";
      else if (c == '&') o += "&amp;";
      else o.push_back(c);
    }
    return o;
  };
  auto join = [](const std::vector<std::string>& v) {
    std::string o;
    for (const std::string& x : v) o += (o.empty() ? "" : ", ") + x;
    return o;
  };
  std::string body;
  if (path == "/debug/servicez") {
    body = "<h1>Service</h1><table><tr><td>Uptime</td><td>" + std::to_string((wall_ns() - started_wall_ns_) / 1000000000) +
           " s</td></tr><tr><td>Workers</td><td>" + std::to_string(workers_.size()) + "</td></tr><tr><td>Memory budget</td><td>" +
           std::to_string(cfg_.memory_limit >> 20) + " MiB (in use " + std::to_string(in_use_.load() >> 10) + " KiB)</td></tr></table>";
  } else if (path == "/debug/pipelinez") {
    body = "<h1>Pipelines</h1><table><tr><th>Pipeline</th><th>Receivers</th><th>Processors</th><th>Exporters</th></tr>";
    for (const auto& p : pipelines_) {
      std::vector<std::string> procs;
      for (const ProcessorRef& pr : p->cfg.processors) procs.push_back(pr.id);
      if (p->batched) procs.emplace_back("batch");
      body += "<tr><td>" + esc(p->cfg.name) + "</td><td>" + esc(join(p->cfg.receivers)) + "</td><td>" + esc(join(procs)) + "</td><td>" +
              esc(join(p->cfg.exporters)) + "</td></tr>";
    }
    body += "</table>";
  } else if (path == "/debug/extensionz") {
    body = "<h1>Extensions</h1><ul>";
    for (const ComponentConfig& x : cfg_.extensions) body += "<li>" + esc(x.id) + "</li>";
    if (!cfg_.health_listen.empty()) body += "<li>health_check</li>";
    body += "<li>zpages</li></ul>";
  } else if (path == "/debug/featurez") {
    body = "<h1>Feature gates</h1><ul>";
    for (const std::string& g : cfg_.feature_gates) body += "<li>" + esc(g) + "</li>";
    body += "</ul>";
  } else if (path == "/debug/tracez") {
    body = "<h1>Traces</h1><p>This collector does not record its own traces.</p>";
  } else {
    return "";
  }
  return "<!doctype html><html><head><title>zpages</title></head><body>" + body + "</body></html>";
}

std::string Collector::metrics_text() const {
  std::string out;
  char line[320];
  auto metric = [&](const char* name, const char* type, const char* help) {
    snprintf(line, sizeof line, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, type);
    out += line;
  };
  auto counter = [&](const char* name, const char* help, uint64_t v) {
    metric(name, "counter", help);
    snprintf(line, sizeof line, "%s %llu\n", name, (unsigned long long)v);
    out += line;
  };
  for (Signal sig : kAllSignals) {
    const std::string n = std::string("otelcol_receiver_accepted_") + item_name(sig) + "_total";
    counter(n.c_str(), "Items accepted by the receivers.", stats_.received_items[static_cast<int>(sig)].load());
  }
  counter("otelcol_receiver_refused_requests_total", "Requests refused because the memory limit was reached.", stats_.refused.load());
  counter("otelcol_receiver_rejected_requests_total", "Requests rejected as invalid.", stats_.rejected.load());
  counter("otelcol_receiver_unauthenticated_requests_total", "Requests refused by an authenticator.", stats_.unauthenticated.load());
  counter("otelcol_processor_filtered_items_total", "Items removed by processors.", stats_.filtered_items.load());
  for (const char* what : {"sent", "send_failed", "dropped"})
    for (Signal sig : kAllSignals) {
      const int s = static_cast<int>(sig);
      const std::string n = std::string("otelcol_exporter_") + what + "_" + item_name(sig) + "_total";
      metric(n.c_str(), "counter", "Items per exporter (send_failed counts failed attempts, dropped what was given up).");
      for (const auto& e : exporters_) {
        const uint64_t v = std::strcmp(what, "sent") == 0 ? e->exported[s].load()
                           : std::strcmp(what, "send_failed") == 0 ? e->failed[s].load() : e->dropped[s].load();
        snprintf(line, sizeof line, "%s{exporter=\"%s\"} %llu\n", n.c_str(), e->cfg.name.c_str(), (unsigned long long)v);
        out += line;
      }
    }
  metric("otelcol_exporter_queue_size", "gauge", "Queued work in each exporter's configured units.");
  for (const auto& e : exporters_) {
    snprintf(line, sizeof line, "otelcol_exporter_queue_size{exporter=\"%s\"} %lld\n", e->cfg.name.c_str(), (long long)e->queued.load());
    out += line;
  }
  metric("otelcol_exporter_queue_capacity", "gauge", "Each exporter's queue_size.");
  for (const auto& e : exporters_) {
    snprintf(line, sizeof line, "otelcol_exporter_queue_capacity{exporter=\"%s\"} %lld\n", e->cfg.name.c_str(), (long long)e->cfg.queue_size);
    out += line;
  }
  metric("otelcol_buffered_bytes", "gauge", "Bytes held by the pipeline (pending, queued, in flight).");
  snprintf(line, sizeof line, "otelcol_buffered_bytes %lld\notelcol_memory_limit_bytes %llu\n", (long long)in_use_.load(),
           (unsigned long long)cfg_.memory_limit);
  out += line;
  metric("otelcol_process_uptime_seconds", "counter", "Seconds since the collector started.");
  snprintf(line, sizeof line, "otelcol_process_uptime_seconds %.3f\n", static_cast<double>(wall_ns() - started_wall_ns_) / 1e9);
  out += line;
  return out;
}

// ---- receiving ------------------------------------------------------------------------------------

void Collector::handle(int w, const HttpRequest& req, HttpResponse& resp) {
  const ListenerInfo li = static_cast<size_t>(req.listener) < listeners_.size() ? listeners_[static_cast<size_t>(req.listener)] : ListenerInfo{};
  const ReceiverConfig& rc = cfg_.receiver_list[static_cast<size_t>(li.receiver)];
  // CORS: preflight requests and the allow-origin header on actual requests.
  if (!rc.cors.allowed_origins.empty()) {
    const std::string_view origin = http::header(req.raw_head, "origin");
    if (!origin.empty() && origin_allowed(rc.cors.allowed_origins, origin)) {
      resp.extra_headers += "Access-Control-Allow-Origin: " + std::string(origin) + "\r\nVary: Origin\r\n";
      if (!rc.cors.exposed_headers.empty()) {
        std::string ex;
        for (const std::string& h : rc.cors.exposed_headers) ex += (ex.empty() ? "" : ", ") + h;
        resp.extra_headers += "Access-Control-Expose-Headers: " + ex + "\r\n";
      }
      if (req.method == "OPTIONS") {
        std::string hdrs = "Content-Type, Content-Encoding, Authorization, X-Requested-With";
        for (const std::string& h : rc.cors.allowed_headers) hdrs += ", " + h;
        resp.status = 204;
        resp.extra_headers += "Access-Control-Allow-Methods: POST\r\nAccess-Control-Allow-Headers: " + hdrs + "\r\n";
        if (rc.cors.max_age > 0) resp.extra_headers += "Access-Control-Max-Age: " + std::to_string(rc.cors.max_age) + "\r\n";
        return;
      }
    } else if (req.method == "OPTIONS") {
      resp.status = 204;  // a preflight from an origin that is not allowed: no CORS headers
      return;
    }
  }
  for (const auto& [k, v] : rc.response_headers) resp.extra_headers += k + ": " + v + "\r\n";
  Signal signal = Signal::Traces;
  bool found = false;
  for (Signal s : kAllSignals) {
    const std::string& p = rc.paths[static_cast<int>(s)];
    if (p.empty() ? req.path == signal_path(s) : req.path == p) {
      signal = s;
      found = true;
    }
  }
  if (!found || routes_[req.listener][static_cast<int>(signal)].empty())
    return error(resp, 404, kNotFound, "unknown path");
  if (req.method != "POST") {
    resp.extra_headers += "Allow: POST\r\n";
    return error(resp, 405, kUnimplemented, "only POST is supported");
  }
  const std::string_view mt = http::media_type(req.content_type);
  const bool json = iequals(mt, kJson);
  if (!json && !iequals(mt, kProtobuf))
    return error(resp, 415, kInvalidArgument, "unsupported content type (use application/x-protobuf or application/json)", true);
  Codec codec;
  if (!codec_from_http(req.content_encoding, codec) || !codec_available(codec) ||
      (!rc.http_codecs.empty() && codec != Codec::None &&
       std::find(rc.http_codecs.begin(), rc.http_codecs.end(), codec) == rc.http_codecs.end()))
    return error(resp, 415, kInvalidArgument, "unsupported content-encoding", json);
  WorkerState& ws = *workers_[static_cast<size_t>(w)];
  const auto& auth = li.grpc ? rc.grpc_auth : rc.http_auth;
  const bool include_metadata = li.grpc ? rc.grpc_include_metadata : rc.http_include_metadata;
  if (include_metadata || !auth.empty()) http::headers(req.raw_head, ws.headers);
  if (!auth.empty()) {
    std::string why;
    if (!auth_.at(auth)->authenticate(ws.headers, why)) {
      stats_.unauthenticated.fetch_add(1, std::memory_order_relaxed);
      return error(resp, 401, kUnauthenticated, why, json);
    }
  }
  std::string_view why;
  if (!req.peer_ip.empty()) {
    if (!include_metadata) ws.headers.clear();
    ws.headers.insert(ws.headers.begin(), {"@peer", std::string(req.peer_ip)});
  }
  switch (ingest(w, req.listener, signal, req.body, req.body_size, codec, json,
                 include_metadata || !req.peer_ip.empty() ? &ws.headers : nullptr, why)) {
    case Ingest::Ok:
      resp.status = 200;
      resp.content_type = json ? kJson : kProtobuf;  // empty Export*ServiceResponse: full success
      if (json) resp.body = "{}";
      return;
    case Ingest::Refused:
      resp.extra_headers += "Retry-After: 1\r\n";
      return error(resp, 503, kUnavailable, why, json);
    case Ingest::Unauthenticated:
      return error(resp, 401, kUnauthenticated, why, json);
    case Ingest::Invalid:
      return error(resp, 400, kInvalidArgument, why, json);
  }
}

void Collector::handle_grpc(int w, const GrpcRequest& req, GrpcResponse& resp) {
  const ListenerInfo li = static_cast<size_t>(req.listener) < listeners_.size() ? listeners_[static_cast<size_t>(req.listener)] : ListenerInfo{};
  const ReceiverConfig& rc = cfg_.receiver_list[static_cast<size_t>(li.receiver)];
  Signal signal;
  if (!grpc::signal_from_export_path(req.path, signal) || routes_[req.listener][static_cast<int>(signal)].empty()) {
    resp.status = grpc::kUnimplemented;
    resp.message = "unknown service or method";
    return;
  }
  Codec codec = Codec::None;
  if (req.compressed && (!codec_from_grpc(req.encoding, codec) || !codec_available(codec))) {
    resp.status = grpc::kUnimplemented;  // what gRPC prescribes for an unsupported message encoding
    resp.message = "unsupported grpc-encoding";
    return;
  }
  // The gRPC settings apply to calls on the gRPC address; the HTTP address sniffs HTTP/2 too.
  const std::string& auth = li.grpc ? rc.grpc_auth : rc.http_auth;
  const bool include_meta = li.grpc ? rc.grpc_include_metadata : rc.http_include_metadata;
  static const Metadata kNone;
  const Metadata& headers = req.headers != nullptr ? *req.headers : kNone;
  if (!auth.empty()) {
    std::string why;
    if (!auth_.at(auth)->authenticate(headers, why)) {
      stats_.unauthenticated.fetch_add(1, std::memory_order_relaxed);
      resp.status = grpc::kUnauthenticated;
      resp.message = why;
      return;
    }
  }
  std::string_view why;
  const Metadata* meta = include_meta ? &headers : nullptr;
  Metadata with_peer;
  if (!req.peer_ip.empty()) {
    with_peer.emplace_back("@peer", req.peer_ip);
    if (meta) with_peer.insert(with_peer.end(), meta->begin(), meta->end());
    meta = &with_peer;
  }
  switch (ingest(w, req.listener, signal, req.message, req.message_size, codec, false, meta, why)) {
    case Ingest::Ok:
      return;  // empty Export*ServiceResponse: full success
    case Ingest::Refused:
      resp.status = grpc::kUnavailable;
      resp.message = std::string(why);
      return;
    case Ingest::Unauthenticated:
      resp.status = grpc::kUnauthenticated;
      resp.message = std::string(why);
      return;
    case Ingest::Invalid:
      resp.status = grpc::kInvalidArgument;
      resp.message = std::string(why);
      return;
  }
}

Collector::Ingest Collector::ingest(int w, int listener, Signal signal, const uint8_t* body, size_t len, Codec codec,
                                   bool json, const Metadata* meta, std::string_view& why) {
  WorkerState& ws = *workers_[static_cast<size_t>(w)];
  const auto& li = listeners_[listener];
  const auto& rc = cfg_.receiver_list[li.receiver];
  size_t limit = li.grpc ? rc.grpc_max_message : rc.http_max_body;
  if (!limit) limit = cfg_.max_body;
  if (codec != Codec::None) {
    if (!decompress(codec, body, len, limit, ws.inflated, &ws.err)) {
      stats_.rejected.fetch_add(1, std::memory_order_relaxed);
      why = ws.err;
      return Ingest::Invalid;
    }
    body = ws.inflated.data();
    len = ws.inflated.size();
  }
  if (json) {  // transcoded once at the door: everything after this is protobuf
    if (!json_to_proto(signal, body, len, limit, ws.transcoded, &ws.err)) {
      stats_.rejected.fetch_add(1, std::memory_order_relaxed);
      why = ws.err;
      return Ingest::Invalid;
    }
    body = ws.transcoded.data();
    len = ws.transcoded.size();
  }
  const std::vector<int>& targets = routes_[static_cast<size_t>(listener)][static_cast<int>(signal)];

  // Admission reserves the bytes (once per pipeline that will keep a copy) atomically, so concurrent
  // requests can never overshoot the limit together; batchers then turn the reservation into the
  // bytes they actually keep.
  const int64_t need = static_cast<int64_t>(len);
  const int64_t total = need * static_cast<int64_t>(targets.size());
  bool admitted = try_reserve(total);
  if (!admitted && cfg_.admission_wait_ms > 0) {
    // Back-pressure before refusal: hold the request (and with it this worker's connections, whose
    // TCP windows then fill) while the exporters free memory. Like the Go batch processor blocking
    // its callers, this slows clients down instead of bouncing them.
    const int64_t deadline = mono_ns() + cfg_.admission_wait_ms * 1000000;
    while (!admitted && !stopping_.load(std::memory_order_relaxed) && mono_ns() < deadline) {
      tick(w, mono_ns());  // keep this worker's own batch timeouts running meanwhile
      std::this_thread::sleep_for(std::chrono::microseconds(500));
      admitted = try_reserve(total);
    }
  }
  if (!admitted) {
    stats_.refused.fetch_add(1, std::memory_order_relaxed);
    why = "memory limit reached, retry later";
    return Ingest::Refused;
  }
  if (!parse_request(signal, body, len, ws.parsed, &ws.err)) {
    in_use_.fetch_sub(total, std::memory_order_relaxed);
    stats_.rejected.fetch_add(1, std::memory_order_relaxed);
    why = ws.err;
    return Ingest::Invalid;
  }
  stats_.requests.fetch_add(1, std::memory_order_relaxed);
  stats_.received_items[static_cast<int>(signal)].fetch_add(ws.parsed.items, std::memory_order_relaxed);
  for (int t : targets) deliver(*pipelines_[static_cast<size_t>(t)], w, body, len, ws.parsed, meta, need);
  if (ws.inflated.capacity() > (4u << 20)) ws.inflated.release();
  if (ws.transcoded.capacity() > (4u << 20)) ws.transcoded.release();
  return Ingest::Ok;
}

bool Collector::submit(const std::vector<int>& targets, Signal s, std::string_view data, const Metadata* meta, std::string& why,
                       bool validated) {
  if (targets.empty()) { why = "no downstream pipeline"; return false; }
  ParsedRequest parsed;
  std::string err;
  const uint8_t* d = reinterpret_cast<const uint8_t*>(data.data());
  const bool ok = validated ? count_request(s, d, data.size(), parsed.items, &parsed.resources)
                            : parse_request(s, d, data.size(), parsed, &err);
  if (!ok) {
    why = "invalid request: " + err;
    stats_.rejected.fetch_add(1, std::memory_order_relaxed);
    return false;
  }
  const int64_t need = static_cast<int64_t>(data.size());
  if (!try_reserve(need * static_cast<int64_t>(targets.size()))) {
    stats_.refused.fetch_add(1, std::memory_order_relaxed);
    why = "memory limit reached";
    return false;
  }
  stats_.received_items[static_cast<int>(s)].fetch_add(parsed.items, std::memory_order_relaxed);
  for (int t : targets) deliver(*pipelines_[static_cast<size_t>(t)], -1, d, data.size(), parsed, meta, need);
  return true;
}

void Collector::deliver(Pipeline& p, int worker, const uint8_t* data, size_t n, const ParsedRequest& parsed, const Metadata* meta,
                        int64_t prepaid) {
  if (p.procs.empty()) return to_batcher(p, worker, data, n, parsed, meta, prepaid);
  if (p.cfg.signal == Signal::Traces && p.procs.size() == 1 && p.procs.front()->all_sampled(data, n))
    return to_batcher(p, worker, data, n, parsed, nullptr, prepaid);
  if (p.records) {
    std::string body;
    int64_t filtered = 0;
    if (p.records(data, n, meta, body, filtered)) {
      if (filtered) stats_.filtered_items.fetch_add(static_cast<uint64_t>(filtered), std::memory_order_relaxed);
      if (body.empty()) {
        in_use_.fetch_sub(prepaid, std::memory_order_relaxed);
        return;
      }
      return submit_processed(p, body, meta, worker, prepaid);
    }
  }
  pd::Msg req;
  std::string err;
  const bool wire = p.procs.size() == 1 && p.procs.front()->accepts_envelope();
  if (!(wire ? pd::decode_envelope(p.cfg.signal, data, n, req, 0) : pd::decode_validated(p.cfg.signal, data, n, req, &err))) {
    in_use_.fetch_sub(prepaid, std::memory_order_relaxed);
    return;
  }
  run_processors(p, 0, std::move(req), meta, worker, prepaid);
}

void Collector::run_processors(Pipeline& p, size_t from, pd::Msg&& req, const Metadata* meta, int worker, int64_t prepaid) {
  const Signal s = p.cfg.signal;
  const uint64_t before = pd::count_items(req, s);
  for (size_t i = from; i < p.procs.size(); ++i) {
    Processor& proc = *p.procs[i];
    if (proc.holds_data()) {  // it takes the data; the release path continues from i + 1
      proc.process(s, req, meta);
      in_use_.fetch_sub(prepaid, std::memory_order_relaxed);
      return;
    }
    if (!proc.process(s, req, meta) || req.count(1) == 0) {
      stats_.filtered_items.fetch_add(before, std::memory_order_relaxed);
      in_use_.fetch_sub(prepaid, std::memory_order_relaxed);
      return;
    }
  }
  const uint64_t after = pd::count_items(req, s);
  if (after < before) stats_.filtered_items.fetch_add(before - after, std::memory_order_relaxed);
  std::string body = pd::encode(req);
  req = {};  // free the decoded tree before queueing can block
  submit_processed(p, body, meta, worker, prepaid);
}

void Collector::submit_processed(Pipeline& p, const std::string& body, const Metadata* meta, int worker, int64_t prepaid) {
  const Signal s = p.cfg.signal;
  ParsedRequest parsed;
  std::string err;
  if (!parse_request(s, reinterpret_cast<const uint8_t*>(body.data()), body.size(), parsed, &err)) {
    logf("warn", "pipeline %s: processors produced an invalid request: %s", p.cfg.name.c_str(), err.c_str());
    in_use_.fetch_sub(prepaid, std::memory_order_relaxed);
    return;
  }
  if (worker < 0 && prepaid == 0) {  // released later (tail sampling): reserve now, without waiting
    if (!try_reserve(static_cast<int64_t>(body.size()))) {
      stats_.dropped_items.fetch_add(parsed.items, std::memory_order_relaxed);
      return;
    }
    prepaid = static_cast<int64_t>(body.size());
  }
  to_batcher(p, worker, reinterpret_cast<const uint8_t*>(body.data()), body.size(), parsed, meta, prepaid);
}

void Collector::to_batcher(Pipeline& p, int worker, const uint8_t* data, size_t n, const ParsedRequest& parsed, const Metadata* meta,
                           int64_t prepaid) {
  std::shared_ptr<const Metadata> meta_copy;
  std::string part_key;
  if (!p.cfg.metadata_keys.empty()) {
    auto m = std::make_shared<Metadata>();
    for (const std::string& k : p.cfg.metadata_keys) {
      const std::string lk = lower(k);
      std::string v;
      if (meta != nullptr)
        for (const auto& [hk, hv] : *meta)
          if (hk == lk) v += (v.empty() ? "" : ";") + hv;
      part_key += lk + "=" + v + "\n";
      if (!v.empty()) m->emplace_back(lk, v);
    }
    meta_copy = std::move(m);
  } else if (meta != nullptr && !p.batched) {
    meta_copy = std::make_shared<Metadata>(*meta);  // unbatched requests keep their metadata (headers_setter)
  }
  if (!p.batched) {
    Batch b;
    b.signal = p.cfg.signal;
    b.items = parsed.items;
    b.body = pool_.take(n);
    b.body.assign(data, data + n);
    in_use_.fetch_add(static_cast<int64_t>(n) - prepaid, std::memory_order_relaxed);
    emit(p, std::move(b), std::move(meta_copy));
    return;
  }
  auto add = [&](BatcherSet& bs) {
    Batcher* b = bs.plain.get();
    if (!p.cfg.metadata_keys.empty()) {
      auto it = bs.by_meta.find(part_key);
      if (it == bs.by_meta.end()) {
        if (static_cast<int64_t>(bs.by_meta.size()) >= p.cfg.metadata_cardinality_limit) {
          stats_.dropped_items.fetch_add(parsed.items, std::memory_order_relaxed);
          in_use_.fetch_sub(prepaid, std::memory_order_relaxed);
          int64_t last = last_drop_log_.load();
          if (mono_ns() - last > 1000000000 && last_drop_log_.compare_exchange_strong(last, mono_ns()))
            logf("warn", "pipeline %s: metadata_cardinality_limit reached; dropping data", p.cfg.name.c_str());
          return;
        }
        Pipeline* pp = &p;
        auto nb = std::make_unique<Batcher>(p.cfg.signal, p.cfg.batch_cfg,
                                            [this, pp, meta_copy](Batch&& x) { emit(*pp, std::move(x), meta_copy); }, &in_use_);
        nb->set_pool(&pool_);
        it = bs.by_meta.emplace(part_key, std::move(nb)).first;
      }
      b = it->second.get();
    }
    b->add(data, parsed, mono_ns(), prepaid);
  };
  if (worker >= 0) {
    add(workers_[static_cast<size_t>(worker)]->sets[static_cast<size_t>(p.index)]);
  } else {
    std::lock_guard<std::mutex> lk(p.ext_mu);
    add(*p.ext);
  }
}

bool Collector::try_reserve(int64_t n) {
  const int64_t limit = static_cast<int64_t>(cfg_.memory_limit);
  int64_t cur = in_use_.load(std::memory_order_relaxed);
  while (cur + n <= limit)
    if (in_use_.compare_exchange_weak(cur, cur + n, std::memory_order_relaxed)) return true;
  return false;
}

void Collector::tick(int w, int64_t now_ns) {
  for (BatcherSet& bs : workers_[static_cast<size_t>(w)]->sets) bs.tick(now_ns);
  // Worker 0 also runs the shared batchers (connectors, producers) and, once a second, frees pooled
  // batch buffers that went unused and hands freed heap pages back to the OS.
  if (w == 0) {
    for (auto& p : pipelines_) {
      // A busy shared batcher may be waiting for an exporter. Avoid
      // parking the receiver behind it. Partitioned pipelines still need
      // ticks for keys other than the one currently receiving data.
      std::unique_lock lk(p->ext_mu, std::defer_lock);
      if (!p->cfg.metadata_keys.empty()) lk.lock();
      else if (!lk.try_lock()) continue;
      if (p->ext) p->ext->tick(now_ns);
    }
    if (now_ns >= next_trim_ns_) {
      next_trim_ns_ = now_ns + 1'000'000'000;
      if (pool_.trim() > 0) release_free_memory();
    }
  }
}

// ---- exporting --------------------------------------------------------------------------------------

// A finished batch is shared by every exporter of the pipeline; its bytes are released from the
// memory budget when the last exporter is done with it.
void Collector::emit(Pipeline& p, Batch&& b, std::shared_ptr<const Metadata> meta) {
  auto* raw = new Batch(std::move(b));
  raw->meta = std::move(meta);
  std::shared_ptr<const Batch> sp(raw, [this](Batch* x) {
    in_use_.fetch_sub(static_cast<int64_t>(x->body.size()), std::memory_order_relaxed);
    pool_.give(std::move(x->body));
    delete x;
  });
  for (Exporter* e : p.exporters) enqueue(*e, sp);
}

void Collector::enqueue(Exporter& e, std::shared_ptr<const Batch> b) {
  const int s = static_cast<int>(b->signal);
  const uint64_t items = b->items;
  Exporter::Item item;
  item.weight = std::max<uint64_t>(1, e.cfg.queue_sizer == "items" ? b->items : e.cfg.queue_sizer == "bytes" ? b->body.size() : 1);
  std::unique_lock<std::mutex> lk(e.mu);
  const bool oversize = item.weight > static_cast<uint64_t>(e.cfg.queue_size);
  auto full = [&] { return oversize || e.queued_weight > e.cfg.queue_size - static_cast<int64_t>(item.weight); };
  if (e.cfg.block_on_overflow && !oversize) e.space_cv.wait(lk, [&] { return !full() || e.closed; });
  std::string error;
  if (e.closed || full()) {
    error = e.closed ? "queue closed" : "sending queue full";
  } else if (e.disk) {
    if (!e.disk->push(b->signal, b->items, b->body.data(), b->body.size(), item.seq, error) && error.empty())
      error = "failed to persist batch";
  } else item.batch = b;
  if (!error.empty()) {
    lk.unlock();
    e.dropped[s].fetch_add(items, std::memory_order_relaxed);
    stats_.dropped_items.fetch_add(items, std::memory_order_relaxed);
    int64_t last = last_drop_log_.load();
    int64_t now = mono_ns();
    if (now - last > 1000000000 && last_drop_log_.compare_exchange_strong(last, now))
      logf("warn", "%s: %s, dropping %llu items", e.cfg.name.c_str(), error.c_str(), static_cast<unsigned long long>(items));
    return;
  }
  e.queued_weight += static_cast<int64_t>(item.weight);
  e.queued.fetch_add(static_cast<int64_t>(item.weight), std::memory_order_relaxed);
  e.queue.push_back(std::move(item));
  lk.unlock();
  e.cv.notify_one();
}

void Collector::export_loop(Exporter& e, int idx) {
  ExportClients clients;
  ByteBuf zbuf, jbuf;  // compressed body, JSON body: reused per thread
  uint64_t rng = 0x9E3779B97F4A7C15ull * static_cast<uint64_t>(idx + 1) + reinterpret_cast<uintptr_t>(&e);
  clients.grpc_host = e.addresses.empty() ? e.url[0].host : e.addresses[static_cast<size_t>(idx) % e.addresses.size()];
  while (true) {
    Exporter::Item item;
    {
      std::unique_lock<std::mutex> lk(e.mu);
      e.cv.wait(lk, [&] { return e.closed || !e.queue.empty(); });
      if (e.queue.empty()) return;
      // A persistent queue keeps what is left at shutdown, past the deadline, for the next run.
      if (e.closed && e.disk && mono_ns() > shutdown_deadline_.load()) return;
      item = std::move(e.queue.front());
      e.queue.pop_front();
      e.queued_weight -= static_cast<int64_t>(item.weight);
    }
    // Connector queues charge exactly one slot per batch. Variable-weight
    // exporters must wake all waiters because the first batch may not fit.
    if (e.cfg.kind == ExporterKind::Connector) e.space_cv.notify_one();
    else e.space_cv.notify_all();
    e.queued.fetch_sub(static_cast<int64_t>(item.weight), std::memory_order_relaxed);
    std::shared_ptr<const Batch> b = item.batch;
    if (!b) {
      DiskQueue::Item d;
      if (!e.disk->load(item.seq, d)) {
        logf("error", "%s: could not read queued batch, retaining file", e.cfg.name.c_str());
        continue;
      }
      auto nb = std::make_shared<Batch>();
      nb->signal = d.signal;
      nb->items = d.items;
      nb->body = std::move(d.body);
      b = std::move(nb);
    }
    bool done = true;
    switch (e.cfg.kind) {
      case ExporterKind::Nop:
        e.exported[static_cast<int>(b->signal)].fetch_add(b->items, std::memory_order_relaxed);
        stats_.exported_items[static_cast<int>(b->signal)].fetch_add(b->items, std::memory_order_relaxed);
        stats_.exported_batches.fetch_add(1, std::memory_order_relaxed);
        break;
      case ExporterKind::Debug:
        debug_export(e, *b);
        break;
      default: {
        done = export_batch(e, clients, b, zbuf, jbuf, rng);
        if (zbuf.capacity() > (8u << 20)) zbuf.release();
        if (jbuf.capacity() > (16u << 20)) jbuf.release();
      }
    }
    if (e.disk && done) e.disk->remove(item.seq);
  }
}

void Collector::debug_export(Exporter& e, const Batch& b) {
  bool log = true;
  {  // sampling_initial messages per second, then every sampling_thereafter-th
    std::lock_guard<std::mutex> lk(e.debug_mu);
    const int64_t sec = mono_ns() / 1000000000;
    if (sec != e.debug_window) {
      e.debug_window = sec;
      e.debug_count = 0;
    }
    ++e.debug_count;
    if (e.debug_count > e.cfg.sampling_initial)
      log = e.cfg.sampling_thereafter > 0 && (e.debug_count - e.cfg.sampling_initial) % e.cfg.sampling_thereafter == 0;
  }
  if (log) {
    const std::string text = describe(b.signal, b.body.data(), b.body.size(), e.cfg.verbosity);
    logf("info", "%s: %s", e.cfg.name.c_str(), text.c_str());
  }
  e.exported[static_cast<int>(b.signal)].fetch_add(b.items, std::memory_order_relaxed);
  stats_.exported_items[static_cast<int>(b.signal)].fetch_add(b.items, std::memory_order_relaxed);
  stats_.exported_batches.fetch_add(1, std::memory_order_relaxed);
}

bool Collector::export_batch(Exporter& e, ExportClients& c, const std::shared_ptr<const Batch>& batch, ByteBuf& zbuf, ByteBuf& jbuf, uint64_t& rng) {
  const Batch& b = *batch;
  const int s = static_cast<int>(b.signal);
  const uint8_t* data = b.body.data();
  size_t len = b.body.size();
  const bool grpc_kind = e.cfg.kind == ExporterKind::OtlpGrpc;
  const bool otlp = grpc_kind || e.cfg.kind == ExporterKind::OtlpHttp;
  const bool as_json = e.cfg.json && e.cfg.kind == ExporterKind::OtlpHttp;
  if (as_json) {
    std::string jerr;
    if (!proto_to_json(b.signal, data, len, jbuf, &jerr)) {  // cannot happen for a validated batch
      stats_.dropped_items.fetch_add(b.items, std::memory_order_relaxed);
      e.dropped[s].fetch_add(b.items, std::memory_order_relaxed);
      logf("error", "%s: dropping %llu %s: %s", e.cfg.name.c_str(), static_cast<unsigned long long>(b.items),
           signal_name(b.signal), jerr.c_str());
      return true;
    }
    data = jbuf.data();
    len = jbuf.size();
  }
  Codec codec = otlp ? e.cfg.compression : Codec::None;
  if (codec != Codec::None) {
    if (compress(codec, data, len, zbuf, e.cfg.compression_level)) {
      data = zbuf.data();
      len = zbuf.size();
    } else {
      codec = Codec::None;  // out of memory for the compressor: send it uncompressed
    }
  }
  const std::string_view enc = grpc_kind ? grpc_encoding(codec) : http_encoding(codec);
  // Client authenticators (and headers_setter) add headers per request, from the batch's metadata.
  std::string auth_lines;
  h2::GrpcClient::Headers auth_grpc;
  if (e.auth != nullptr) {
    Metadata hs;
    e.auth->headers(b.meta.get(), hs);
    for (const auto& [k, v] : hs) {
      auth_lines += k + ": " + v + "\r\n";
      auth_grpc.emplace_back(k, v);
    }
  }
  const int64_t now0 = mono_ns();
  if (grpc_kind) {
    if (c.grpc && e.cfg.keepalive_time_ms > 0 && now0 - c.last_used > e.cfg.keepalive_time_ms * 1000000) c.grpc.reset();
    if (!c.grpc) c.grpc = std::make_unique<h2::GrpcClient>(c.grpc_host, e.url[0].port, e.cfg.timeout_ms, e.cfg.tls);
  } else if (otlp) {
    if (c.http[s] && e.cfg.idle_conn_timeout_ms > 0 && now0 - c.last_used > e.cfg.idle_conn_timeout_ms * 1000000) c.http[s]->close();
    if (!c.http[s]) {
      c.http[s] = std::make_unique<HttpClient>(e.url[s].host, e.url[s].port, e.cfg.timeout_ms, e.cfg.tls);
      if (!e.proxy_host.empty()) c.http[s]->set_proxy(e.proxy_host, e.proxy_port);
    }
  }
  c.last_used = now0;
  const int64_t start = mono_ns();
  int64_t interval = e.cfg.retry_initial_ms * 1000000;
  while (true) {
    bool ok = false, retry = false;
    int retry_after_s = -1;
    std::string what, payload;
    if (grpc_kind) {
      h2::GrpcClient::Headers hs = e.grpc_headers;
      hs.insert(hs.end(), auth_grpc.begin(), auth_grpc.end());
      if (!e.cfg.authority.empty()) hs.emplace_back(":authority", e.cfg.authority);
      const h2::GrpcClient::Result g = c.grpc->call(grpc::export_path(b.signal), data, len, enc, hs.empty() ? nullptr : &hs);
      ok = g.status == grpc::kOk;
      // OTLP: RESOURCE_EXHAUSTED is retryable only when the server attached RetryInfo (otherwise it
      // is permanent, e.g. a message over the server's size limit).
      retry = g.status == grpc::kResourceExhausted ? g.retry_info : grpc::retryable(g.status);
      what = g.status < 0 ? "export failed: " + g.error : "export returned gRPC status " + std::to_string(g.status) + " " + g.message;
      payload = g.payload;
    } else if (otlp) {
      const HttpClient::Result h = c.http[s]->post(e.paths[s], as_json ? kJson : kProtobuf, enc, data, len, e.header_lines + auth_lines);
      ok = h.status >= 200 && h.status < 300;
      retry = http_retryable(h.status);
      retry_after_s = h.retry_after_s;
      what = h.status < 0 ? "export failed: " + h.error : "export returned HTTP " + std::to_string(h.status);
      if (ok && !as_json) payload = h.body;
      else if (ok && !h.body.empty() && h.body != "{}") {
        ByteBuf response;
        if (json_response_to_proto(b.signal, h.body, response) && response.size())
          payload.assign(reinterpret_cast<const char*>(response.data()), response.size());
      }
      if (e.cfg.disable_keep_alives) c.http[s]->close();
    } else if (e.cfg.kind == ExporterKind::Sink) {
      ok = e.sink->send(b.signal, data, len, b.meta.get(), what, retry);
    } else if (e.cfg.kind == ExporterKind::Connector) {
      Connector& conn = *connectors_[static_cast<size_t>(e.connector)];
      conn.consume(b.signal, data, len, b.meta.get(), [&](Signal os, std::string_view req, const std::vector<std::string>* only) {
        std::vector<int> targets;
        for (int t : e.connector_targets[static_cast<int>(os)]) {
          const std::string& pname = pipelines_[static_cast<size_t>(t)]->cfg.name;
          if (only == nullptr || std::find(only->begin(), only->end(), pname) != only->end()) targets.push_back(t);
        }
        std::string why;
        const bool unchanged = os == b.signal && req.data() == reinterpret_cast<const char*>(data) && req.size() == len;
        // A transparent hop can keep the input batch (including metadata and
        // its single budget charge) until the last downstream export finishes.
        if (unchanged && !targets.empty() && std::all_of(targets.begin(), targets.end(), [&](int t) {
              const Pipeline& p = *pipelines_[static_cast<size_t>(t)];
              return p.procs.empty() && !p.batched && p.cfg.metadata_keys.empty();
            })) {
          stats_.received_items[static_cast<int>(os)].fetch_add(b.items, std::memory_order_relaxed);
          for (int t : targets)
            for (Exporter* dest : pipelines_[static_cast<size_t>(t)]->exporters) enqueue(*dest, batch);
          return;
        }
        if (!submit(targets, os, req, b.meta.get(), why, unchanged)) {
          e.dropped[s].fetch_add(b.items, std::memory_order_relaxed);
          stats_.dropped_items.fetch_add(b.items, std::memory_order_relaxed);
        }
      });
      ok = true;
    }
    if (ok) {
      int64_t rejected = 0;
      std::string pmsg;
      if (!payload.empty() && partial_success(payload, rejected, pmsg)) {  // logged, as the Go exporters do
        int64_t last = last_drop_log_.load(std::memory_order_relaxed);
        const int64_t now = mono_ns();
        if (now - last > 1000000000 && last_drop_log_.compare_exchange_strong(last, now))
          logf("warn", "%s: partial success: %lld %s rejected: %s", e.cfg.name.c_str(), static_cast<long long>(rejected),
               item_name(b.signal), pmsg.c_str());
      }
      const uint64_t lost = std::min<uint64_t>(b.items, static_cast<uint64_t>(std::max<int64_t>(0, rejected)));
      if (lost) {
        e.dropped[s].fetch_add(lost, std::memory_order_relaxed);
        stats_.dropped_items.fetch_add(lost, std::memory_order_relaxed);
      }
      e.exported[s].fetch_add(b.items - lost, std::memory_order_relaxed);
      stats_.exported_items[s].fetch_add(b.items - lost, std::memory_order_relaxed);
      stats_.exported_batches.fetch_add(1, std::memory_order_relaxed);
      return true;
    }
    stats_.export_failures.fetch_add(1, std::memory_order_relaxed);
    e.failed[s].fetch_add(b.items, std::memory_order_relaxed);
    // +/-50% jitter, like the Go exporterhelper's randomization_factor of 0.5.
    rng ^= rng << 13;
    rng ^= rng >> 7;
    rng ^= rng << 17;
    int64_t wait = interval / 2 + static_cast<int64_t>(rng % static_cast<uint64_t>(std::max<int64_t>(interval, 1)));
    if (retry_after_s > 0) wait = std::max<int64_t>(wait, int64_t{retry_after_s} * 1000000000);
    const int64_t now = mono_ns();
    const bool was_stopping = stopping_.load();
    const int64_t deadline = was_stopping ? shutdown_deadline_.load() : (e.cfg.retry_max_elapsed_ms == 0 ? INT64_MAX : start + e.cfg.retry_max_elapsed_ms * 1000000);
    if (was_stopping && e.disk && retry) return false;
    if (!retry || !e.cfg.retry_enabled || now + wait > deadline) {
      if (retry && e.disk && stopping_.load()) return false;  // persistent queue: try again next run
      stats_.dropped_items.fetch_add(b.items, std::memory_order_relaxed);
      e.dropped[s].fetch_add(b.items, std::memory_order_relaxed);
      int64_t last = last_drop_log_.load(std::memory_order_relaxed);
      if (now - last > 1000000000 && last_drop_log_.compare_exchange_strong(last, now))
        logf("warn", "%s: dropping %llu %s: %s", e.cfg.name.c_str(), static_cast<unsigned long long>(b.items),
             signal_name(b.signal), what.c_str());
      return true;
    }
    stats_.retries.fetch_add(1, std::memory_order_relaxed);
    {
      std::unique_lock<std::mutex> lk(mu_);
      const int64_t until = std::min(now + wait, deadline);
      // A shutdown wakes the wait early; the next failure then uses the shutdown deadline.
      stop_cv_.wait_for(lk, std::chrono::nanoseconds(until - now),
                        [&] { return mono_ns() >= until || stopping_.load() != was_stopping; });
    }
    interval = std::min<int64_t>(interval * 3 / 2, e.cfg.retry_max_interval_ms * 1000000);
  }
}

}  // namespace otl
