#include "config.hpp"

#include <algorithm>
#include <fstream>
#include <map>
#include <set>
#include <sstream>

#include "codec.hpp"
#include "cfg.hpp"
#include "yaml.hpp"

namespace otl {

using yaml::Node;

bool parse_duration_ns(const std::string& s, int64_t& out) {
  if (s.empty()) return false;
  if (s == "0") {
    out = 0;
    return true;
  }
  int64_t total = 0;
  size_t i = 0;
  while (i < s.size()) {
    size_t j = i;
    double v = 0, frac = 0, scale = 1;
    bool digits = false, dot = false;
    for (; j < s.size() && ((s[j] >= '0' && s[j] <= '9') || s[j] == '.'); ++j) {
      if (s[j] == '.') {
        if (dot) return false;
        dot = true;
        continue;
      }
      digits = true;
      if (dot) frac += (s[j] - '0') * (scale /= 10);
      else v = v * 10 + (s[j] - '0');
    }
    if (!digits) return false;
    size_t k = j;
    while (k < s.size() && ((s[k] >= 'a' && s[k] <= 'z') || static_cast<unsigned char>(s[k]) >= 0x80)) ++k;  // µ is UTF-8
    const std::string unit = s.substr(j, k - j);
    double mult;
    if (unit == "ns") mult = 1;
    else if (unit == "us" || unit == "µs") mult = 1e3;
    else if (unit == "ms") mult = 1e6;
    else if (unit == "s") mult = 1e9;
    else if (unit == "m") mult = 60e9;
    else if (unit == "h") mult = 3600e9;
    else return false;
    total += static_cast<int64_t>((v + frac) * mult);
    i = k;
  }
  out = total;
  return true;
}

namespace {

struct Loader {
  ConfigResult res;
  CollectorConfig& cfg;

  // Named component definitions, keyed by full id ("otlp", "otlp/2"); type = part before '/'.
  std::map<std::string, const Node*> receivers, processors, exporters, connectors;

  explicit Loader(CollectorConfig& c) : cfg(c) {}

  bool fail(const std::string& m) {
    res.error = m;
    return false;
  }
  void warn(const std::string& m) { res.warnings.push_back(m); }

  static std::string type_of(const std::string& id) { return id.substr(0, id.find('/')); }

  static std::string scalar(const Node* n, const std::string& def = "") {
    return n != nullptr && n->is_scalar() ? n->value : def;
  }

  bool number(const Node* n, int64_t& out, const std::string& what) {
    if (n == nullptr || n->kind == Node::Null) return true;
    char* end = nullptr;
    const long long v = std::strtoll(n->value.c_str(), &end, 10);
    if (!n->is_scalar() || end == n->value.c_str() || *end != '\0') return fail(what + ": expected a number, got '" + n->value + "'");
    out = v;
    return true;
  }

  bool boolean(const Node* n, bool& out, const std::string& what) {
    if (n == nullptr || n->kind == Node::Null) return true;
    if (n->value == "true") out = true;
    else if (n->value == "false") out = false;
    else return fail(what + ": expected true or false");
    return true;
  }

  bool duration(const Node* n, int64_t& out_ms_or_ns, const std::string& what, bool ms) {
    if (n == nullptr || n->kind == Node::Null) return true;
    int64_t ns;
    if (!parse_duration_ns(n->value, ns)) return fail(what + ": invalid duration '" + n->value + "'");
    out_ms_or_ns = ms ? ns / 1000000 : ns;
    return true;
  }

  // Strips a scheme the Go Collector tolerates on listen endpoints and maps "localhost".
  static std::string listen_addr(const std::string& ep) {
    std::string a = ep;
    const size_t s = a.find("://");
    if (s != std::string::npos) a = a.substr(s + 3);
    if (a.rfind("localhost:", 0) == 0) a = "127.0.0.1" + a.substr(9);
    if (!a.empty() && a[0] == ':') a = "0.0.0.0" + a;
    return a;
  }

  bool section(const Node& root, const char* key, std::map<std::string, const Node*>& into) {
    const Node* s = root.get(key);
    if (s == nullptr || s->kind == Node::Null) return true;
    if (!s->is_map()) return fail(std::string(key) + ": expected a mapping");
    for (const auto& [id, n] : s->map) into[id] = &n;
    return true;
  }

  bool receiver(const std::string& id, const Node* n) {
    const std::string type = type_of(id);
    ReceiverConfig r;
    r.name = id;
    r.http.clear();
    r.grpc.clear();
    r.type = type;
    if (type == "nop" || is_producer(type)) {
      r.settings = *n;
      cfg.receiver_list.push_back(r);
      return true;
    }
    if (type != "otlp") return fail("receiver " + id + ": type '" + type + "' is not supported");
    cfg::Section section(n, "receivers::" + id);
    section.allow({"protocols"});
    auto protocols = section.sub("protocols");
    protocols.allow({"grpc", "http"});
    auto security = [](const cfg::Section& proto, ServerTls& tls, std::string& auth) {
      if (proto.has("tls")) {
        auto t = proto.sub("tls");
        t.allow({"cert_file", "key_file", "client_ca_file", "min_version", "max_version"});
        tls.enabled = true;
        auto& o = tls.options;
        o.cert_file = t.str("cert_file");
        o.key_file = t.str("key_file");
        o.client_ca_file = t.str("client_ca_file");
        o.min_version = t.str("min_version", "1.2");
        o.max_version = t.str("max_version");
        if (o.cert_file.empty() || o.key_file.empty()) t.fail("requires cert_file and key_file");
        if ((o.min_version != "1.2" && o.min_version != "1.3") ||
            (!o.max_version.empty() && (o.max_version < o.min_version || (o.max_version != "1.2" && o.max_version != "1.3"))))
          t.fail("expected TLS versions 1.2 or 1.3 in ascending order");
      }
      if (proto.has("auth")) {
        auth = proto.sub("auth").allow({"authenticator"}).str("authenticator");
        if (auth.empty()) proto.fail("auth.authenticator is required");
      }
    };
    if (protocols.node() && protocols.node()->get("grpc")) {
      auto g = protocols.sub("grpc");
      g.allow({"endpoint", "tls", "auth", "include_metadata", "max_recv_msg_size_mib", "max_concurrent_streams", "keepalive"});
      r.grpc = listen_addr(g.str("endpoint", "localhost:4317"));
      int64_t mib = g.num("max_recv_msg_size_mib", 0);
      if (mib < 0 || mib > 4095) g.fail("invalid max_recv_msg_size_mib");
      r.grpc_max_message = static_cast<size_t>(mib) << 20;
      r.grpc_include_metadata = g.boolean("include_metadata", false);
      r.max_concurrent_streams = g.num("max_concurrent_streams", 0);
      auto k = g.sub("keepalive").sub("server_parameters");
      r.max_connection_idle_ms = k.duration_ms("max_connection_idle", 0);
      r.max_connection_age_ms = k.duration_ms("max_connection_age", 0);
      r.max_connection_age_grace_ms = k.duration_ms("max_connection_age_grace", 0);
      security(g, r.grpc_tls, r.grpc_auth);
    }
    if (protocols.node() && protocols.node()->get("http")) {
      auto h = protocols.sub("http");
      h.allow({"endpoint", "tls", "auth", "include_metadata", "max_request_body_size", "cors", "compression_algorithms",
               "response_headers", "traces_url_path", "metrics_url_path", "logs_url_path", "profiles_url_path",
               "read_header_timeout", "write_timeout", "idle_timeout"});
      r.http = listen_addr(h.str("endpoint", "localhost:4318"));
      int64_t bytes = h.num("max_request_body_size", 0);
      if (bytes < 0) h.fail("invalid max_request_body_size");
      r.http_max_body = bytes;
      r.http_include_metadata = h.boolean("include_metadata", false);
      r.read_header_timeout_ms = h.duration_ms("read_header_timeout", 0);
      r.write_timeout_ms = h.duration_ms("write_timeout", 0);
      r.idle_timeout_ms = h.duration_ms("idle_timeout", 0);
      auto cors = h.sub("cors");
      r.cors.allowed_origins = cors.list("allowed_origins");
      r.cors.allowed_headers = cors.list("allowed_headers");
      r.cors.exposed_headers = cors.list("exposed_headers");
      r.cors.max_age = cors.num("max_age", 0);
      for (auto& [k, v] : h.sub("response_headers").entries()) r.response_headers.emplace_back(k, v.value());
      for (const auto& name : h.list("compression_algorithms")) {
        Codec codec;
        if (!codec_from_http(name, codec) || !codec_available(codec)) h.fail("unsupported compression " + name);
        r.http_codecs.push_back(codec);
      }
      std::set<std::string> paths;
      for (Signal sig : kAllSignals) {
        auto& path = r.paths[static_cast<int>(sig)];
        path = h.str((std::string(signal_name(sig)) + "_url_path").c_str(), signal_path(sig));
        if (path.empty() || path.front() != '/' || !paths.insert(path).second) h.fail("invalid or duplicate signal path");
      }
      security(h, r.http_tls, r.http_auth);
    }
    if (r.http.empty() && r.grpc.empty()) return fail("receiver " + id + ": no protocols enabled");
    cfg.receiver_list.push_back(r);
    return true;
  }

  bool exporter(const std::string& id, const Node* n) {
    const std::string type = type_of(id);
    ExporterConfig e;
    e.name = id;
    e.type = type;
    cfg::Section settings(n, "exporters::" + id);
    auto q = settings.sub("sending_queue");
    q.allow({"enabled", "num_consumers", "queue_size", "block_on_overflow", "sizer", "storage"});
    e.queue_enabled = q.boolean("enabled", true);
    e.queue_size = q.num("queue_size", e.queue_size);
    e.queue_sizer = q.str("sizer", "requests");
    e.block_on_overflow = q.boolean("block_on_overflow", false);
    e.storage = q.str("storage");
    int64_t consumers = q.num("num_consumers", e.consumers);
    if (consumers < 1 || consumers > 1024 || e.queue_size < 1) q.fail("invalid num_consumers or queue_size");
    e.consumers = static_cast<int>(consumers);
    if (e.queue_sizer != "requests" && e.queue_sizer != "items" && e.queue_sizer != "bytes")
      q.fail("sizer must be requests, items or bytes");
    if (!e.storage.empty() && !e.queue_enabled) q.fail("storage requires an enabled queue");
    auto retry = settings.sub("retry_on_failure");
    e.retry_enabled = retry.boolean("enabled", true);
    e.retry_initial_ms = retry.duration_ms("initial_interval", e.retry_initial_ms);
    e.retry_max_interval_ms = retry.duration_ms("max_interval", e.retry_max_interval_ms);
    e.retry_max_elapsed_ms = retry.duration_ms("max_elapsed_time", e.retry_max_elapsed_ms);
    if (e.retry_enabled && (e.retry_initial_ms <= 0 || e.retry_max_interval_ms < e.retry_initial_ms))
      retry.fail("expected a positive initial_interval no larger than max_interval");
    if (is_export_sink(type)) {
      e.kind = ExporterKind::Sink;
      e.settings = *n;
      std::erase_if(e.settings.map, [](const auto& kv) { return kv.first == "sending_queue" || kv.first == "retry_on_failure"; });
      if (!q.has("num_consumers")) e.consumers = 1;
      cfg.exporter_list.push_back(std::move(e));
      return true;
    }
    e.compression = Codec::Gzip;  // the Go OTLP exporters compress with gzip by default
    if (type == "otlp_http" || type == "otlphttp") e.kind = ExporterKind::OtlpHttp;
    else if (type == "otlp_grpc" || type == "otlp") e.kind = ExporterKind::OtlpGrpc;
    else if (type == "debug" || type == "logging") e.kind = ExporterKind::Debug;
    else if (type == "nop") e.kind = ExporterKind::Nop;
    else return fail("exporter " + id + ": type '" + type + "' is not supported");
    if (n == nullptr || n->kind == Node::Null) {
      if (e.kind == ExporterKind::OtlpHttp || e.kind == ExporterKind::OtlpGrpc) return fail("exporter " + id + ": endpoint is required");
      cfg.exporter_list.push_back(e);
      return true;
    }
    if (e.kind == ExporterKind::Debug) {
      const std::string v = scalar(n->get("verbosity"), "basic");
      e.sampling_initial = settings.num("sampling_initial", e.sampling_initial);
      e.sampling_thereafter = settings.num("sampling_thereafter", e.sampling_thereafter);
      e.verbosity = v == "detailed" ? 2 : v == "normal" ? 1 : 0;
      cfg.exporter_list.push_back(e);
      return true;
    }
    if (e.kind == ExporterKind::Nop) {
      cfg.exporter_list.push_back(e);
      return true;
    }
    e.endpoint = scalar(n->get("endpoint"));
    if (settings.has("auth")) {
      e.auth = settings.sub("auth").str("authenticator");
      if (e.auth.empty()) settings.fail("auth.authenticator is required");
    }
    e.proxy_url = settings.str("proxy_url");
    e.authority = settings.str("authority");
    e.balancer_name = settings.str("balancer_name");
    e.keepalive_time_ms = settings.sub("keepalive").duration_ms("time", 0);
    e.disable_keep_alives = settings.boolean("disable_keep_alives", false);
    e.idle_conn_timeout_ms = settings.duration_ms("idle_conn_timeout", 0);
    for (Signal sig : kAllSignals)
      e.signal_endpoints[static_cast<int>(sig)] = scalar(n->get(std::string(signal_name(sig)) + "_endpoint"));
    if (e.endpoint.empty()) {
      if (e.kind == ExporterKind::OtlpGrpc) return fail("exporter " + id + ": endpoint is required");
      for (const auto& pipeline : cfg.pipelines)
        if (std::count(pipeline.exporters.begin(), pipeline.exporters.end(), id) &&
            e.signal_endpoints[static_cast<int>(pipeline.signal)].empty())
          return fail("exporter " + id + ": endpoint is required for " + signal_name(pipeline.signal));
      for (const auto& path : e.signal_endpoints)
        if (!path.empty()) { e.endpoint = path; break; }
    }
    // TLS, with the Go Collector's defaults: OTLP/HTTP follows the URL scheme; OTLP/gRPC is secure
    // unless tls.insecure is true or the endpoint says http://.
    const Node* tls = n->get("tls");
    bool insecure = false;
    if (tls != nullptr) {
      if (!boolean(tls->get("insecure"), insecure, "exporter " + id + " tls.insecure") ||
          !boolean(tls->get("insecure_skip_verify"), e.tls.insecure_skip_verify, "exporter " + id + " tls.insecure_skip_verify"))
        return false;
      e.tls.ca_file = scalar(tls->get("ca_file"));
      e.tls.cert_file = scalar(tls->get("cert_file"));
      e.tls.key_file = scalar(tls->get("key_file"));
      e.tls.server_name = scalar(tls->get("server_name_override"));
      if (e.tls.cert_file.empty() != e.tls.key_file.empty()) return fail("exporter " + id + ": tls needs both cert_file and key_file");
    }
    if (e.kind == ExporterKind::OtlpGrpc)
      e.tls.enabled = e.endpoint.rfind("https://", 0) == 0 || (!insecure && e.endpoint.rfind("http://", 0) != 0);
    const bool grpc = e.kind == ExporterKind::OtlpGrpc;
    const std::string comp = scalar(n->get("compression"), "gzip");
    if (!codec_from_config(comp, grpc, e.compression))
      return fail("exporter " + id + ": compression '" + comp + "' is not supported (" +
                  (grpc ? "gzip, zstd, snappy or none" : "gzip, zlib, deflate, zstd, snappy, x-snappy-framed, lz4 or none") + ")");
    if (!codec_available(e.compression))
      return fail("exporter " + id + ": compression '" + comp + "' is not available in this build");
    if (const Node* cp = n->get("compression_params")) {
      int64_t level = 0;
      if (!number(cp->get("level"), level, "exporter " + id + " compression_params.level")) return false;
      e.compression_level = static_cast<int>(level);
    }
    if (const Node* en = n->get("encoding")) {
      const std::string v = scalar(en);
      if (grpc) warn("exporter " + id + ": encoding applies to otlp_http only and was ignored");
      else if (v == "json") e.json = true;
      else if (v != "proto" && !v.empty()) return fail("exporter " + id + ": encoding '" + v + "' is not supported (proto or json)");
    }
    if (const Node* hs = n->get("headers"); hs != nullptr && hs->is_map())
      for (const auto& [k, v] : hs->map) e.headers.emplace_back(k, scalar(&v));
    int64_t timeout_ms = e.timeout_ms;
    if (!duration(n->get("timeout"), timeout_ms, "exporter " + id + " timeout", true)) return false;
    e.timeout_ms = static_cast<int>(timeout_ms);
    cfg.exporter_list.push_back(e);
    return true;
  }

  bool run(const Node& root) {
    if (!root.is_map()) return fail("the configuration must be a mapping");
    if (!section(root, "receivers", receivers) || !section(root, "processors", processors) ||
        !section(root, "exporters", exporters))
      return false;
    if (!section(root, "connectors", connectors)) return false;
    cfg.extensions.clear();
    cfg.connectors.clear();
    cfg::Section conf(&root, "config");
    auto extensions = conf.sub("extensions");
    for (const std::string& id : conf.sub("service").list("extensions")) {
      if (!extensions.node() || !extensions.node()->get(id)) return fail("extension " + id + " is not defined");
      auto ext = extensions.sub(id.c_str());
      const std::string type = type_of(id);
      if (type == "health_check") {
        cfg.health_listen = listen_addr(ext.str("endpoint", "localhost:13133"));
        cfg.health_path = ext.str("path", "/");
      } else if (type == "zpages") {
        cfg.zpages_listen = listen_addr(ext.str("endpoint", "localhost:55679"));
      } else if (type == "file_storage" || is_authenticator(type)) {
        cfg.extensions.push_back({id, type, *extensions.node()->get(id)});
      } else return fail("extension " + id + " is not supported");
    }
    // Self-metrics: service.telemetry.metrics.address, or a Prometheus pull reader.
    if (const Node* svc = root.get("service"); svc != nullptr)
      if (const Node* t = svc->get("telemetry"); t != nullptr)
        if (const Node* m = t->get("metrics"); m != nullptr && m->is_map() && scalar(m->get("level")) != "none") {
          if (const Node* a = m->get("address")) cfg.metrics_listen = listen_addr(scalar(a));
          if (const Node* rs = m->get("readers"); rs != nullptr && rs->is_seq())
            for (const Node& r : rs->seq)
              if (const Node* pr = r.get("pull"); pr != nullptr)
                if (const Node* ex = pr->get("exporter"); ex != nullptr)
                  if (const Node* prom = ex->get("prometheus"); prom != nullptr)
                    cfg.metrics_listen = listen_addr(scalar(prom->get("host"), "localhost") + ":" + scalar(prom->get("port"), "8888"));
        }
    const Node* service = root.get("service");
    const Node* pipelines = service != nullptr ? service->get("pipelines") : nullptr;
    if (pipelines == nullptr || !pipelines->is_map() || pipelines->map.empty()) return fail("service.pipelines is required");

    cfg.receiver_list.clear();
    cfg.exporter_list.clear();
    cfg.pipelines.clear();
    std::map<std::string, bool> used_receivers, used_exporters;
    bool any_memory_limiter = false;
    for (const auto& [pid, p] : pipelines->map) {
      const std::string type = type_of(pid);
      PipelineConfig pc;
      pc.name = pid;
      if (type == "traces") pc.signal = Signal::Traces;
      else if (type == "metrics") pc.signal = Signal::Metrics;
      else if (type == "logs") pc.signal = Signal::Logs;
      else if (type == "profiles") pc.signal = Signal::Profiles;
      else return fail("pipeline " + pid + ": signal '" + type + "' is not supported (traces, metrics, logs, profiles)");
      auto list = [&](const char* key, std::vector<std::string>& out) {
        if (const Node* l = p.get(key)) {
          if (l->is_seq())
            for (const Node& x : l->seq) out.push_back(x.value);
          else if (l->is_scalar())
            out.push_back(l->value);
        }
      };
      std::vector<std::string> procs;
      list("receivers", pc.receivers);
      list("processors", procs);
      list("exporters", pc.exporters);
      if (pc.receivers.empty()) return fail("pipeline " + pid + " must have at least one receiver");
      if (pc.exporters.empty()) return fail("pipeline " + pid + " must have at least one exporter");
      pc.batch = false;
      for (const std::string& r : pc.receivers) {
        if (!receivers.count(r) && !connectors.count(r)) return fail("pipeline " + pid + " references receiver " + r + ", which is not defined");
        used_receivers[r] = true;
      }
      for (const std::string& e : pc.exporters) {
        if (!exporters.count(e) && !connectors.count(e)) return fail("pipeline " + pid + " references exporter " + e + ", which is not defined");
        used_exporters[e] = true;
      }
      for (const std::string& pr : procs) {
        auto it = processors.find(pr);
        if (it == processors.end()) return fail("pipeline " + pid + " references processor " + pr + ", which is not defined");
        const Node* n = it->second;
        const std::string ptype = type_of(pr);
        if (ptype == "batch") {
          if (pc.signal == Signal::Profiles) return fail("profiles cannot be batched across request dictionaries");
          pc.batch = true;
          auto batch = cfg::Section(n, "processors::" + pr);
          pc.metadata_keys = batch.list("metadata_keys");
          pc.metadata_cardinality_limit = batch.num("metadata_cardinality_limit", 1000);
          if (pc.metadata_cardinality_limit < 1) batch.fail("metadata_cardinality_limit must be positive");
          int64_t v = 0;
          if (n != nullptr && n->kind != Node::Null) {
            if (!number(n->get("send_batch_size"), v = static_cast<int64_t>(pc.batch_cfg.send_batch_size), "processor " + pr + " send_batch_size")) return false;
            pc.batch_cfg.send_batch_size = static_cast<uint64_t>(std::max<int64_t>(1, v));
            v = static_cast<int64_t>(pc.batch_cfg.send_batch_max_size);
            if (!number(n->get("send_batch_max_size"), v, "processor " + pr + " send_batch_max_size")) return false;
            pc.batch_cfg.send_batch_max_size = static_cast<uint64_t>(std::max<int64_t>(0, v));
            if (!duration(n->get("timeout"), pc.batch_cfg.timeout_ns, "processor " + pr + " timeout", false)) return false;
          }
        } else if (ptype == "memory_limiter") {
          int64_t mib = 0;
          if (n != nullptr && n->kind != Node::Null) {
            if (!number(n->get("limit_mib"), mib, "processor " + pr + " limit_mib")) return false;
            if (n->get("limit_percentage")) warn("processor " + pr + ": limit_percentage is not supported; use limit_mib");
          }
          if (mib > 0) {
            const size_t bytes = static_cast<size_t>(mib) << 20;
            cfg.memory_limit = any_memory_limiter ? std::min(cfg.memory_limit, bytes) : bytes;
            any_memory_limiter = true;
          }
        } else if (is_data_processor(ptype)) {
          if (pc.batch) return fail("pipeline " + pid + ": batch must follow data processors");
          pc.processors.push_back({pr, ptype, *n});
        } else {
          return fail("processor " + pr + ": type '" + ptype + "' is not supported");
        }
      }
      cfg.pipelines.push_back(pc);
    }
    for (const auto& [id, n] : receivers)
      if (used_receivers[id] && !receiver(id, n)) return false;
    for (const auto& [id, n] : exporters)
      if (used_exporters[id] && !exporter(id, n)) return false;
    for (const auto& r : cfg.receiver_list) {
      if (!is_producer(r.type)) continue;
      const Signal output = r.type == "zipkin" ? Signal::Traces : r.type == "filelog" ? Signal::Logs : Signal::Metrics;
      for (const auto& p : cfg.pipelines)
        if (std::count(p.receivers.begin(), p.receivers.end(), r.name) && p.signal != output)
          return fail("receiver " + r.name + " cannot produce " + signal_name(p.signal));
    }
    for (const auto& p : cfg.pipelines)
      for (const auto& e : p.exporters)
        if (type_of(e) == "prometheus" && p.signal != Signal::Metrics)
          return fail("prometheus exporter requires metrics");
    // Sort connectors in flow order. A downstream connector must stay live until its inputs drain.
    std::map<std::string, std::set<std::string>> deps;
    for (const auto& [id, n] : connectors) {
      if (!used_receivers.count(id) && !used_exporters.count(id)) continue;
      if (!is_connector(type_of(id))) return fail("unknown connector " + id);
      if (receivers.count(id) || exporters.count(id)) return fail("ambiguous connector " + id);
      if (!used_receivers.count(id) || !used_exporters.count(id)) return fail("connector " + id + " requires upstream and downstream pipelines");
      auto& before = deps[id];
      std::set<Signal> input, output;
      std::set<std::string> targets;
      for (const auto& p : cfg.pipelines) {
        if (std::count(p.exporters.begin(), p.exporters.end(), id)) {
          input.insert(type_of(id) == "count" ? Signal::Metrics : p.signal);
          for (const auto& r : p.receivers) if (connectors.count(r)) before.insert(r);
        }
        if (std::count(p.receivers.begin(), p.receivers.end(), id)) {
          output.insert(p.signal);
          targets.insert(p.name);
        }
      }
      if (input != output) return fail("connector " + id + " has incompatible signals");
      if (type_of(id) == "routing") {
        auto route = cfg::Section(n, "connectors::" + id);
        auto check = [&](const std::vector<std::string>& names) {
          for (const auto& name : names) if (!targets.count(name)) route.fail("invalid target " + name);
        };
        check(route.list("default_pipelines"));
        for (auto& row : route.seq("table")) check(row.list("pipelines"));
      }
    }
    while (!deps.empty()) {
      auto it = std::find_if(deps.begin(), deps.end(), [](const auto& d) { return d.second.empty(); });
      if (it == deps.end()) return fail("cycle in connector pipelines");
      std::string id = it->first;
      deps.erase(it);
      cfg.connectors.push_back({id, type_of(id), *connectors[id]});
      for (auto& [other, before] : deps) before.erase(id);
    }
    // Two receivers on one address would fail to bind; say so clearly.
    std::map<std::string, std::string> seen;
    for (const ReceiverConfig& r : cfg.receiver_list)
      for (const std::string* a : {&r.http, &r.grpc}) {
        if (a->empty() || (a->size() >= 2 && a->substr(a->size() - 2) == ":0")) continue;  // port 0: any free port
        if (seen.count(*a)) return fail("receivers " + seen[*a] + " and " + r.name + " both listen on " + *a);
        seen[*a] = r.name;
      }
    res.ok = true;
    return true;
  }
};

}  // namespace

static ConfigResult configure(const Node& root, CollectorConfig& out) {
  CollectorConfig next = out;
  Loader loader(next);
  try {
    if (loader.run(root)) out = std::move(next);
  } catch (const cfg::Error& e) {
    loader.fail(e.what());
  }
  return loader.res;
}

ConfigResult load_config_text(const std::string& text, CollectorConfig& out) {
  Node root;
  std::string err;
  if (!yaml::parse(text, root, &err)) return {false, "YAML: " + err, {}};
  return configure(root, out);
}

ConfigResult load_configs(const std::vector<std::string>& files, const std::vector<std::string>& overrides,
                          CollectorConfig& out) {
  Node root;
  std::string err;
  for (const std::string& path : files) {
    std::string text;
    if (!yaml::resolve_uri("file", path, text, &err)) return {false, err, {}};
    Node part;
    if (!yaml::parse(text, part, &err)) return {false, path + ": " + err, {}};
    yaml::merge(root, part);
  }
  for (const auto& arg : overrides) {
    Node part;
    if (!yaml::parse_path_assignment(arg, part, &err)) return {false, err, {}};
    yaml::merge(root, part);
  }
  return configure(root, out);
}

ConfigResult load_config_file(const std::string& path, CollectorConfig& out) {
  return load_configs({path}, {}, out);
}

}  // namespace otl
