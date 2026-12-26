// Exporters other than OTLP: file, prometheus (a scrape endpoint) and loadbalancing.

#include <netdb.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cmath>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <ctime>
#include <map>
#include <set>
#include <thread>

#include "codec.hpp"
#include "components.hpp"
#include "h2.hpp"
#include "http_server.hpp"
#include "otlp_json.hpp"
#include "pdata.hpp"
#include "proto.hpp"
#include "util.hpp"

namespace otl {

namespace {

// ---- file -------------------------------------------------------------------------------------------

class FileExporter : public ExportSink {
 public:
  explicit FileExporter(const cfg::Section& s) {
    s.allow({"path", "format", "rotation", "flush_interval", "append", "compression", "group_by", "encoding"});
    path_ = s.str("path");
    if (path_.empty()) s.fail("path is required");
    format_ = s.str("format", "json");
    if (format_ != "json" && format_ != "proto") s.fail("format must be json or proto");
    append_ = s.boolean("append", false);
    const std::string comp = s.str("compression");
    if (!comp.empty() && comp != "zstd") s.fail("compression must be zstd");
    zstd_ = comp == "zstd";
    if (zstd_ && !codec_available(Codec::Zstd)) s.fail("zstd is not available in this build");
    flush_ms_ = s.duration_ms("flush_interval", 1000);
    if (s.has("rotation")) {
      const cfg::Section r = s.sub("rotation");
      r.allow({"max_megabytes", "max_days", "max_backups", "localtime"});
      max_bytes_ = static_cast<uint64_t>(r.num("max_megabytes", 100)) << 20;
      max_backups_ = static_cast<int>(r.num("max_backups", 100));
    }
  }
  ~FileExporter() override { stop(); }

  bool start(std::string& err) override {
    f_ = std::fopen(path_.c_str(), append_ || max_bytes_ > 0 ? "ab" : "wb");
    if (f_ == nullptr) {
      err = "cannot open " + path_ + ": " + std::strerror(errno);
      return false;
    }
    std::fseek(f_, 0, SEEK_END);
    size_ = static_cast<uint64_t>(std::ftell(f_));
    flusher_ = std::thread([this] {
      std::unique_lock<std::mutex> lk(mu_);
      while (!stopping_) {
        cv_.wait_for(lk, std::chrono::milliseconds(std::max<int64_t>(flush_ms_, 10)));
        if (f_ != nullptr) std::fflush(f_);
      }
    });
    return true;
  }

  void stop() override {
    {
      std::lock_guard<std::mutex> lk(mu_);
      if (stopping_) return;
      stopping_ = true;
    }
    cv_.notify_all();
    if (flusher_.joinable()) flusher_.join();
    if (f_ != nullptr) std::fclose(f_);
    f_ = nullptr;
  }

  bool send(Signal s, const uint8_t* d, size_t n, const Metadata*, std::string& err, bool& retryable) override {
    std::string rec;
    if (format_ == "json") {
      ByteBuf j;
      if (!proto_to_json(s, d, n, j, &err)) {
        retryable = false;
        return false;
      }
      rec.assign(reinterpret_cast<const char*>(j.data()), j.size());
    } else {
      rec.assign(reinterpret_cast<const char*>(d), n);
    }
    if (zstd_) {
      ByteBuf z;
      compress(Codec::Zstd, reinterpret_cast<const uint8_t*>(rec.data()), rec.size(), z);
      rec.assign(reinterpret_cast<const char*>(z.data()), z.size());
    }
    std::lock_guard<std::mutex> lk(mu_);
    if (f_ == nullptr) {
      err = "file exporter is stopped";
      retryable = false;
      return false;
    }
    if (max_bytes_ > 0 && size_ > 0 && size_ + rec.size() + 5 > max_bytes_) rotate();
    if (format_ == "proto" || zstd_) {  // length-prefixed records (big-endian, as the Go exporter)
      const uint32_t len = static_cast<uint32_t>(rec.size());
      const uint8_t pre[4] = {static_cast<uint8_t>(len >> 24), static_cast<uint8_t>(len >> 16), static_cast<uint8_t>(len >> 8),
                              static_cast<uint8_t>(len)};
      std::fwrite(pre, 1, 4, f_);
      size_ += 4;
    }
    std::fwrite(rec.data(), 1, rec.size(), f_);
    size_ += rec.size();
    if (format_ == "json" && !zstd_) {
      std::fputc('\n', f_);
      ++size_;
    }
    if (std::ferror(f_)) {
      err = "write to " + path_ + " failed";
      retryable = true;
      std::clearerr(f_);
      return false;
    }
    return true;
  }

 private:
  void rotate() {
    std::fclose(f_);
    char stamp[32];
    const std::time_t t = std::time(nullptr);
    std::tm tm{};
    gmtime_r(&t, &tm);
    std::strftime(stamp, sizeof stamp, "%Y-%m-%dT%H-%M-%S", &tm);
    const size_t dot = path_.rfind('.');
    const std::string base = dot == std::string::npos ? path_ : path_.substr(0, dot);
    const std::string ext = dot == std::string::npos ? "" : path_.substr(dot);
    std::string backup = base + "-" + stamp + ext;
    for (int i = 1; access(backup.c_str(), F_OK) == 0; ++i) backup = base + "-" + stamp + "." + std::to_string(i) + ext;
    std::rename(path_.c_str(), backup.c_str());
    backups_.push_back(backup);
    while (max_backups_ > 0 && static_cast<int>(backups_.size()) > max_backups_) {
      std::remove(backups_.front().c_str());
      backups_.erase(backups_.begin());
    }
    f_ = std::fopen(path_.c_str(), "wb");
    size_ = 0;
  }

  std::string path_, format_;
  bool append_ = false, zstd_ = false;
  int64_t flush_ms_ = 1000;
  uint64_t max_bytes_ = 0;
  int max_backups_ = 100;
  std::vector<std::string> backups_;
  std::FILE* f_ = nullptr;
  uint64_t size_ = 0;
  std::mutex mu_;
  std::condition_variable cv_;
  bool stopping_ = false;
  std::thread flusher_;
};

// ---- prometheus -------------------------------------------------------------------------------------

std::string prom_name(std::string_view in) {
  std::string out;
  for (char c : in) out.push_back(std::isalnum(static_cast<unsigned char>(c)) || c == '_' || c == ':' ? c : '_');
  if (!out.empty() && std::isdigit(static_cast<unsigned char>(out[0]))) out = "_" + out;
  std::string collapsed;
  for (char c : out)
    if (!(c == '_' && !collapsed.empty() && collapsed.back() == '_')) collapsed.push_back(c);
  return collapsed;
}

std::string prom_label(std::string_view in) {
  std::string out = prom_name(in);
  for (char& c : out)
    if (c == ':') c = '_';
  return out;
}

std::string unit_suffix(std::string_view unit) {
  static const std::map<std::string, std::string> kUnits = {
      {"d", "days"},       {"h", "hours"},      {"min", "minutes"},     {"s", "seconds"},   {"ms", "milliseconds"},
      {"us", "microseconds"}, {"ns", "nanoseconds"}, {"By", "bytes"},  {"KiBy", "kibibytes"}, {"MiBy", "mebibytes"},
      {"GiBy", "gibibytes"}, {"KBy", "kilobytes"}, {"MBy", "megabytes"}, {"GBy", "gigabytes"}, {"m", "meters"},
      {"V", "volts"},      {"A", "amperes"},    {"J", "joules"},        {"W", "watts"},     {"g", "grams"},
      {"Cel", "celsius"},  {"Hz", "hertz"},     {"%", "percent"}};
  if (unit.empty() || unit.front() == '{') return "";
  const size_t slash = unit.find('/');
  std::string main(unit.substr(0, slash)), per = slash == std::string_view::npos ? "" : std::string(unit.substr(slash + 1));
  auto conv = [&](const std::string& u) {
    auto it = kUnits.find(u);
    return it != kUnits.end() ? it->second : (u.empty() || u.front() == '{' ? "" : prom_name(u));
  };
  std::string out = main == "1" ? "" : conv(main);
  if (!per.empty()) {
    static const std::map<std::string, std::string> kPer = {{"s", "second"}, {"m", "minute"}, {"h", "hour"}, {"d", "day"}};
    auto it = kPer.find(per);
    out += (out.empty() ? "" : "_") + std::string("per_") + (it != kPer.end() ? it->second : conv(per));
  }
  return out;
}

std::string escape_label_value(const std::string& v) {
  std::string out;
  for (char c : v) {
    if (c == '\\' || c == '"') out.push_back('\\');
    if (c == '\n') {
      out += "\\n";
      continue;
    }
    out.push_back(c);
  }
  return out;
}

std::string fmt(double d) {
  if (std::isnan(d)) return "NaN";
  if (std::isinf(d)) return d > 0 ? "+Inf" : "-Inf";
  char b[40];
  std::snprintf(b, sizeof b, "%.17g", d);
  return b;
}

class PrometheusExporter : public ExportSink {
 public:
  explicit PrometheusExporter(const cfg::Section& s) {
    s.allow({"endpoint", "namespace", "const_labels", "send_timestamps", "metric_expiration", "resource_to_telemetry_conversion",
             "enable_open_metrics", "add_metric_suffixes", "tls", "without_scope_info", "translation_strategy"});
    endpoint_ = s.str("endpoint");
    if (endpoint_.empty()) s.fail("endpoint is required");
    ns_ = s.str("namespace");
    timestamps_ = s.boolean("send_timestamps", false);
    expiration_ns_ = s.duration_ns("metric_expiration", 300'000'000'000);
    suffixes_ = s.boolean("add_metric_suffixes", true);
    for (auto& [k, v] : s.sub("const_labels").entries()) const_labels_.emplace_back(prom_label(k), v.value());
    if (s.has("resource_to_telemetry_conversion")) {
      const cfg::Section r = s.sub("resource_to_telemetry_conversion");
      r.allow({"enabled"});
      resource_labels_ = r.boolean("enabled", false);
    }
    if (s.has("tls")) s.fail("tls on the prometheus endpoint is not supported");
  }
  ~PrometheusExporter() override { stop(); }

  bool start(std::string& err) override {
    HttpServerConfig hc;
    std::string host;
    int port = 0;
    std::string ep = endpoint_;
    if (ep.rfind("localhost:", 0) == 0) ep = "127.0.0.1" + ep.substr(9);
    if (!split_host_port(ep, host, port)) {
      err = "prometheus exporter: invalid endpoint " + endpoint_;
      return false;
    }
    hc.host = host;
    hc.port = port;
    hc.workers = 1;
    hc.max_body = 64 * 1024;
    server_ = std::make_unique<HttpServer>(hc, [this](int, const HttpRequest& r, HttpResponse& resp) {
      if (r.path != "/metrics") {
        resp.status = 404;
        return;
      }
      resp.content_type = "text/plain; version=0.0.4; charset=utf-8";
      resp.body = render();
    });
    return server_->start(&err);
  }
  void stop() override {
    if (server_) server_->stop();
    server_.reset();
  }
  int port() const override { return server_ ? server_->port() : 0; }

  bool send(Signal s, const uint8_t* d, size_t n, const Metadata*, std::string& err, bool& retryable) override {
    if (s != Signal::Metrics) return true;
    pd::Msg req;
    if (!pd::decode(om::MetricsRequest, d, n, req, &err)) {
      retryable = false;
      return false;
    }
    const int64_t now = mono_ns();
    std::lock_guard<std::mutex> lk(mu_);
    for (pd::Value& rv : req.f) {
      if (rv.num != 1 || !rv.m) continue;
      pd::Msg& res = rv.m->sub(1);
      std::vector<std::pair<std::string, std::string>> rlabels;
      std::string job, instance;
      pd::attrs_of(&res).for_each([&](std::string_view k, pd::Msg& v) {
        if (k == "service.name") job = pd::any_string(v);
        else if (k == "service.instance.id") instance = pd::any_string(v);
        if (resource_labels_) rlabels.emplace_back(prom_label(k), pd::any_string(v));
      });
      std::string ns;
      pd::attrs_of(&res).for_each([&](std::string_view k, pd::Msg& v) {
        if (k == "service.namespace") ns = pd::any_string(v);
      });
      if (!ns.empty() && !job.empty()) job = ns + "/" + job;
      if (!job.empty() || !instance.empty()) {  // target_info: the resource as a metric
        std::vector<std::pair<std::string, std::string>> labels;
        pd::attrs_of(&res).for_each([&](std::string_view k, pd::Msg& v) {
          if (k != "service.name" && k != "service.instance.id" && k != "service.namespace") labels.emplace_back(prom_label(k), pd::any_string(v));
        });
        add_job(labels, job, instance);
        Series& t = series_[series_key("target_info", labels)];
        t.name = "target_info";
        t.type = "gauge";
        t.help = "Target metadata";
        t.labels = labels;
        t.value = 1;
        t.updated = now;
      }
      for (pd::Value& sv : rv.m->f) {
        if (sv.num != 2 || !sv.m) continue;
        for (pd::Value& mv : sv.m->f) {
          if (mv.num != 2 || !mv.m) continue;
          ingest_metric(*mv.m, rlabels, job, instance, now);
        }
      }
    }
    return true;
  }

 private:
  struct Series {
    std::string name, type, help, unit;
    std::vector<std::pair<std::string, std::string>> labels;
    double value = 0;
    uint64_t count = 0;
    double sum = 0;
    std::vector<double> bounds;
    std::vector<uint64_t> buckets;  // per bound (non-cumulative), plus +Inf
    std::vector<std::pair<double, double>> quantiles;
    int64_t updated = 0;
    uint64_t ts_ms = 0;
  };

  static void add_job(std::vector<std::pair<std::string, std::string>>& labels, const std::string& job, const std::string& inst) {
    if (!job.empty()) labels.emplace_back("job", job);
    if (!inst.empty()) labels.emplace_back("instance", inst);
  }
  static std::string series_key(const std::string& name, std::vector<std::pair<std::string, std::string>>& labels) {
    std::sort(labels.begin(), labels.end());
    std::string k = name;
    for (const auto& [a, b] : labels) k += "|" + a + "=" + b;
    return k;
  }

  void ingest_metric(pd::Msg& m, const std::vector<std::pair<std::string, std::string>>& rlabels, const std::string& job,
                     const std::string& inst, int64_t now) {
    const uint32_t kind = pd::metric_data_field(m);
    if (kind == 0 || kind == 10) return;  // exponential histograms are not exposed
    pd::Msg& data = m.sub(kind);
    const bool monotonic = kind == 7 && data.u(3) != 0;
    const bool delta = (kind == 7 || kind == 9) && data.u(2) == 1;
    std::string name = (ns_.empty() ? "" : prom_name(ns_) + "_") + prom_name(m.str(1));
    if (suffixes_) {
      const std::string u = unit_suffix(m.str(3));
      if (!u.empty() && name.find(u) == std::string::npos) name += "_" + u;
      if (kind == 5 && m.str(3) == "1" && name.find("ratio") == std::string::npos) name += "_ratio";
      if (monotonic && (name.size() < 6 || name.substr(name.size() - 6) != "_total")) name += "_total";
    }
    const std::string type = kind == 9 ? "histogram" : kind == 11 ? "summary" : monotonic ? "counter" : "gauge";
    for (pd::Value& dv : data.f) {
      if (dv.num != 1 || !dv.m) continue;
      pd::Msg& dp = *dv.m;
      std::vector<std::pair<std::string, std::string>> labels = rlabels;
      pd::attrs_of(&dp).for_each([&](std::string_view k, pd::Msg& v) { labels.emplace_back(prom_label(k), pd::any_string(v)); });
      for (const auto& cl : const_labels_) labels.push_back(cl);
      add_job(labels, job, inst);
      Series& se = series_[series_key(name, labels)];
      const bool fresh = se.updated == 0;
      se.name = name;
      se.type = type;
      se.help = std::string(m.str(2));
      se.labels = labels;
      se.updated = now;
      se.ts_ms = dp.u(3) / 1000000;
      if (kind == 5 || kind == 7) {
        double v = dp.has(4) ? dp.dbl(4) : static_cast<double>(static_cast<int64_t>(dp.u(6)));
        se.value = delta && !fresh ? se.value + v : v;
      } else if (kind == 9) {
        std::vector<double> bounds;
        std::vector<uint64_t> counts;
        if (const pd::Value* b = dp.get(7))
          for (size_t i = 0; i + 8 <= b->s.size(); i += 8) {
            uint64_t bits = 0;
            for (int k = 7; k >= 0; --k) bits = (bits << 8) | static_cast<uint8_t>(b->s[i + static_cast<size_t>(k)]);
            double x;
            std::memcpy(&x, &bits, 8);
            bounds.push_back(x);
          }
        if (const pd::Value* c = dp.get(6))
          for (size_t i = 0; i + 8 <= c->s.size(); i += 8) {
            uint64_t v = 0;
            for (int k = 7; k >= 0; --k) v = (v << 8) | static_cast<uint8_t>(c->s[i + static_cast<size_t>(k)]);
            counts.push_back(v);
          }
        if (delta && !fresh && se.bounds == bounds && se.buckets.size() == counts.size()) {
          for (size_t i = 0; i < counts.size(); ++i) se.buckets[i] += counts[i];
          se.count += dp.u(4);
          se.sum += dp.dbl(5);
        } else {
          se.bounds = bounds;
          se.buckets = counts;
          se.count = dp.u(4);
          se.sum = dp.dbl(5);
        }
      } else if (kind == 11) {
        se.count = dp.u(4);
        se.sum = dp.dbl(5);
        se.quantiles.clear();
        for (pd::Value& q : dp.f)
          if (q.num == 6 && q.m) se.quantiles.emplace_back(q.m->dbl(1), q.m->dbl(2));
      }
    }
  }

  std::string render() {
    std::lock_guard<std::mutex> lk(mu_);
    const int64_t now = mono_ns();
    for (auto it = series_.begin(); it != series_.end();)
      it = now - it->second.updated > expiration_ns_ ? series_.erase(it) : std::next(it);
    std::map<std::string, std::vector<const Series*>> by_name;
    for (const auto& [k, s] : series_) by_name[s.name].push_back(&s);
    std::string out;
    auto labels_text = [](const std::vector<std::pair<std::string, std::string>>& l, const std::string& extra) {
      std::string t;
      for (const auto& [k, v] : l) t += (t.empty() ? "" : ",") + k + "=\"" + escape_label_value(v) + "\"";
      if (!extra.empty()) t += (t.empty() ? "" : ",") + extra;
      return t.empty() ? std::string() : "{" + t + "}";
    };
    for (const auto& [name, list] : by_name) {
      const Series& first = *list.front();
      if (!first.help.empty()) out += "# HELP " + name + " " + first.help + "\n";
      out += "# TYPE " + name + " " + first.type + "\n";
      for (const Series* s : list) {
        const std::string ts = timestamps_ ? " " + std::to_string(s->ts_ms) : "";
        if (s->type == "histogram") {
          uint64_t cum = 0;
          for (size_t i = 0; i < s->buckets.size(); ++i) {
            cum += s->buckets[i];
            const std::string le = i < s->bounds.size() ? fmt(s->bounds[i]) : "+Inf";
            out += name + "_bucket" + labels_text(s->labels, "le=\"" + le + "\"") + " " + std::to_string(cum) + ts + "\n";
          }
          if (s->buckets.empty()) out += name + "_bucket" + labels_text(s->labels, "le=\"+Inf\"") + " " + std::to_string(s->count) + ts + "\n";
          out += name + "_sum" + labels_text(s->labels, "") + " " + fmt(s->sum) + ts + "\n";
          out += name + "_count" + labels_text(s->labels, "") + " " + std::to_string(s->count) + ts + "\n";
        } else if (s->type == "summary") {
          for (const auto& [q, v] : s->quantiles)
            out += name + labels_text(s->labels, "quantile=\"" + fmt(q) + "\"") + " " + fmt(v) + ts + "\n";
          out += name + "_sum" + labels_text(s->labels, "") + " " + fmt(s->sum) + ts + "\n";
          out += name + "_count" + labels_text(s->labels, "") + " " + std::to_string(s->count) + ts + "\n";
        } else {
          out += name + labels_text(s->labels, "") + " " + fmt(s->value) + ts + "\n";
        }
      }
    }
    return out;
  }

  std::string endpoint_, ns_;
  bool timestamps_ = false, suffixes_ = true, resource_labels_ = false;
  int64_t expiration_ns_;
  std::vector<std::pair<std::string, std::string>> const_labels_;
  std::mutex mu_;
  std::map<std::string, Series> series_;
  std::unique_ptr<HttpServer> server_;
};

// ---- loadbalancing ------------------------------------------------------------------------------------

uint32_t crc32_ieee(std::string_view s) {
  static const auto table = [] {
    struct T {
      uint32_t v[256];
    } t{};
    for (uint32_t i = 0; i < 256; ++i) {
      uint32_t c = i;
      for (int k = 0; k < 8; ++k) c = (c & 1) ? 0xEDB88320u ^ (c >> 1) : c >> 1;
      t.v[i] = c;
    }
    return t;
  }();
  uint32_t c = ~0u;
  for (unsigned char b : s) c = table.v[(c ^ b) & 0xFF] ^ (c >> 8);
  return ~c;
}

class LoadBalancing : public ExportSink {
 public:
  explicit LoadBalancing(const cfg::Section& s) {
    s.allow({"routing_key", "protocol", "resolver", "timeout", "retry_on_failure", "sending_queue"});
    key_ = s.str("routing_key", "traceID");
    if (key_ != "traceID" && key_ != "service" && key_ != "resource" && key_ != "metric" && key_ != "streamID")
      s.fail("routing_key must be traceID, service, resource, metric or streamID");
    const cfg::Section proto = s.sub("protocol");
    proto.allow({"otlp"});
    const cfg::Section otlp = proto.sub("otlp");
    otlp.allow({"timeout", "tls", "compression", "headers", "sending_queue", "retry_on_failure", "endpoint", "keepalive",
                "balancer_name", "write_buffer_size", "read_buffer_size", "wait_for_ready", "auth"});
    timeout_ms_ = static_cast<int>(otlp.duration_ms("timeout", 10000));
    const std::string comp = otlp.str("compression", "gzip");
    if (!codec_from_config(comp, true, codec_)) otlp.fail("compression '" + comp + "' is not supported (gzip, zstd, snappy, none)");
    if (otlp.has("tls")) {
      const cfg::Section t = otlp.sub("tls");
      t.allow({"insecure", "insecure_skip_verify", "ca_file", "cert_file", "key_file", "server_name_override", "min_version"});
      tls_.enabled = !t.boolean("insecure", false);
      tls_.insecure_skip_verify = t.boolean("insecure_skip_verify", false);
      tls_.ca_file = t.str("ca_file");
      tls_.cert_file = t.str("cert_file");
      tls_.key_file = t.str("key_file");
      tls_.server_name = t.str("server_name_override");
    } else {
      tls_.enabled = true;  // gRPC default, as in Go
    }
    if (otlp.has("headers"))
      for (auto& [k, v] : otlp.sub("headers").entries()) {
        std::string name = k;
        for (char& c : name) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
        headers_.emplace_back(name, v.value());
      }
    const cfg::Section r = s.sub("resolver");
    r.allow({"static", "dns", "k8s", "aws_cloud_map"});
    if (r.has("k8s") || r.has("aws_cloud_map")) r.fail("only the static and dns resolvers are supported");
    if (r.has("static")) {
      const cfg::Section st = r.sub("static");
      st.allow({"hostnames"});
      for (const std::string& h : st.list("hostnames")) backends_.push_back(h.find(':') == std::string::npos ? h + ":4317" : h);
      if (backends_.empty()) st.fail("hostnames is required");
    } else if (r.has("dns")) {
      const cfg::Section d = r.sub("dns");
      d.allow({"hostname", "port", "interval", "timeout"});
      dns_host_ = d.str("hostname");
      dns_port_ = d.str("port", "4317");
      dns_interval_ms_ = d.duration_ms("interval", 5000);
      if (dns_host_.empty()) d.fail("hostname is required");
    } else {
      r.fail("a resolver (static or dns) is required");
    }
  }
  ~LoadBalancing() override { stop(); }

  bool start(std::string& err) override {
    if (!dns_host_.empty()) {
      resolve();
      resolver_ = std::thread([this] {
        std::unique_lock<std::mutex> lk(mu_);
        while (!stopping_) {
          cv_.wait_for(lk, std::chrono::milliseconds(dns_interval_ms_));
          if (stopping_) break;
          lk.unlock();
          resolve();
          lk.lock();
        }
      });
    }
    (void)err;
    return true;
  }
  void stop() override {
    {
      std::lock_guard<std::mutex> lk(mu_);
      stopping_ = true;
    }
    cv_.notify_all();
    if (resolver_.joinable()) resolver_.join();
  }

  bool send(Signal s, const uint8_t* d, size_t n, const Metadata*, std::string& err, bool& retryable) override {
    std::vector<std::string> backends;
    {
      std::lock_guard<std::mutex> lk(mu_);
      backends = backends_;
    }
    if (backends.empty()) {
      err = "no backends resolved";
      retryable = true;
      return false;
    }
    pd::Msg req;
    if (!pd::decode(om::request_msg(s), d, n, req, &err)) {
      retryable = false;
      return false;
    }
    // Split by routing key, then send each backend its share.
    std::map<std::string, pd::Msg> per;
    auto backend_for = [&](std::string_view key) {
      // a hash ring: each backend owns 100 points; a key goes to the next point clockwise
      uint32_t h = crc32_ieee(key);
      const std::string* best = nullptr;
      uint32_t best_d = UINT32_MAX;
      for (const std::string& b : backends)
        for (int v = 0; v < 100; ++v) {
          const uint32_t p = crc32_ieee(b + "#" + std::to_string(v));
          const uint32_t dist = p - h;
          if (!best || dist < best_d) {
            best_d = dist;
            best = &b;
          }
        }
      return *best;
    };
    for (pd::Value& rv : req.f) {
      if (rv.num != 1 || !rv.m) continue;
      pd::Msg& entry = *rv.m;
      std::string res_key;
      if (key_ == "service" || key_ == "resource") {
        pd::Attrs a = pd::attrs_of(&entry.sub(1));
        if (key_ == "service") {
          pd::Msg* svc = a.find("service.name");
          res_key = svc != nullptr ? pd::any_string(*svc) : "";
        } else {
          res_key = pd::encode(entry.sub(1));
        }
      }
      if (s != Signal::Traces || key_ != "traceID") {
        if (key_ == "metric" || key_ == "streamID") {
          for (pd::Value& sv : entry.f) {
            if (sv.num != 2 || !sv.m) continue;
            for (pd::Value& mv : sv.m->f) {
              if (mv.num != 2 || !mv.m) continue;
              const std::string k = res_key + std::string(mv.m->str(1));
              append(per[backend_for(k)], s, entry, *sv.m, std::move(*mv.m));
            }
          }
        } else {
          per[backend_for(res_key)].type = &om::request_msg(s);
          per[backend_for(res_key)].add_msg(1) = entry;
        }
        continue;
      }
      for (pd::Value& sv : entry.f) {
        if (sv.num != 2 || !sv.m) continue;
        for (pd::Value& it : sv.m->f) {
          if (it.num != 2 || !it.m) continue;
          append(per[backend_for(it.m->str(1))], s, entry, *sv.m, std::move(*it.m));
        }
      }
    }
    for (auto& [backend, part] : per) {
      if (s == Signal::Profiles && req.msg(2)) part.sub(2) = *req.msg(2);
      const std::string body = pd::encode(part);
      if (!send_to(backend, s, body, err)) {
        retryable = true;
        return false;
      }
    }
    return true;
  }

 private:
  static void append(pd::Msg& out, Signal s, const pd::Msg& entry, const pd::Msg& scope_entry, pd::Msg&& item) {
    if (out.type == nullptr) out.type = &om::request_msg(s);
    pd::Msg& r = out.add_msg(1);
    if (const pd::Msg* res = entry.msg(1)) r.sub(1) = *res;
    pd::Msg& sc = r.add_msg(2);
    if (const pd::Msg* scope = scope_entry.msg(1)) sc.sub(1) = *scope;
    sc.add_msg(2) = std::move(item);
  }

  bool send_to(const std::string& backend, Signal s, const std::string& body, std::string& err) {
    std::unique_ptr<h2::GrpcClient> c;
    {
      std::lock_guard<std::mutex> lk(mu_);
      auto& pool = clients_[backend];
      if (!pool.empty()) {
        c = std::move(pool.back());
        pool.pop_back();
      }
    }
    if (!c) {
      std::string host;
      int port = 0;
      if (!split_host_port(backend, host, port)) {
        err = "invalid backend " + backend;
        return false;
      }
      net::TlsOptions t = tls_;
      c = std::make_unique<h2::GrpcClient>(host, port, timeout_ms_, t);
    }
    const uint8_t* data = reinterpret_cast<const uint8_t*>(body.data());
    size_t len = body.size();
    ByteBuf z;
    Codec codec = codec_;
    if (codec != Codec::None && compress(codec, data, len, z)) {
      data = z.data();
      len = z.size();
    } else {
      codec = Codec::None;
    }
    const auto r = c->call(grpc::export_path(s), data, len, grpc_encoding(codec), headers_.empty() ? nullptr : &headers_);
    {
      std::lock_guard<std::mutex> lk(mu_);
      clients_[backend].push_back(std::move(c));
    }
    if (r.status != grpc::kOk) {
      err = backend + ": " + (r.status < 0 ? r.error : "gRPC status " + std::to_string(r.status) + " " + r.message);
      return false;
    }
    return true;
  }

  void resolve() {
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* res = nullptr;
    std::set<std::string> found;
    if (getaddrinfo(dns_host_.c_str(), dns_port_.c_str(), &hints, &res) == 0) {
      for (addrinfo* ai = res; ai != nullptr; ai = ai->ai_next) {
        char ip[64];
        if (getnameinfo(ai->ai_addr, ai->ai_addrlen, ip, sizeof ip, nullptr, 0, NI_NUMERICHOST) == 0)
          found.insert(ai->ai_family == AF_INET6 ? "[" + std::string(ip) + "]:" + dns_port_ : std::string(ip) + ":" + dns_port_);
      }
      freeaddrinfo(res);
    }
    std::lock_guard<std::mutex> lk(mu_);
    if (!found.empty()) backends_.assign(found.begin(), found.end());
  }

  std::string key_;
  int timeout_ms_ = 10000;
  Codec codec_ = Codec::Gzip;
  net::TlsOptions tls_;
  h2::GrpcClient::Headers headers_;
  std::vector<std::string> backends_;
  std::string dns_host_, dns_port_;
  int64_t dns_interval_ms_ = 5000;
  std::mutex mu_;
  std::condition_variable cv_;
  bool stopping_ = false;
  std::thread resolver_;
  std::map<std::string, std::vector<std::unique_ptr<h2::GrpcClient>>> clients_;
};

}  // namespace

bool is_export_sink(const std::string& t) { return t == "file" || t == "prometheus" || t == "loadbalancing"; }

std::unique_ptr<ExportSink> make_export_sink(const std::string& t, const cfg::Section& s) {
  if (t == "file") return std::make_unique<FileExporter>(s);
  if (t == "prometheus") return std::make_unique<PrometheusExporter>(s);
  if (t == "loadbalancing") return std::make_unique<LoadBalancing>(s);
  s.fail("unknown exporter " + t);
}

}  // namespace otl
