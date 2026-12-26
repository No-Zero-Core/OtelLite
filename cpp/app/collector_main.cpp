// otelcol-cpp: OTLP/HTTP in -> batch -> OTLP/HTTP out.

#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>

#include "codec.hpp"
#include "collector.hpp"
#include "config.hpp"
#include "util.hpp"

using namespace otl;

namespace {

volatile std::sig_atomic_t g_stop = 0;
void on_signal(int) { g_stop = 1; }

void usage() {
  std::fprintf(stderr,
               "usage: otelcol-cpp --config FILE.yaml [--config overrides.yaml] [--set path::to::key=value]\n"
               "       otelcol-cpp [options]\n"
               "  --listen HOST:PORT          OTLP/HTTP receiver address (default 127.0.0.1:4318)\n"
               "  --grpc-listen HOST:PORT     OTLP/gRPC receiver address, or none (default 127.0.0.1:4317)\n"
               "  --endpoint URL              exporter endpoint: http://host:port[/path], or host:port for gRPC\n"
               "                              (default http://127.0.0.1:5318)\n"
               "  --protocol http|grpc        exporter protocol: OTLP/HTTP or OTLP/gRPC (default http)\n"
               "  --workers N                 receiver threads (default: CPU cores)\n"
               "  --batch-size N              send_batch_size (default 8192)\n"
               "  --batch-max N               send_batch_max_size, 0 = unbounded (default 0)\n"
               "  --batch-timeout-ms N        batch timeout (default 200)\n"
               "  --exporters N               concurrent export connections (default 10)\n"
               "  --memory-limit-mib N        refuse data (503) above this much buffered (default 512)\n"
               "  --admission-wait-ms N       wait this long for memory before refusing (default 2000)\n"
               "  --max-body-mib N            largest accepted request (default 20)\n"
               "  --compression NAME          exporter compression: none, gzip, zstd, snappy, and for OTLP/HTTP\n"
               "                              also zlib, x-snappy-framed and lz4 (default none)\n"
               "  --encoding proto|json       OTLP/HTTP exporter encoding (default proto)\n"
               "  --export-timeout-ms N       per-request export timeout (default 30000)\n"
               "  --retry on|off              retry retryable export failures (default on)\n"
               "  --retry-initial-ms N        first retry delay (default 5000)\n"
               "  --stats-interval-s N        print pipeline stats every N seconds (default 0 = off)\n"
               "  --health-listen HOST:PORT   health check endpoint (GET /), like Go's health_check extension\n"
               "  --metrics-listen HOST:PORT  Prometheus self-metrics (GET /metrics), like Go's :8888\n");
}

bool num(const char* s, long long& out) {
  char* end = nullptr;
  out = std::strtoll(s, &end, 10);
  return end != s && *end == '\0' && out >= 0;
}

void print_stats(const Collector& c, const char* prefix) {
  const CollectorStats& s = c.stats();
  logf("info",
       "%s requests=%llu refused=%llu rejected=%llu received{traces=%llu metrics=%llu logs=%llu profiles=%llu} "
       "exported{traces=%llu metrics=%llu logs=%llu profiles=%llu} batches=%llu failures=%llu retries=%llu dropped=%llu "
       "buffered_bytes=%lld",
       prefix, (unsigned long long)s.requests.load(), (unsigned long long)s.refused.load(),
       (unsigned long long)s.rejected.load(), (unsigned long long)s.received_items[0].load(),
       (unsigned long long)s.received_items[1].load(), (unsigned long long)s.received_items[2].load(),
       (unsigned long long)s.received_items[3].load(),
       (unsigned long long)s.exported_items[0].load(), (unsigned long long)s.exported_items[1].load(),
       (unsigned long long)s.exported_items[2].load(), (unsigned long long)s.exported_items[3].load(),
       (unsigned long long)s.exported_batches.load(),
       (unsigned long long)s.export_failures.load(), (unsigned long long)s.retries.load(),
       (unsigned long long)s.dropped_items.load(), (long long)c.memory_in_use());
}

}  // namespace

int main(int argc, char** argv) {
  CollectorConfig cfg;
  long long stats_interval = 0;
  std::string compression;
  std::vector<std::string> configs, overrides;
  for (int i = 1; i < argc; ++i) {
    const std::string a = argv[i];
    if (a == "-h" || a == "--help") {
      usage();
      return 0;
    }
    if (i + 1 >= argc) {
      std::fprintf(stderr, "missing value for %s\n", a.c_str());
      return 2;
    }
    const char* v = argv[++i];
    long long n = 0;
    const bool is_num = num(v, n);
    if (a == "--config") configs.emplace_back(v);
    else if (a == "--set") overrides.emplace_back(v);
    else if (a == "--listen") cfg.listen = v;
    else if (a == "--health-listen") cfg.health_listen = v;
    else if (a == "--metrics-listen") cfg.metrics_listen = v;
    else if (a == "--grpc-listen") cfg.grpc_listen = std::strcmp(v, "none") == 0 ? "" : v;
    else if (a == "--protocol" && (std::strcmp(v, "http") == 0 || std::strcmp(v, "grpc") == 0))
      cfg.grpc_export = std::strcmp(v, "grpc") == 0;
    else if (a == "--endpoint") cfg.endpoint = v;
    else if (a == "--compression") compression = v;  // resolved once --protocol is known
    else if (a == "--encoding" && (std::strcmp(v, "proto") == 0 || std::strcmp(v, "json") == 0))
      cfg.export_json = std::strcmp(v, "json") == 0;
    else if (a == "--retry" && (std::strcmp(v, "on") == 0 || std::strcmp(v, "off") == 0))
      cfg.retry_enabled = std::strcmp(v, "on") == 0;
    else if (!is_num) {
      std::fprintf(stderr, "bad option or value: %s %s\n", a.c_str(), v);
      usage();
      return 2;
    } else if (a == "--workers") cfg.workers = static_cast<int>(n);
    else if (a == "--batch-size") cfg.batch.send_batch_size = static_cast<uint64_t>(n);
    else if (a == "--batch-max") cfg.batch.send_batch_max_size = static_cast<uint64_t>(n);
    else if (a == "--batch-timeout-ms") cfg.batch.timeout_ns = n * 1000000;
    else if (a == "--exporters") cfg.exporters = static_cast<int>(n);
    else if (a == "--memory-limit-mib") cfg.memory_limit = static_cast<size_t>(n) << 20;
    else if (a == "--admission-wait-ms") cfg.admission_wait_ms = n;
    else if (a == "--max-body-mib") cfg.max_body = static_cast<size_t>(n) << 20;
    else if (a == "--export-timeout-ms") cfg.export_timeout_ms = static_cast<int>(n);
    else if (a == "--retry-initial-ms") cfg.retry_initial_ms = n;
    else if (a == "--stats-interval-s") stats_interval = n;
    else {
      std::fprintf(stderr, "unknown option: %s\n", a.c_str());
      usage();
      return 2;
    }
  }

  if (!configs.empty() || !overrides.empty()) {
    const auto r = load_configs(configs, overrides, cfg);
    for (const auto& w : r.warnings) logf("warn", "config: %s", w.c_str());
    if (!r.ok) {
      logf("error", "config: %s", r.error.c_str());
      return 2;
    }
  }
  if (!compression.empty() && (!codec_from_config(compression, cfg.grpc_export, cfg.export_compression) ||
                               !codec_available(cfg.export_compression))) {
    std::fprintf(stderr, "unsupported --compression for %s: %s\n", cfg.grpc_export ? "OTLP/gRPC" : "OTLP/HTTP",
                 compression.c_str());
    return 2;
  }

  std::signal(SIGPIPE, SIG_IGN);
  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);

  Collector col(cfg);
  std::string err;
  if (!col.start(&err)) {
    logf("error", "start failed: %s", err.c_str());
    return 1;
  }
  const CollectorConfig& c = col.config();
  for (const ReceiverConfig& r : c.receiver_list) {
    if (r.type != "otlp") {
      logf("info", "receiver %s started", r.name.c_str());
      continue;
    }
    logf("info", "receiver %s: OTLP/HTTP on %s, OTLP/gRPC on %s", r.name.c_str(), r.http.empty() ? "-" : r.http.c_str(),
         r.grpc.empty() ? "-" : r.grpc.c_str());
  }
  for (const PipelineConfig& p : c.pipelines) {
    std::string ex;
    for (const std::string& e : p.exporters) ex += (ex.empty() ? "" : ", ") + e;
    logf("info", "pipeline %s -> %s%s", p.name.c_str(), ex.c_str(), p.batch ? " (batched)" : "");
  }
  int64_t next_stats = mono_ns() + stats_interval * 1000000000;
  while (!g_stop) {
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    if (stats_interval > 0 && mono_ns() >= next_stats) {
      print_stats(col, "stats");
      next_stats = mono_ns() + stats_interval * 1000000000;
    }
  }
  logf("info", "shutting down: flushing batches and draining the export queue");
  col.stop();
  print_stats(col, "final");
  return 0;
}
