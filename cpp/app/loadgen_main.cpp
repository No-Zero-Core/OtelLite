// otl-loadgen: drives OTLP/HTTP load at a collector, either flat out or at a fixed request rate.

#include <algorithm>
#include <atomic>
#include <cmath>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <thread>
#include <vector>

#include "gen.hpp"
#include "codec.hpp"
#include "gzip.hpp"
#include "otlp_json.hpp"
#include "h2.hpp"
#include "http_client.hpp"
#include "util.hpp"

using namespace otl;

namespace {

struct Opts {
  std::string target = "http://127.0.0.1:4318";
  Signal signal = Signal::Traces;
  int connections = 32;
  double duration_s = 10;
  double rate = 0;  // total requests per second; 0 = as fast as possible
  int items = 100;
  int payloads = 16;
  int resources = 1;
  std::string compression;  // codec name; "" = none
  bool json_body = false;   // send OTLP/JSON instead of protobuf (OTLP/HTTP)
  bool json = false;        // print the results as JSON
  bool grpc = false;
};

struct ThreadStats {
  uint64_t requests = 0, ok = 0, refused = 0, errors = 0, items = 0, bytes = 0;
  std::vector<uint32_t> lat_us;
  std::string last_error;
};

void usage() {
  std::fprintf(stderr,
               "usage: otl-loadgen [--target URL] [--signal traces|metrics|logs|profiles] [--connections N]\n"
               "                   [--duration S] [--rate REQ_PER_S] [--items N] [--payloads N]\n"
               "                   [--resources N] [--compression NAME] [--gzip] [--encoding proto|json]\n"
               "                   [--json] [--protocol http|grpc]\n");
}

double pct(std::vector<uint32_t>& v, double p) {
  if (v.empty()) return 0;
  const size_t k = std::min(v.size() - 1, static_cast<size_t>(p / 100.0 * static_cast<double>(v.size())));
  std::nth_element(v.begin(), v.begin() + static_cast<long>(k), v.end());
  return v[k] / 1000.0;
}

}  // namespace

int main(int argc, char** argv) {
  Opts o;
  for (int i = 1; i < argc; ++i) {
    const std::string a = argv[i];
    auto val = [&]() -> const char* {
      if (i + 1 >= argc) {
        usage();
        std::exit(2);
      }
      return argv[++i];
    };
    if (a == "--target") o.target = val();
    else if (a == "--signal") {
      const std::string s = val();
      if (s == "traces") o.signal = Signal::Traces;
      else if (s == "metrics") o.signal = Signal::Metrics;
      else if (s == "profiles") o.signal = Signal::Profiles;
      else if (s == "logs") o.signal = Signal::Logs;
      else {
        usage();
        return 2;
      }
    } else if (a == "--connections") o.connections = std::max(1, std::atoi(val()));
    else if (a == "--duration") o.duration_s = std::atof(val());
    else if (a == "--rate") o.rate = std::atof(val());
    else if (a == "--items") o.items = std::max(1, std::atoi(val()));
    else if (a == "--payloads") o.payloads = std::max(1, std::atoi(val()));
    else if (a == "--resources") o.resources = std::max(1, std::atoi(val()));
    else if (a == "--gzip") o.compression = "gzip";
    else if (a == "--compression") o.compression = val();
    else if (a == "--encoding") {
      const std::string v = val();
      if (v != "proto" && v != "json") {
        usage();
        return 2;
      }
      o.json_body = v == "json";
    }
    else if (a == "--protocol") {
      const std::string v = val();
      if (v != "http" && v != "grpc") {
        usage();
        return 2;
      }
      o.grpc = v == "grpc";
    }
    else if (a == "--json") o.json = true;
    else {
      usage();
      return 2;
    }
  }
  std::signal(SIGPIPE, SIG_IGN);

  Url url;
  std::string err;
  if (o.grpc && o.target.find("://") == std::string::npos) o.target = "http://" + o.target;  // "host:port"
  if (!parse_url(o.target, url, &err)) {
    std::fprintf(stderr, "bad --target: %s\n", err.c_str());
    return 2;
  }
  const std::string path = url.base_path + signal_path(o.signal);
  Codec codec = Codec::None;
  if (!codec_from_config(o.compression, o.grpc, codec) || !codec_available(codec)) {
    std::fprintf(stderr, "unsupported --compression: %s\n", o.compression.c_str());
    return 2;
  }
  if (o.json_body && o.grpc) {
    std::fprintf(stderr, "--encoding json is for OTLP/HTTP\n");
    return 2;
  }
  const std::string_view encoding = o.grpc ? grpc_encoding(codec) : http_encoding(codec);
  const char* content_type = o.json_body ? "application/json" : "application/x-protobuf";

  // Distinct payloads (different ids and values) so nothing downstream can cache.
  std::vector<std::vector<uint8_t>> payloads;
  size_t raw_bytes = 0;
  for (int i = 0; i < o.payloads; ++i) {
    std::vector<uint8_t> p = gen::request(o.signal, static_cast<uint64_t>(i + 1), o.items, {o.resources, 1});
    if (o.json_body) {
      ByteBuf j;
      std::string jerr;
      if (!proto_to_json(o.signal, p.data(), p.size(), j, &jerr)) {
        std::fprintf(stderr, "%s\n", jerr.c_str());
        return 1;
      }
      p.assign(j.data(), j.data() + j.size());
    }
    raw_bytes += p.size();
    if (codec != Codec::None) {
      ByteBuf z;
      compress(codec, p.data(), p.size(), z, codec == Codec::Gzip ? 6 : 0);
      p.assign(z.data(), z.data() + z.size());
    }
    payloads.push_back(std::move(p));
  }
  const double avg_raw = static_cast<double>(raw_bytes) / o.payloads;

  std::vector<ThreadStats> stats(static_cast<size_t>(o.connections));
  std::vector<std::thread> threads;
  const int64_t start = mono_ns();
  const int64_t end = start + static_cast<int64_t>(o.duration_s * 1e9);
  const int64_t interval = o.rate > 0 ? static_cast<int64_t>(1e9 * o.connections / o.rate) : 0;
  for (int t = 0; t < o.connections; ++t) {
    threads.emplace_back([&, t] {
      ThreadStats& st = stats[static_cast<size_t>(t)];
      st.lat_us.reserve(o.rate > 0 ? static_cast<size_t>(o.rate * o.duration_s / o.connections) + 16 : 1 << 16);
      HttpClient client(url.host, url.port, 30000);
      h2::GrpcClient gclient(url.host, url.port, 30000);
      int64_t next = start + (interval * t) / o.connections;
      size_t k = static_cast<size_t>(t);
      while (true) {
        int64_t now = mono_ns();
        if (now >= end) break;
        if (interval > 0) {
          if (next >= end) break;
          if (now < next) std::this_thread::sleep_for(std::chrono::nanoseconds(next - now));
          next += interval;
        }
        const auto& p = payloads[k++ % payloads.size()];
        const int64_t t0 = mono_ns();
        HttpClient::Result r;
        if (o.grpc) {  // map gRPC outcomes onto the HTTP-style accounting below
          const h2::GrpcClient::Result g = gclient.call(grpc::export_path(o.signal), p.data(), p.size(), encoding);
          r.status = g.status == grpc::kOk ? 200 : g.status < 0 ? -1
                   : (g.status == grpc::kUnavailable || g.status == grpc::kResourceExhausted) ? 503 : 400;
          r.error = g.error;
          r.body = g.message;
        } else {
          r = client.post(path, content_type, encoding, p.data(), p.size());
        }
        const int64_t t1 = mono_ns();
        ++st.requests;
        st.lat_us.push_back(static_cast<uint32_t>(std::min<int64_t>((t1 - t0) / 1000, UINT32_MAX)));
        if (r.status >= 200 && r.status < 300) {
          ++st.ok;
          st.items += static_cast<uint64_t>(o.items);
          st.bytes += p.size();
        } else if (r.status == 503 || r.status == 429) {
          // Behave like an OTLP exporter: honour Retry-After (default 1 s) instead of hammering.
          ++st.refused;
          const int64_t backoff = (r.retry_after_s > 0 ? r.retry_after_s : 1) * int64_t{1000000000};
          const int64_t until = std::min(mono_ns() + backoff, end);
          std::this_thread::sleep_for(std::chrono::nanoseconds(std::max<int64_t>(0, until - mono_ns())));
          if (interval > 0) next = std::max(next, until);
        } else {
          ++st.errors;
          st.last_error = r.status < 0 ? r.error : "HTTP " + std::to_string(r.status) + " " + r.body.substr(0, 200);
        }
      }
    });
  }
  for (auto& th : threads) th.join();
  const double secs = static_cast<double>(mono_ns() - start) / 1e9;

  ThreadStats total;
  for (auto& s : stats) {
    total.requests += s.requests;
    total.ok += s.ok;
    total.refused += s.refused;
    total.errors += s.errors;
    total.items += s.items;
    total.bytes += s.bytes;
    total.lat_us.insert(total.lat_us.end(), s.lat_us.begin(), s.lat_us.end());
    if (!s.last_error.empty()) total.last_error = s.last_error;
  }
  const double p50 = pct(total.lat_us, 50), p90 = pct(total.lat_us, 90), p99 = pct(total.lat_us, 99);
  const double mx = total.lat_us.empty() ? 0 : *std::max_element(total.lat_us.begin(), total.lat_us.end()) / 1000.0;
  if (o.json) {
    std::printf(
        "{\"signal\":\"%s\",\"connections\":%d,\"target_rate\":%.0f,\"duration_s\":%.3f,\"requests\":%llu,"
        "\"ok\":%llu,\"refused\":%llu,\"errors\":%llu,\"items\":%llu,\"rps\":%.1f,\"items_per_s\":%.1f,"
        "\"wire_mb_per_s\":%.2f,\"raw_mb_per_s\":%.2f,\"p50_ms\":%.3f,\"p90_ms\":%.3f,\"p99_ms\":%.3f,"
        "\"max_ms\":%.3f}\n",
        signal_name(o.signal), o.connections, o.rate, secs, (unsigned long long)total.requests,
        (unsigned long long)total.ok, (unsigned long long)total.refused, (unsigned long long)total.errors,
        (unsigned long long)total.items, total.ok / secs, total.items / secs, total.bytes / secs / 1e6,
        total.ok * avg_raw / secs / 1e6, p50, p90, p99, mx);
  } else {
    std::printf("%s: %llu requests in %.2fs (%d connections)\n", signal_name(o.signal),
                (unsigned long long)total.requests, secs, o.connections);
    std::printf("  ok=%llu refused(503/429)=%llu errors=%llu\n", (unsigned long long)total.ok,
                (unsigned long long)total.refused, (unsigned long long)total.errors);
    std::printf("  %.0f req/s, %.0f %s/s, %.1f MB/s on the wire\n", total.ok / secs, total.items / secs,
                signal_name(o.signal), total.bytes / secs / 1e6);
    std::printf("  latency ms: p50=%.3f p90=%.3f p99=%.3f max=%.3f\n", p50, p90, p99, mx);
  }
  if (!total.last_error.empty()) std::fprintf(stderr, "last error: %s\n", total.last_error.c_str());
  return total.errors > 0 ? 1 : 0;
}
