// otl-microbench: single-thread throughput of the hot functions, without network noise.

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

#include "batcher.hpp"
#include "gen.hpp"
#include "codec.hpp"
#include "otlp.hpp"
#include "otlp_json.hpp"
#include "util.hpp"

using namespace otl;

namespace {

const char* g_filter = nullptr;  // run only benchmarks whose name contains this
double g_seconds = 1;

template <typename F>
void run(const char* name, const std::vector<std::vector<uint8_t>>& reqs, uint64_t items_per_req, F fn) {
  if (g_filter != nullptr && std::strstr(name, g_filter) == nullptr) return;
  // Warm up, then time ~1 s of work.
  size_t i = 0;
  for (int w = 0; w < 200; ++w) fn(reqs[i++ % reqs.size()]);
  uint64_t n = 0, bytes = 0;
  const int64_t t0 = mono_ns();
  int64_t t1 = t0;
  while (t1 - t0 < static_cast<int64_t>(g_seconds * 1e9)) {
    for (int k = 0; k < 64; ++k) {
      const auto& r = reqs[i++ % reqs.size()];
      fn(r);
      bytes += r.size();
      ++n;
    }
    t1 = mono_ns();
  }
  const double s = static_cast<double>(t1 - t0) / 1e9;
  std::printf("%-34s %10.0f MB/s %12.0f items/s per core %9.0f ns/request\n", name, static_cast<double>(bytes) / s / 1e6,
              static_cast<double>(n * items_per_req) / s, static_cast<double>(t1 - t0) / static_cast<double>(n));
}

}  // namespace

int main(int argc, char** argv) {
  if (argc > 1) g_filter = argv[1];                  // e.g. "JSON"
  if (argc > 2) g_seconds = std::atof(argv[2]);      // seconds per benchmark
  const int kItems = 100;
  for (Signal sig : {Signal::Traces, Signal::Logs, Signal::Metrics}) {
    std::vector<std::vector<uint8_t>> reqs;
    for (int k = 0; k < 32; ++k) reqs.push_back(gen::request(sig, static_cast<uint64_t>(k + 1), kItems));
    ParsedRequest pr;
    std::string err;
    uint64_t sink = 0;
    const std::string tag = signal_name(sig);
    run((tag + ": validate+count (parse_request)").c_str(), reqs, kItems, [&](const std::vector<uint8_t>& r) {
      parse_request(sig, r.data(), r.size(), pr, &err);
      sink += pr.items;
    });
    run((tag + ": count only").c_str(), reqs, kItems, [&](const std::vector<uint8_t>& r) {
      uint64_t c = 0;
      count_request(sig, r.data(), r.size(), c);
      sink += c;
    });
    std::atomic<int64_t> budget{0};
    Batcher b(sig, {8192, 0, 1'000'000'000}, [&](Batch&& x) { budget -= static_cast<int64_t>(x.body.size()); }, &budget);
    run((tag + ": parse + batch").c_str(), reqs, kItems, [&](const std::vector<uint8_t>& r) {
      parse_request(sig, r.data(), r.size(), pr, &err);
      b.add(r.data(), pr, 0);
    });
    // OTLP/JSON: the same requests as JSON (sizes are the JSON bytes).
    std::vector<std::vector<uint8_t>> jreqs;
    for (const auto& r : reqs) {
      ByteBuf j;
      proto_to_json(sig, r.data(), r.size(), j, &err);
      jreqs.emplace_back(j.data(), j.data() + j.size());
    }
    ByteBuf out;
    run((tag + ": JSON -> protobuf").c_str(), jreqs, kItems, [&](const std::vector<uint8_t>& r) {
      json_to_proto(sig, r.data(), r.size(), 64u << 20, out, &err);
      sink += out.size();
    });
    run((tag + ": protobuf -> JSON").c_str(), reqs, kItems, [&](const std::vector<uint8_t>& r) {
      proto_to_json(sig, r.data(), r.size(), out, &err);
      sink += out.size();
    });
    for (Codec c : {Codec::Gzip, Codec::Zstd, Codec::Snappy, Codec::Lz4}) {
      if (!codec_available(c)) continue;
      std::vector<std::vector<uint8_t>> zreqs;
      for (const auto& r : reqs) {
        ByteBuf z;
        compress(c, r.data(), r.size(), z);
        zreqs.emplace_back(z.data(), z.data() + z.size());
      }
      run((tag + ": decompress " + codec_name(c)).c_str(), zreqs, kItems, [&](const std::vector<uint8_t>& r) {
        decompress(c, r.data(), r.size(), 64u << 20, out, &err);
        sink += out.size();
      });
    }
    if (sink == 42) std::printf(" ");  // keep the work observable
  }
  return 0;
}
