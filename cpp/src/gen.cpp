#include "gen.hpp"

#include <string>
#include <string_view>

#include "proto.hpp"

namespace otl::gen {
namespace {

using pb::Buf;

struct Rng {
  uint64_t s;
  explicit Rng(uint64_t seed) : s(seed * 0x9E3779B97F4A7C15ull + 0x2545F4914F6CDD1Dull) {}
  uint64_t next() {
    s ^= s << 13;
    s ^= s >> 7;
    s ^= s << 17;
    return s;
  }
  void fill(uint8_t* p, size_t n) {
    for (size_t i = 0; i < n; ++i) p[i] = static_cast<uint8_t>(next());
  }
};

void kv_str(Buf& out, uint32_t field, std::string_view k, std::string_view v) {
  Buf any, kv;
  pb::put_string(any, 1, v);
  pb::put_string(kv, 1, k);
  pb::put_message(kv, 2, any);
  pb::put_message(out, field, kv);
}
void kv_int(Buf& out, uint32_t field, std::string_view k, int64_t v) {
  Buf any, kv;
  pb::put_uint(any, 3, static_cast<uint64_t>(v));
  pb::put_string(kv, 1, k);
  pb::put_message(kv, 2, any);
  pb::put_message(out, field, kv);
}
void kv_bool(Buf& out, uint32_t field, std::string_view k, bool v) {
  Buf any, kv;
  pb::put_uint(any, 2, v ? 1 : 0);
  pb::put_string(kv, 1, k);
  pb::put_message(kv, 2, any);
  pb::put_message(out, field, kv);
}

Buf resource(int r) {
  Buf res;
  kv_str(res, 1, "service.name", "checkout-" + std::to_string(r));
  kv_str(res, 1, "service.version", "1.24.3");
  kv_str(res, 1, "service.namespace", "shop");
  kv_str(res, 1, "deployment.environment.name", "production");
  kv_str(res, 1, "host.name", "ip-10-0-" + std::to_string(r % 250) + "-17.ec2.internal");
  kv_str(res, 1, "k8s.pod.name", "checkout-7d9f8b6c5d-x" + std::to_string(r));
  kv_str(res, 1, "telemetry.sdk.language", "java");
  kv_str(res, 1, "telemetry.sdk.name", "opentelemetry");
  kv_str(res, 1, "telemetry.sdk.version", "1.44.1");
  return res;
}

Buf scope(int s) {
  Buf sc;
  pb::put_string(sc, 1, s == 0 ? "io.opentelemetry.tomcat-10.0" : "io.opentelemetry.jdbc");
  pb::put_string(sc, 2, "2.10.0-alpha");
  return sc;
}

constexpr std::string_view kSchema = "https://opentelemetry.io/schemas/1.27.0";
constexpr uint64_t kBaseTime = 1764000000000000000ull;

Buf span(Rng& rng, uint64_t i) {
  uint8_t tid[16], sid[8], pid[8];
  rng.fill(tid, 16);
  rng.fill(sid, 8);
  rng.fill(pid, 8);
  const uint64_t start = kBaseTime + i * 1000003;
  const uint64_t user = rng.next() % 100000;
  Buf sp;
  pb::put_bytes(sp, 1, tid, 16);
  pb::put_bytes(sp, 2, sid, 8);
  pb::put_bytes(sp, 4, pid, 8);
  pb::put_string(sp, 5, "GET /api/v1/users/{id}");
  pb::put_uint(sp, 6, 2);  // SPAN_KIND_SERVER
  pb::put_fixed64(sp, 7, start);
  pb::put_fixed64(sp, 8, start + 1000000 + rng.next() % 50000000);
  kv_str(sp, 9, "http.request.method", "GET");
  kv_str(sp, 9, "url.path", "/api/v1/users/" + std::to_string(user));
  kv_str(sp, 9, "url.scheme", "https");
  kv_str(sp, 9, "http.route", "/api/v1/users/{id}");
  kv_int(sp, 9, "http.response.status_code", (i % 50 == 0) ? 500 : 200);
  kv_str(sp, 9, "server.address", "api.example.com");
  kv_int(sp, 9, "server.port", 443);
  kv_str(sp, 9, "client.address", "10.1." + std::to_string(i % 256) + "." + std::to_string(user % 256));
  kv_str(sp, 9, "network.protocol.version", "1.1");
  kv_str(sp, 9, "user_agent.original",
         "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0");
  if (i % 10 == 0) {
    Buf ev;
    pb::put_fixed64(ev, 1, start + 500000);
    pb::put_string(ev, 2, "cache.miss");
    kv_bool(ev, 3, "cache.cold", true);
    pb::put_message(sp, 11, ev);
  }
  if (i % 50 == 0) {
    Buf st;
    pb::put_string(st, 2, "upstream timeout");
    pb::put_uint(st, 3, 2);  // STATUS_CODE_ERROR
    pb::put_message(sp, 15, st);
  }
  pb::put_fixed32(sp, 16, 0x101);
  return sp;
}

Buf log_record(Rng& rng, uint64_t i) {
  uint8_t tid[16], sid[8];
  rng.fill(tid, 16);
  rng.fill(sid, 8);
  const uint64_t t = kBaseTime + i * 1000003;
  Buf lr, body;
  pb::put_fixed64(lr, 1, t);
  pb::put_fixed64(lr, 11, t + 1500);
  pb::put_uint(lr, 2, i % 20 == 0 ? 17 : 9);  // ERROR : INFO
  pb::put_string(lr, 3, i % 20 == 0 ? "ERROR" : "INFO");
  pb::put_string(body, 1,
                 "Completed request GET /api/v1/users/" + std::to_string(rng.next() % 100000) +
                     " status=200 duration_ms=" + std::to_string(rng.next() % 900) +
                     " user_agent=Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)");
  pb::put_message(lr, 5, body);
  kv_str(lr, 6, "logger.name", "com.example.checkout.RequestLogger");
  kv_str(lr, 6, "thread.name", "http-nio-8080-exec-" + std::to_string(i % 200));
  kv_str(lr, 6, "code.function", "handleRequest");
  kv_int(lr, 6, "code.lineno", 214);
  pb::put_fixed32(lr, 8, 1);
  pb::put_bytes(lr, 9, tid, 16);
  pb::put_bytes(lr, 10, sid, 8);
  return lr;
}

Buf point_attrs(Rng& rng, uint32_t field, int j) {
  Buf a;
  kv_str(a, field, "http.request.method", j % 2 ? "POST" : "GET");
  kv_str(a, field, "http.route", "/api/v1/route" + std::to_string(j));
  kv_int(a, field, "http.response.status_code", 200 + static_cast<int>(rng.next() % 3) * 100);
  return a;
}

Buf metric(Rng& rng, int kind, int points, uint64_t i) {
  Buf m, data;
  const uint64_t t = kBaseTime + i * 1000003;
  static const char* kNames[] = {"process.cpu.utilization", "http.server.request.count", "http.server.duration",
                                 "http.server.request.body.size", "rpc.server.duration"};
  pb::put_string(m, 1, kNames[kind]);
  pb::put_string(m, 2, "generated by otl-loadgen");
  pb::put_string(m, 3, kind == 0 ? "1" : kind == 1 ? "{request}" : kind == 3 ? "By" : "ms");
  for (int j = 0; j < points; ++j) {
    Buf dp;
    switch (kind) {
      case 0:
      case 1: {  // NumberDataPoint
        Buf attrs = point_attrs(rng, 7, j);
        dp.insert(dp.end(), attrs.begin(), attrs.end());
        pb::put_fixed64(dp, 2, t - 60000000000ull);
        pb::put_fixed64(dp, 3, t);
        if (kind == 0) pb::put_double(dp, 4, static_cast<double>(rng.next() % 1000) / 1000.0);
        else pb::put_fixed64(dp, 6, rng.next() % 100000);
        break;
      }
      case 2: {  // HistogramDataPoint
        Buf attrs = point_attrs(rng, 9, j);
        dp.insert(dp.end(), attrs.begin(), attrs.end());
        pb::put_fixed64(dp, 2, t - 60000000000ull);
        pb::put_fixed64(dp, 3, t);
        pb::put_fixed64(dp, 4, 1000 + rng.next() % 1000);
        pb::put_double(dp, 5, 12345.5);
        Buf counts, bounds;
        for (int b = 0; b < 11; ++b)
          for (int k = 0; k < 8; ++k) counts.push_back(static_cast<uint8_t>((b == 0 ? rng.next() % 200 : 90) >> (8 * k)));
        const double edges[] = {5, 10, 25, 50, 75, 100, 250, 500, 750, 1000};
        for (double e : edges) {
          uint64_t u;
          std::memcpy(&u, &e, 8);
          for (int k = 0; k < 8; ++k) bounds.push_back(static_cast<uint8_t>(u >> (8 * k)));
        }
        pb::put_message(dp, 6, counts);
        pb::put_message(dp, 7, bounds);
        pb::put_double(dp, 11, 0.4);
        pb::put_double(dp, 12, 980.2);
        break;
      }
      case 3: {  // ExponentialHistogramDataPoint
        Buf attrs = point_attrs(rng, 1, j);
        dp.insert(dp.end(), attrs.begin(), attrs.end());
        pb::put_fixed64(dp, 2, t - 60000000000ull);
        pb::put_fixed64(dp, 3, t);
        pb::put_fixed64(dp, 4, 500);
        pb::put_double(dp, 5, 2048.0);
        pb::put_uint(dp, 6, 6);  // scale 3 as sint32 (zigzag)
        pb::put_fixed64(dp, 7, 1);
        Buf pos, cnt;
        pb::put_uint(pos, 1, 10);  // offset 5 (zigzag)
        for (int b = 0; b < 12; ++b) pb::put_varint(cnt, rng.next() % 60);
        pb::put_message(pos, 2, cnt);
        pb::put_message(dp, 8, pos);
        break;
      }
      default: {  // SummaryDataPoint
        Buf attrs = point_attrs(rng, 7, j);
        dp.insert(dp.end(), attrs.begin(), attrs.end());
        pb::put_fixed64(dp, 2, t - 60000000000ull);
        pb::put_fixed64(dp, 3, t);
        pb::put_fixed64(dp, 4, 750);
        pb::put_double(dp, 5, 9000.0);
        for (double q : {0.5, 0.9, 0.99}) {
          Buf vq;
          pb::put_double(vq, 1, q);
          pb::put_double(vq, 2, q * 100);
          pb::put_message(dp, 6, vq);
        }
        break;
      }
    }
    pb::put_message(data, 1, dp);
  }
  if (kind == 1 || kind == 2 || kind == 3) pb::put_uint(data, 2, 2);  // AGGREGATION_TEMPORALITY_CUMULATIVE
  if (kind == 1) pb::put_uint(data, 3, 1);                               // is_monotonic
  static const uint32_t kFields[] = {5, 7, 9, 10, 11};
  pb::put_message(m, kFields[kind], data);
  return m;
}

// Builds a request with `items` units spread across resources x scopes.
template <typename AddItems>
std::vector<uint8_t> build(int items, Shape shape, AddItems add_items) {
  if (shape.resources < 1) shape.resources = 1;
  if (shape.scopes < 1) shape.scopes = 1;
  const int buckets = shape.resources * shape.scopes;
  Buf req;
  int bucket = 0;
  for (int r = 0; r < shape.resources; ++r) {
    Buf rs;
    pb::put_message(rs, 1, resource(r));
    for (int s = 0; s < shape.scopes; ++s, ++bucket) {
      const int n = items / buckets + (bucket < items % buckets ? 1 : 0);
      Buf ss;
      pb::put_message(ss, 1, scope(s));
      add_items(ss, n);
      pb::put_string(ss, 3, kSchema);
      pb::put_message(rs, 2, ss);
    }
    pb::put_string(rs, 3, kSchema);
    pb::put_message(req, 1, rs);
  }
  return req;
}

}  // namespace

std::vector<uint8_t> traces(uint64_t seed, int spans, Shape shape) {
  Rng rng(seed);
  uint64_t i = 0;
  return build(spans, shape, [&](Buf& ss, int n) {
    for (int k = 0; k < n; ++k) pb::put_message(ss, 2, span(rng, i++));
  });
}

std::vector<uint8_t> logs(uint64_t seed, int records, Shape shape) {
  Rng rng(seed);
  uint64_t i = 0;
  return build(records, shape, [&](Buf& ss, int n) {
    for (int k = 0; k < n; ++k) pb::put_message(ss, 2, log_record(rng, i++));
  });
}

std::vector<uint8_t> metrics(uint64_t seed, int points, Shape shape) {
  Rng rng(seed);
  uint64_t i = 0;
  int kind = 0;
  return build(points, shape, [&](Buf& ss, int n) {
    while (n > 0) {
      const int k = n < 4 ? n : 4;
      pb::put_message(ss, 2, metric(rng, kind, k, i++));
      kind = (kind + 1) % 5;
      n -= k;
    }
  });
}

std::vector<uint8_t> profiles(uint64_t seed, int samples, Shape shape) {
  Rng rng(seed);
  // A CPU profile: the request-wide dictionary holds strings, functions, locations and stacks; each
  // sample points at a stack and carries a value (CPU nanoseconds).
  Buf dict;
  static const char* kStrings[] = {"", "cpu", "nanoseconds", "main", "handle_request", "parse", "encode", "app.go"};
  for (const char* str : kStrings) pb::put_string(dict, 5, str);
  for (int fn = 0; fn < 4; ++fn) {  // function_table: name, system name, file, start line
    Buf f;
    pb::put_uint(f, 1, static_cast<uint64_t>(3 + fn));
    pb::put_uint(f, 2, static_cast<uint64_t>(3 + fn));
    pb::put_uint(f, 3, 7);
    pb::put_uint(f, 4, static_cast<uint64_t>(10 * (fn + 1)));
    pb::put_message(dict, 3, f);
  }
  for (int loc = 0; loc < 4; ++loc) {  // location_table: one line each
    Buf l, line;
    pb::put_uint(l, 2, 0x401000u + static_cast<uint64_t>(loc) * 0x40);
    pb::put_uint(line, 1, static_cast<uint64_t>(loc));
    pb::put_uint(line, 2, static_cast<uint64_t>(12 + loc));
    pb::put_message(l, 3, line);
    pb::put_message(dict, 2, l);
  }
  for (int st = 0; st < 3; ++st) {  // stack_table: main > handle_request > (parse|encode)
    Buf stack, idx;
    for (int k : {st == 2 ? 3 : 2, 1, 0}) pb::put_varint(idx, static_cast<uint64_t>(k));
    pb::put_message(stack, 1, idx);
    pb::put_message(dict, 7, stack);
  }
  Buf req;
  int left = samples;
  for (int r = 0; r < shape.resources; ++r) {
    Buf rp;
    pb::put_message(rp, 1, resource(r));
    for (int sc = 0; sc < shape.scopes; ++sc) {
      const int slots = shape.resources * shape.scopes - (r * shape.scopes + sc);
      const int n = slots > 0 ? (left + slots - 1) / slots : left;
      left -= n;
      Buf sp, prof, vt, pt;
      pb::put_message(sp, 1, scope(sc));
      pb::put_uint(vt, 1, 1);
      pb::put_uint(vt, 2, 2);
      pb::put_message(prof, 1, vt);
      for (int k = 0; k < n; ++k) {
        Buf sample, values;
        pb::put_uint(sample, 1, rng.next() % 3);
        pb::put_varint(values, 1000000 + rng.next() % 9000000);
        pb::put_message(sample, 4, values);
        pb::put_message(prof, 2, sample);
      }
      pb::put_fixed64(prof, 3, 1700000000000000000ull + seed * 1000000000ull);
      pb::put_uint(prof, 4, 10000000000ull);
      pb::put_message(prof, 5, vt);
      pb::put_uint(prof, 6, 10000000);
      uint8_t pid[16];
      for (uint8_t& b : pid) b = static_cast<uint8_t>(rng.next());
      pb::put_bytes(prof, 7, pid, 16);
      pb::put_message(sp, 2, prof);
      pb::put_message(rp, 2, sp);
    }
    pb::put_message(req, 1, rp);
  }
  pb::put_message(req, 2, dict);
  return req;
}

std::vector<uint8_t> request(Signal s, uint64_t seed, int items, Shape shape) {
  switch (s) {
    case Signal::Traces: return traces(seed, items, shape);
    case Signal::Metrics: return metrics(seed, items, shape);
    case Signal::Logs: return logs(seed, items, shape);
    case Signal::Profiles: return profiles(seed, items, shape);
  }
  return {};
}

}  // namespace otl::gen
