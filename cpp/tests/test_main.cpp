// Unit and end-to-end tests. Run: ./otl-tests [name-filter]

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <functional>
#include <iostream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "batcher.hpp"
#include "buffer_pool.hpp"
#include "codec.hpp"
#include "collector.hpp"
#include "components.hpp"
#include "processors.hpp"
#include "config.hpp"
#include "yaml.hpp"
#include "gen.hpp"
#include "gzip.hpp"
#include "h2.hpp"
#include "hpack.hpp"
#include "hpack_tables.hpp"
#include "http.hpp"
#include "http_client.hpp"
#include "http_server.hpp"
#include "net.hpp"
#include "otlp.hpp"
#include "otlp_json.hpp"
#include "pdata.hpp"
#include "proto.hpp"
#include "sink.hpp"

using namespace otl;
using Buf = std::vector<uint8_t>;

// ---- tiny test framework ----------------------------------------------------------------------
namespace {
struct TestCase {
  const char* name;
  void (*fn)();
};
std::vector<TestCase>& registry() {
  static std::vector<TestCase> r;
  return r;
}
struct Reg {
  Reg(const char* n, void (*f)()) { registry().push_back({n, f}); }
};
int g_fails = 0;
struct Abort {};
}  // namespace

#define TEST(name)                         \
  static void name();                      \
  static Reg reg_##name(#name, name);      \
  static void name()
#define CHECK(cond)                                                                  \
  do {                                                                               \
    if (!(cond)) {                                                                   \
      std::fprintf(stderr, "    %s:%d: CHECK(%s) failed\n", __FILE__, __LINE__, #cond); \
      ++g_fails;                                                                     \
    }                                                                                \
  } while (0)
#define CHECK_EQ(a, b)                                                                         \
  do {                                                                                         \
    const auto va_ = (a);                                                                      \
    const auto vb_ = (b);                                                                      \
    if (!(va_ == vb_)) {                                                                       \
      std::ostringstream os_;                                                                  \
      os_ << "    " << __FILE__ << ":" << __LINE__ << ": CHECK_EQ(" #a ", " #b ") failed: " << va_ \
          << " != " << vb_ << "\n";                                                            \
      std::cerr << os_.str();                                                                  \
      ++g_fails;                                                                               \
    }                                                                                          \
  } while (0)
#define REQUIRE(cond)                                                                  \
  do {                                                                                 \
    if (!(cond)) {                                                                     \
      std::fprintf(stderr, "    %s:%d: REQUIRE(%s) failed\n", __FILE__, __LINE__, #cond); \
      ++g_fails;                                                                       \
      throw Abort{};                                                                   \
    }                                                                                  \
  } while (0)

// ---- helpers --------------------------------------------------------------------------------
namespace {

std::vector<std::string> items_of(Signal s, const Buf& req) {
  std::vector<std::string> out;
  for_each_item(s, req.data(), req.size(),
                [&](const uint8_t* p, size_t n) { out.emplace_back(reinterpret_cast<const char*>(p), n); });
  return out;
}

bool parses(Signal s, const Buf& b, uint64_t* items = nullptr, std::string* err = nullptr) {
  ParsedRequest pr;
  std::string e;
  const bool ok = parse_request(s, b.data(), b.size(), pr, &e);
  if (items) *items = pr.items;
  if (err) *err = e;
  return ok;
}

Buf wrap_request(const Buf& span_payload) {  // request > resource > scope > one span
  Buf ss, rs, req;
  pb::put_message(ss, 2, span_payload);
  pb::put_message(rs, 2, ss);
  pb::put_message(req, 1, rs);
  return req;
}

Buf valid_span() {
  Buf sp;
  uint8_t tid[16] = {1}, sid[8] = {2};
  pb::put_bytes(sp, 1, tid, 16);
  pb::put_bytes(sp, 2, sid, 8);
  pb::put_string(sp, 5, "op");
  return sp;
}

struct RawConn {
  int fd = -1;
  explicit RawConn(int port) {
    fd = socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_port = htons(static_cast<uint16_t>(port));
    a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (connect(fd, reinterpret_cast<sockaddr*>(&a), sizeof a) != 0) {
      close(fd);
      fd = -1;
    }
    timeval tv{5, 0};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
  }
  ~RawConn() {
    if (fd >= 0) close(fd);
  }
  void send_str(const std::string& s) const { send_bytes(s.data(), s.size()); }
  void send_bytes(const void* p, size_t n) const {
    const char* c = static_cast<const char*>(p);
    while (n > 0) {
      const ssize_t w = ::send(fd, c, n, 0);
      if (w <= 0) return;
      c += w;
      n -= static_cast<size_t>(w);
    }
  }
  // Reads until `count` occurrences of `marker` have been seen (or timeout / close).
  std::string read_until(const std::string& marker, int count) const {
    std::string got;
    char buf[4096];
    while (true) {
      int seen = 0;
      for (size_t pos = got.find(marker); pos != std::string::npos; pos = got.find(marker, pos + 1)) ++seen;
      if (seen >= count) return got;
      const ssize_t n = recv(fd, buf, sizeof buf, 0);
      if (n <= 0) return got;
      got.append(buf, static_cast<size_t>(n));
    }
  }
};

int count_of(const std::string& s, const std::string& m) {
  int n = 0;
  for (size_t p = s.find(m); p != std::string::npos; p = s.find(m, p + 1)) ++n;
  return n;
}

struct Pipeline {
  Sink sink;
  std::unique_ptr<Collector> col;
  explicit Pipeline(SinkConfig sc, std::function<void(CollectorConfig&)> tweak = nullptr) : sink(sc) {
    std::string err;
    if (!sink.start(&err)) throw std::runtime_error("sink: " + err);
    CollectorConfig cc;
    cc.listen = "127.0.0.1:0";
    cc.grpc_listen = "127.0.0.1:0";
    cc.endpoint = "http://127.0.0.1:" + std::to_string(sink.port());
    cc.workers = 3;
    cc.exporters = 2;
    cc.batch = {500, 1000, 50'000'000};
    cc.retry_initial_ms = 20;
    cc.shutdown_timeout_ms = 3000;
    if (tweak) tweak(cc);
    col = std::make_unique<Collector>(cc);
    if (!col->start(&err)) throw std::runtime_error("collector: " + err);
  }
  int port() const { return col->port(); }
};

SinkConfig sink_cfg() {
  SinkConfig sc;
  sc.listen = "127.0.0.1:0";
  sc.workers = 2;
  return sc;
}

}  // namespace

// ---- protobuf wire format -------------------------------------------------------------------

TEST(varint_roundtrip_and_bounds) {
  constexpr uint64_t values[] = {0, 1, 127, 128, 300, 16383, 16384, (1ull << 35) + 7, UINT64_MAX};
  for (uint64_t v : values) {
    Buf b;
    pb::put_varint(b, v);
    const uint8_t* p = b.data();
    uint64_t got = 0;
    CHECK(pb::read_varint(p, b.data() + b.size(), got));
    CHECK_EQ(got, v);
    CHECK(p == b.data() + b.size());
  }
  uint64_t v;
  Buf eleven(11, 0x80);
  eleven.back() = 0;
  const uint8_t* p = eleven.data();
  CHECK(!pb::read_varint(p, eleven.data() + eleven.size(), v));
  Buf overflow(9, 0xFF);
  overflow.push_back(0x02);
  p = overflow.data();
  CHECK(!pb::read_varint(p, overflow.data() + overflow.size(), v));
  Buf truncated{0x80};
  p = truncated.data();
  CHECK(!pb::read_varint(p, truncated.data() + 1, v));
}

TEST(field_parsing_rejects_malformed_bytes) {
  pb::Field f;
  auto rejects = [&](Buf b) {
    const uint8_t* p = b.data();
    return !pb::next_field(p, b.data() + b.size(), f);
  };
  CHECK(rejects({0x0A, 0x05, 'a', 'b'}));  // length runs past the end
  CHECK(rejects({0x0B}));                  // group wire type
  CHECK(rejects({0x00, 0x01}));            // field number 0
  CHECK(rejects({0x09, 1, 2, 3}));         // truncated fixed64
  CHECK(rejects({0x0E}));                  // wire type 6
  Buf ok{0x0A, 0x02, 'h', 'i'};
  const uint8_t* p = ok.data();
  CHECK(pb::next_field(p, ok.data() + ok.size(), f));
  CHECK_EQ(f.number, 1u);
  CHECK_EQ(f.value, 2u);
  CHECK(p == ok.data() + ok.size());
}

// ---- OTLP validation and counting -------------------------------------------------------------

TEST(traces_are_validated_and_counted) {
  Buf req = gen::traces(1, 100);
  ParsedRequest pr;
  std::string err;
  REQUIRE(parse_request(Signal::Traces, req.data(), req.size(), pr, &err));
  CHECK_EQ(pr.items, 100u);
  CHECK_EQ(pr.resources.size(), 1u);
  Buf req2 = gen::traces(2, 101, {3, 2});
  REQUIRE(parse_request(Signal::Traces, req2.data(), req2.size(), pr, &err));
  CHECK_EQ(pr.items, 101u);
  CHECK_EQ(pr.resources.size(), 3u);
  size_t total = 0;
  for (const auto& r : pr.resources) total += r.size;
  CHECK_EQ(total, req2.size());  // resource entries tile the whole request
}

TEST(logs_and_metrics_are_counted) {
  uint64_t n = 0;
  CHECK(parses(Signal::Logs, gen::logs(3, 250, {2, 3}), &n));
  CHECK_EQ(n, 250u);
  CHECK(parses(Signal::Metrics, gen::metrics(4, 333, {2, 2}), &n));
  CHECK_EQ(n, 333u);  // metrics count data points, like the Go batch processor
  CHECK(parses(Signal::Traces, Buf{}, &n));
  CHECK_EQ(n, 0u);
}

TEST(connector_index_matches_validated_resource_boundaries) {
  for (Signal s : kAllSignals) {
    Buf req = gen::request(s, 46, 157, {3, 2});
    pb::put_string(req, 97, "unknown");
    ParsedRequest parsed, indexed;
    REQUIRE(parse_request(s, req.data(), req.size(), parsed, nullptr));
    REQUIRE(count_request(s, req.data(), req.size(), indexed.items, &indexed.resources));
    CHECK_EQ(parsed.items, indexed.items);
    REQUIRE(parsed.resources.size() == indexed.resources.size());
    for (size_t i = 0; i < parsed.resources.size(); ++i) {
      CHECK_EQ(parsed.resources[i].offset, indexed.resources[i].offset);
      CHECK_EQ(parsed.resources[i].size, indexed.resources[i].size);
      CHECK_EQ(parsed.resources[i].items, indexed.resources[i].items);
    }
  }
}

TEST(deferred_attributes_survive_input_release_copy_and_edits) {
  Buf span = valid_span();
  for (const auto& key : {"a", "b", "a", "c"}) {
    Buf attr, any;
    pb::put_string(attr, 1, key);
    pb::put_string(any, 1, std::to_string(span.size()));
    pb::put_message(attr, 2, any);
    if (*key == 'b') pb::put_uint(attr, 98, 7);  // preserve unknown fields
    pb::put_message(span, 9, attr);
  }
  auto bytes = wrap_request(span);
  REQUIRE(parses(Signal::Traces, bytes));
  pd::Msg eager, deferred;
  REQUIRE(pd::decode(om::TraceRequest, bytes.data(), bytes.size(), eager));
  REQUIRE(pd::decode_validated(Signal::Traces, bytes.data(), bytes.size(), deferred));
  bytes.assign(bytes.size(), 0);
  CHECK_EQ(pd::encode(deferred), pd::encode(eager));
  pd::Msg copy = deferred;
  for (auto* req : {&eager, &copy}) {
    pd::for_each_item(*req, Signal::Traces, [&](pd::ItemRef& item) {
      auto attrs = pd::attrs_of(item.item);
      REQUIRE(attrs.find("a"));
      pd::any_set_str(attrs.upsert("a"), "updated");
      CHECK(attrs.remove("c"));
      CHECK(!attrs.find("c"));
      size_t n = 0;
      attrs.for_each([&](auto, auto&) { ++n; });
      CHECK_EQ(n, 3u);
      return true;
    });
  }
  CHECK_EQ(pd::encode(copy), pd::encode(eager));
  CHECK(pd::encode(deferred) != pd::encode(eager));
}

TEST(compiled_record_edits_match_general_processors) {
  yaml::Node config;
  std::string err;
  REQUIRE(yaml::parse(R"yaml(
resource:
  attributes: [{key: region, action: upsert, value: east}]
attributes:
  actions: [{key: origin, action: upsert, value: "東京"}]
filter:
  traces:
    span: ['name == "ignore"']
    spanevent: ['name == "remove"']
  logs:
    log_record: ['severity_number < 9']
transform:
  trace_statements: ['set(span.attributes["dest"], span.attributes["origin"])']
  log_statements: ['set(log.attributes["dest"], log.attributes["origin"])']
probabilistic_sampler: {hash_seed: 2, sampling_percentage: 73}
)yaml", config, &err));
  for (auto s : {Signal::Traces, Signal::Logs}) {
    std::vector<std::unique_ptr<Processor>> stages;
    for (const auto& [name, settings] : config.map)
      stages.push_back(make_processor(name, cfg::Section(&settings, name), s));
    auto plan = compile_records(s, stages);
    REQUIRE(plan);
    auto body = s == Signal::Traces ? gen::traces(7, 100, {2, 2}) : gen::logs(8, 100, {2, 2});
    pd::Msg req;
    REQUIRE(pd::decode_validated(s, body.data(), body.size(), req));
    int index = 0;
    pd::for_each_item(req, s, [&](pd::ItemRef& r) {
      ++index;
      if (s == Signal::Traces) {
        if (index % 5 == 0) r.item->set_str(5, "ignore");
        for (const char* name : {"remove", "preserve", "remove"}) r.item->add_msg(11).set_str(2, name);
      } else {
        r.item->set_u(2, index % 5 == 0 ? 8 : 9);
      }
      if (index % 7 == 0) r.item->remove(s == Signal::Traces ? 1 : 9);
      r.item->add(93, pb::kLen).s = "keep unknown";
      return true;
    });
    const auto bytes = pd::encode(req);
    const auto* data = reinterpret_cast<const uint8_t*>(bytes.data());
    ParsedRequest parsed;
    REQUIRE(parse_request(s, data, bytes.size(), parsed, &err));
    pd::Msg reference = req;
    for (const auto& proc : stages) REQUIRE(proc->process(s, reference, nullptr));
    std::string out;
    int64_t filtered = 0;
    REQUIRE(plan(data, bytes.size(), nullptr, out, filtered));
    CHECK(filtered > 0 && filtered < 100);
    CHECK_EQ(filtered, 100 - static_cast<int64_t>(pd::count_items(reference, s)));
    CHECK(out == pd::encode(reference));

    // The generic path must preserve an existing value's field position.
    pd::for_each_item(req, s, [&](pd::ItemRef& r) {
      pd::any_set_str(pd::attrs_of(r.item).upsert("dest"), "old");
      return true;
    });
    const auto collision = pd::encode(req);
    CHECK(!plan(reinterpret_cast<const uint8_t*>(collision.data()), collision.size(), nullptr, out, filtered));

    yaml::Node other;
    REQUIRE(yaml::parse("actions: [{key: drop, action: delete}]", other, &err));
    stages.push_back(make_processor("attributes", cfg::Section(&other, "attributes"), s));
    CHECK(!compile_records(s, stages));
  }
}

TEST(terminal_sampling_owns_serialized_spans_and_preserves_cache_decisions) {
  yaml::Node config;
  std::string err;
  REQUIRE(yaml::parse(R"yaml(
decision_wait: 1h
decision_cache: {sampled_cache_size: 256}
policies: [{name: keep, type: always_sample}]
)yaml", config, &err));
  const auto s = Signal::Traces;
  for (const bool terminal : {false, true}) {
    auto processor = make_processor("tail_sampling", cfg::Section(&config, "tail_sampling"), s);
    std::vector<std::string> outputs;
    processor->start([&](Signal, pd::Msg&& req) {
      if (!terminal) CHECK(req.msg(1)->msg(2)->msg(2) != nullptr);
      outputs.push_back(pd::encode(req));
    }, terminal);
    REQUIRE(processor->accepts_envelope() == terminal);
    auto bytes = gen::traces(5, 32, {2, 2});
    auto original = items_of(s, bytes);
    pd::Msg req;
    REQUIRE(parses(s, bytes));
    REQUIRE(terminal ? pd::decode_envelope(s, bytes.data(), bytes.size(), req, 0)
                     : pd::decode_validated(s, bytes.data(), bytes.size(), req));
    CHECK_EQ(pd::count_items(req, s), 32u);
    CHECK(!processor->all_sampled(bytes.data(), bytes.size()));
    bytes.assign(bytes.size(), 0);
    CHECK(!processor->process(s, req, nullptr));
    CHECK(processor->held_bytes() > 0 && outputs.empty());
    processor->stop();
    CHECK_EQ(processor->held_bytes(), 0);
    bytes = gen::traces(5, 32, {2, 2});
    CHECK(processor->all_sampled(bytes.data(), bytes.size()));
    std::vector<std::string> actual;
    for (const auto& out : outputs) {
      auto items = items_of(s, Buf(out.begin(), out.end()));
      actual.insert(actual.end(), items.begin(), items.end());
    }
    std::sort(actual.begin(), actual.end());
    std::sort(original.begin(), original.end());
    CHECK(actual == original);
  }
}

TEST(single_route_checks_every_record_and_duplicate_keys) {
  yaml::Node config;
  std::string err;
  REQUIRE(yaml::parse(R"yaml(
default_pipelines: [other]
table: [{context: span, condition: 'attributes["dest"] == "here"', pipelines: [local]}]
)yaml", config, &err));
  auto route = make_connector("routing", cfg::Section(&config, "routing"));
  const auto s = Signal::Traces;
  auto bytes = gen::traces(7, 4);
  pd::Msg req;
  REQUIRE(pd::decode_validated(s, bytes.data(), bytes.size(), req));
  pd::for_each_item(req, s, [&](pd::ItemRef& r) {
    pd::any_set_str(pd::attrs_of(r.item).upsert("dest"), "here");
    return true;
  });
  for (bool mixed : {false, true}) {
    if (mixed) {
      auto& duplicate = req.msg(1)->msg(2)->msg(2)->add_msg(9);
      duplicate.set_str(1, "dest");
      pd::any_set_str(duplicate.sub(2), "there");
    }
    const auto body = pd::encode(req);
    int local = 0, other = 0;
    route->consume(s, reinterpret_cast<const uint8_t*>(body.data()), body.size(), nullptr,
                   [&](Signal, std::string_view out, const std::vector<std::string>* targets) {
      REQUIRE(targets && targets->size() == 1);
      if (!mixed) CHECK(out.data() == body.data());
      const auto items = items_of(s, Buf(out.begin(), out.end()));
      (targets->front() == "local" ? local : other) += static_cast<int>(items.size());
    });
    CHECK_EQ(local, mixed ? 3 : 4);
    CHECK_EQ(other, mixed ? 1 : 0);
  }
}

TEST(short_string_attribute_validates_both_utf8_boundaries) {
  for (bool invalid_key : {false, true}) {
    for (size_t length : {0u, 7u, 15u, 63u, 130u}) {
      auto span = valid_span();
      Buf attr, any;
      const auto bad = std::string(length, 'a') + "\xc2";
      pb::put_string(attr, 1, invalid_key ? bad : "valid");
      pb::put_string(any, 1, invalid_key ? "valid" : bad);
      pb::put_message(attr, 2, any);
      pb::put_message(span, 9, attr);
      CHECK(!parses(Signal::Traces, wrap_request(span)));
    }
  }
}

TEST(pool_keeps_large_batches_available_for_reuse) {
  BufferPool pool;
  constexpr size_t mib = 1u << 20;
  auto big = pool.take(4 * mib + 1);
  CHECK_EQ(big.capacity(), 5 * mib);
  pool.give(std::move(big));
  auto small = pool.take(32 * 1024);
  CHECK_EQ(small.capacity(), size_t{64 * 1024});
  CHECK_EQ(pool.retained_bytes(), 5 * mib);
  auto reuse = pool.take(4 * mib, true);
  CHECK_EQ(reuse.capacity(), 5 * mib);
  CHECK_EQ(pool.retained_bytes(), 0u);
}

TEST(invalid_requests_are_rejected) {
  std::string err;
  Buf req = gen::traces(5, 10);
  CHECK(!parses(Signal::Traces, Buf(req.begin(), req.end() - 5)));  // truncated

  Buf bad_name = valid_span();
  pb::put_uint(bad_name, 5, 7);  // name must be a string, not a varint
  CHECK(!parses(Signal::Traces, wrap_request(bad_name), nullptr, &err));
  CHECK(err.find("Span") != std::string::npos);

  Buf short_id;
  uint8_t tid[15] = {};
  pb::put_bytes(short_id, 1, tid, 15);
  CHECK(!parses(Signal::Traces, wrap_request(short_id), nullptr, &err));
  CHECK(err.find("16 bytes") != std::string::npos);

  CHECK(!parses(Signal::Traces, Buf{0xFF, 0xFF, 0xFF}));
  CHECK(!parses(Signal::Logs, Buf{0x08, 0x01}));  // resource_logs as a varint

  // Attribute values can nest; deep nesting is allowed up to a limit, then rejected.
  auto nested = [](int depth) {
    Buf any;
    pb::put_string(any, 1, "leaf");
    for (int i = 0; i < depth; ++i) {
      Buf arr, outer;
      pb::put_message(arr, 1, any);
      pb::put_message(outer, 5, arr);
      any = outer;
    }
    Buf kv, sp = valid_span();
    pb::put_string(kv, 1, "k");
    pb::put_message(kv, 2, any);
    pb::put_message(sp, 9, kv);
    return wrap_request(sp);
  };
  CHECK(parses(Signal::Traces, nested(10)));
  CHECK(!parses(Signal::Traces, nested(200)));
}

TEST(unknown_fields_are_accepted_and_forwarded) {
  Buf sp = valid_span();
  pb::put_string(sp, 99, "future-field");
  Buf req = wrap_request(sp);
  pb::put_string(req, 77, "unknown-top-level");
  uint64_t n = 0;
  CHECK(parses(Signal::Traces, req, &n));
  CHECK_EQ(n, 1u);
  ParsedRequest pr;
  REQUIRE(parse_request(Signal::Traces, req.data(), req.size(), pr, nullptr));
  std::vector<Batch> out;
  Batcher b(Signal::Traces, {1, 0, 1'000'000'000}, [&](Batch&& x) { out.push_back(std::move(x)); }, nullptr);
  b.add(req.data(), pr, 0);
  REQUIRE(out.size() == 1u);
  const std::string body(out[0].body.begin(), out[0].body.end());
  CHECK(body.find("future-field") != std::string::npos);
}

// ---- splitting ------------------------------------------------------------------------------

TEST(split_traces_at_every_position) {
  const Buf req = gen::traces(6, 23, {3, 2});
  ParsedRequest pr;
  REQUIRE(parse_request(Signal::Traces, req.data(), req.size(), pr, nullptr));
  int splits = 0;
  for (const auto& e : pr.resources) {
    const Buf whole(req.begin() + static_cast<long>(e.offset), req.begin() + static_cast<long>(e.offset + e.size));
    const auto expect = items_of(Signal::Traces, whole);
    for (uint64_t take = 1; take < e.items; ++take) {
      Buf head, tail;
      split_resource(Signal::Traces, whole.data(), whole.size(), take, head, tail);
      uint64_t h = 0, t = 0;
      CHECK(parses(Signal::Traces, head, &h));
      CHECK(parses(Signal::Traces, tail, &t));
      CHECK_EQ(h, take);
      CHECK_EQ(t, e.items - take);
      auto got = items_of(Signal::Traces, head);
      const auto rest = items_of(Signal::Traces, tail);
      got.insert(got.end(), rest.begin(), rest.end());
      CHECK(got == expect);
      ++splits;
    }
  }
  CHECK(splits > 10);
}

TEST(split_metrics_inside_a_metric) {
  const Buf req = gen::metrics(7, 40);
  ParsedRequest pr;
  REQUIRE(parse_request(Signal::Metrics, req.data(), req.size(), pr, nullptr));
  REQUIRE(pr.resources.size() == 1u);
  const auto expect = items_of(Signal::Metrics, req);
  REQUIRE(expect.size() == 40u);
  for (uint64_t take = 1; take < 40; ++take) {
    Buf head, tail;
    split_resource(Signal::Metrics, req.data(), req.size(), take, head, tail);
    uint64_t h = 0, t = 0;
    CHECK(parses(Signal::Metrics, head, &h));
    CHECK(parses(Signal::Metrics, tail, &t));
    CHECK_EQ(h, take);
    CHECK_EQ(t, 40 - take);
    auto got = items_of(Signal::Metrics, head);
    const auto rest = items_of(Signal::Metrics, tail);
    got.insert(got.end(), rest.begin(), rest.end());
    CHECK(got == expect);
  }
  // A cut through a cumulative Sum keeps the temporality / monotonic fields on both halves.
  Buf head, tail;
  split_resource(Signal::Metrics, req.data(), req.size(), 6, head, tail);  // metric #2 (a Sum) is points 4..7
  const std::string h(head.begin(), head.end()), t(tail.begin(), tail.end());
  CHECK(h.find("http.server.request.count") != std::string::npos);
  CHECK(t.find("http.server.request.count") != std::string::npos);
}

// ---- batching ---------------------------------------------------------------------------------

struct BatchHarness {
  std::vector<Batch> out;
  std::atomic<int64_t> budget{0};
  Batcher b;
  std::vector<std::string> sent;
  explicit BatchHarness(BatchConfig cfg)
      : b(Signal::Traces, cfg, [this](Batch&& x) { out.push_back(std::move(x)); }, &budget) {}
  void add(int spans, uint64_t seed, int64_t now = 0) {
    const Buf req = gen::traces(seed, spans, {2, 1});
    ParsedRequest pr;
    if (!parse_request(Signal::Traces, req.data(), req.size(), pr, nullptr)) throw std::runtime_error("bad request");
    const auto it = items_of(Signal::Traces, req);
    sent.insert(sent.end(), it.begin(), it.end());
    b.add(req.data(), pr, now);
  }
  std::vector<std::string> emitted() const {
    std::vector<std::string> all;
    for (const auto& x : out) {
      const auto it = items_of(Signal::Traces, x.body);
      all.insert(all.end(), it.begin(), it.end());
    }
    return all;
  }
  int64_t emitted_bytes() const {
    int64_t n = 0;
    for (const auto& x : out) n += static_cast<int64_t>(x.body.size());
    return n;
  }
};

TEST(batcher_emits_when_size_reached) {
  BatchHarness h({100, 0, 1'000'000'000});
  for (int i = 0; i < 3; ++i) h.add(30, static_cast<uint64_t>(i));
  CHECK_EQ(h.out.size(), 0u);
  h.add(30, 9);
  REQUIRE(h.out.size() == 1u);
  CHECK_EQ(h.out[0].items, 120u);
  uint64_t n = 0;
  CHECK(parses(Signal::Traces, h.out[0].body, &n));
  CHECK_EQ(n, 120u);
  CHECK(h.emitted() == h.sent);
  CHECK_EQ(h.budget.load(), h.emitted_bytes());
}

TEST(batcher_respects_max_size) {
  BatchHarness h({100, 100, 1'000'000'000});
  for (int i = 0; i < 7; ++i) h.add(45, static_cast<uint64_t>(i + 10));
  h.b.flush();
  std::vector<uint64_t> sizes;
  for (const auto& x : h.out) {
    uint64_t n = 0;
    CHECK(parses(Signal::Traces, x.body, &n));
    CHECK_EQ(n, x.items);
    sizes.push_back(x.items);
  }
  CHECK((sizes == std::vector<uint64_t>{100, 100, 100, 15}));
  CHECK(h.emitted() == h.sent);
  CHECK_EQ(h.budget.load(), h.emitted_bytes());
}

TEST(batcher_respects_max_bytes) {
  BatchConfig cfg{8192, 0, 1'000'000'000};
  cfg.max_bytes = 100 * 1024;  // well under the 8192-item batch size
  BatchHarness h(cfg);
  for (int i = 0; i < 12; ++i) h.add(170, static_cast<uint64_t>(i + 50));  // ~65 KB per request
  h.b.flush();
  REQUIRE(h.out.size() >= 5u);
  uint64_t total = 0;
  for (const auto& x : h.out) {
    CHECK(x.body.size() <= cfg.max_bytes);
    uint64_t n = 0;
    CHECK(parses(Signal::Traces, x.body, &n));
    CHECK_EQ(n, x.items);
    total += x.items;
  }
  CHECK_EQ(total, 12u * 170u);
  CHECK(h.emitted() == h.sent);
  CHECK_EQ(h.budget.load(), h.emitted_bytes());
}

TEST(batcher_flushes_on_timeout) {
  BatchHarness h({1000, 0, 200'000'000});
  h.add(10, 1, 0);
  h.b.tick(100'000'000);
  CHECK_EQ(h.out.size(), 0u);
  h.add(10, 2, 150'000'000);
  h.b.tick(250'000'000);  // 250ms after the first item
  REQUIRE(h.out.size() == 1u);
  CHECK_EQ(h.out[0].items, 20u);
  CHECK_EQ(h.b.pending_items(), 0u);
}

// ---- HTTP parsing -----------------------------------------------------------------------------

TEST(http_request_head_parsing) {
  http::RequestHead h;
  std::string s =
      "POST /v1/traces?x=1 HTTP/1.1\r\nHost: a\r\ncontent-TYPE: application/x-protobuf; q=1\r\n"
      "Content-Length: 5\r\nContent-Encoding: gzip\r\n\r\nhello";
  REQUIRE(http::parse_request_head(s.data(), s.size(), 65536, h) == http::Parse::Ok);
  CHECK(h.method == "POST");
  CHECK(h.path == "/v1/traces");
  CHECK(http::media_type(h.content_type) == "application/x-protobuf");
  CHECK(h.content_encoding == "gzip");
  CHECK_EQ(h.content_length, 5);
  CHECK(h.keep_alive);
  CHECK_EQ(h.size, s.size() - 5);

  CHECK(http::parse_request_head(s.data(), 20, 65536, h) == http::Parse::Incomplete);
  CHECK(http::parse_request_head(s.data(), s.size(), 30, h) == http::Parse::TooLarge);
  std::string smuggle = "POST / HTTP/1.1\r\nContent-Length: 3\r\nTransfer-Encoding: chunked\r\n\r\n";
  CHECK(http::parse_request_head(smuggle.data(), smuggle.size(), 65536, h) == http::Parse::Bad);
  std::string dup = "POST / HTTP/1.1\r\nContent-Length: 3\r\nContent-Length: 4\r\n\r\n";
  CHECK(http::parse_request_head(dup.data(), dup.size(), 65536, h) == http::Parse::Bad);
  std::string h10 = "POST / HTTP/1.0\r\nContent-Length: 0\r\n\r\n";
  REQUIRE(http::parse_request_head(h10.data(), h10.size(), 65536, h) == http::Parse::Ok);
  CHECK(!h.keep_alive);
  std::string ver = "POST / HTTP/2.0\r\n\r\n";
  CHECK(http::parse_request_head(ver.data(), ver.size(), 65536, h) == http::Parse::Bad);
}

TEST(http_chunked_decoding) {
  const std::string body = "4;ext=1\r\nWiki\r\n5\r\npedia\r\nE\r\n in\r\n\r\nchunks.\r\n0\r\nTrailer: x\r\n\r\nNEXT";
  size_t consumed = 0;
  ByteBuf out;
  REQUIRE(http::decode_chunked(body.data(), body.size(), 1 << 20, &out, consumed) == http::Parse::Ok);
  CHECK(std::string(reinterpret_cast<const char*>(out.data()), out.size()) == "Wikipedia in\r\n\r\nchunks.");
  CHECK_EQ(consumed, body.size() - 4);
  for (size_t cut = 0; cut < body.size() - 4; ++cut)
    CHECK(http::decode_chunked(body.data(), cut, 1 << 20, nullptr, consumed) == http::Parse::Incomplete);
  CHECK(http::decode_chunked(body.data(), body.size(), 10, nullptr, consumed) == http::Parse::TooLarge);
  const std::string bad = "zz\r\nabc\r\n0\r\n\r\n";
  CHECK(http::decode_chunked(bad.data(), bad.size(), 1 << 20, nullptr, consumed) == http::Parse::Bad);
}

TEST(gzip_roundtrip_and_limits) {
  const Buf req = gen::traces(8, 200);
  std::vector<uint8_t> z;
  gzip_body(req.data(), req.size(), z);
  CHECK(z.size() < req.size() / 2);
  ByteBuf out;
  std::string err;
  REQUIRE(inflate_body(z.data(), z.size(), 64 << 20, out, &err));
  CHECK(out.size() == req.size() && std::memcmp(out.data(), req.data(), req.size()) == 0);
  CHECK(!inflate_body(z.data(), z.size(), req.size() - 1, out, &err));  // decompression bomb guard
  CHECK(!inflate_body(z.data(), z.size() / 2, 64 << 20, out, &err));    // truncated
  Buf junk(100, 0x42);
  CHECK(!inflate_body(junk.data(), junk.size(), 64 << 20, out, &err));
}

// ---- end to end -------------------------------------------------------------------------------

TEST(e2e_pipeline_delivers_every_item) {
  Pipeline p(sink_cfg());
  std::atomic<int> failures{0};
  std::vector<std::thread> ts;
  for (int t = 0; t < 4; ++t)
    ts.emplace_back([&, t] {
      HttpClient c("127.0.0.1", p.port(), 5000);
      for (int i = 0; i < 25; ++i) {
        const Signal s = static_cast<Signal>(i % 3);
        Buf body = gen::request(s, static_cast<uint64_t>(t * 1000 + i), 100, {2, 2});
        std::string_view enc;
        std::vector<uint8_t> z;
        if (i % 2 == 0) {
          gzip_body(body.data(), body.size(), z);
          body.assign(z.begin(), z.end());
          enc = "gzip";
        }
        const auto r = c.post(signal_path(s), "application/x-protobuf", enc, body.data(), body.size());
        if (r.status != 200) ++failures;
      }
    });
  for (auto& t : ts) t.join();
  CHECK_EQ(failures.load(), 0);
  p.col->stop();
  const Sink::Snapshot s = p.sink.snapshot();
  // each thread: i = 0..24 round-robin over 3 signals -> 9 traces, 8 metrics, 8 logs requests
  CHECK_EQ(s.items[0], 3600u);
  CHECK_EQ(s.items[1], 3200u);
  CHECK_EQ(s.items[2], 3200u);
  CHECK_EQ(s.invalid, 0u);
  CHECK(s.max_items <= 1000u);  // send_batch_max_size honoured
  CHECK_EQ(p.col->stats().dropped_items.load(), 0u);
  CHECK_EQ(p.col->memory_in_use(), 0);
}

TEST(e2e_error_statuses) {
  Pipeline p(sink_cfg(), [](CollectorConfig& c) { c.max_body = 64 * 1024; });
  HttpClient c("127.0.0.1", p.port(), 5000);
  const Buf ok = gen::traces(1, 10);
  CHECK_EQ(c.post("/v1/nope", "application/x-protobuf", "", ok.data(), ok.size()).status, 404);
  CHECK_EQ(c.get("/v1/traces").status, 405);
  CHECK_EQ(c.post("/v1/traces", "text/plain", "", ok.data(), ok.size()).status, 415);
  {  // protobuf bytes labelled as JSON: 400, with the error as a JSON google.rpc.Status
    const auto r = c.post("/v1/traces", "application/json", "", ok.data(), ok.size());
    CHECK_EQ(r.status, 400);
    CHECK(r.body.find("\"code\":3") != std::string::npos && r.body.find("invalid OTLP/JSON") != std::string::npos);
  }
  CHECK_EQ(c.post("/v1/traces", "application/x-protobuf", "br", ok.data(), ok.size()).status, 415);
  const Buf junk{0xFF, 0xFF, 0xFF};
  const auto bad = c.post("/v1/traces", "application/x-protobuf", "", junk.data(), junk.size());
  CHECK_EQ(bad.status, 400);
  CHECK(bad.body.find("malformed") != std::string::npos);  // google.rpc.Status message
  const Buf big = gen::traces(2, 1000);                     // ~400 KB > 64 KiB limit
  CHECK_EQ(c.post("/v1/traces", "application/x-protobuf", "", big.data(), big.size()).status, 413);
  CHECK_EQ(c.post("/v1/traces", "application/x-protobuf", "", ok.data(), ok.size()).status, 200);
}

TEST(e2e_memory_limit_refuses_with_503) {
  Pipeline p(sink_cfg(), [](CollectorConfig& c) {
    c.memory_limit = 100 * 1024;
    c.batch = {100000, 0, 60'000'000'000};  // hold everything in the batcher
    c.workers = 1;
    c.admission_wait_ms = 0;  // memory never frees here, so refuse at once
  });
  HttpClient c("127.0.0.1", p.port(), 5000);
  const Buf req = gen::traces(3, 100);  // ~40 KB each
  int ok = 0, refused = 0;
  for (int i = 0; i < 6; ++i) {
    const auto r = c.post("/v1/traces", "application/x-protobuf", "", req.data(), req.size());
    if (r.status == 200) ++ok;
    if (r.status == 503 && r.retry_after_s == 1) ++refused;
  }
  CHECK(ok >= 2 && ok <= 3);
  CHECK_EQ(ok + refused, 6);
  CHECK(p.col->memory_in_use() <= 100 * 1024);
  p.col->stop();
  CHECK_EQ(p.sink.snapshot().items[0], static_cast<uint64_t>(ok) * 100u);
}

TEST(e2e_backpressure_waits_for_memory_instead_of_refusing) {
  SinkConfig sc = sink_cfg();
  sc.delay_ms = 60;  // slow backend: memory only frees as exports complete
  Pipeline p(sc, [](CollectorConfig& c) {
    c.memory_limit = 100 * 1024;
    c.batch = {100, 0, 10'000'000};  // each 100-span request becomes a batch straight away
    c.exporters = 1;
    c.admission_wait_ms = 3000;
  });
  std::atomic<int> ok{0}, other{0};
  std::atomic<int64_t> peak{0};
  std::vector<std::thread> ts;
  for (int t = 0; t < 3; ++t)
    ts.emplace_back([&, t] {
      HttpClient c("127.0.0.1", p.port(), 10000);
      for (int i = 0; i < 4; ++i) {
        const Buf req = gen::traces(static_cast<uint64_t>(t * 10 + i), 100);
        const int s = c.post("/v1/traces", "application/x-protobuf", "", req.data(), req.size()).status;
        (s == 200 ? ok : other)++;
        int64_t m = p.col->memory_in_use(), cur = peak.load();
        while (m > cur && !peak.compare_exchange_weak(cur, m)) {
        }
      }
    });
  for (auto& t : ts) t.join();
  CHECK_EQ(ok.load(), 12);  // all accepted: requests waited for memory rather than bouncing
  CHECK_EQ(other.load(), 0);
  CHECK(peak.load() <= 100 * 1024);
  CHECK_EQ(p.col->stats().refused.load(), 0u);
  p.col->stop();
  CHECK_EQ(p.sink.snapshot().items[0], 1200u);
}

TEST(e2e_shared_batches_drain_with_slow_output_and_small_queue) {
  auto sc = sink_cfg();
  sc.delay_ms = 15;
  Sink sink(sc);
  std::string err;
  REQUIRE(sink.start(&err));
  const std::string yaml = R"(
receivers:
  otlp:
    protocols:
      http: {endpoint: "127.0.0.1:0"}
processors:
  batch: {send_batch_size: 256, timeout: 500ms}
connectors:
  forward: {}
exporters:
  otlp_http:
    endpoint: http://127.0.0.1:)" + std::to_string(sink.port()) + R"(
    compression: none
    sending_queue: {queue_size: 8, num_consumers: 1}
service:
  pipelines:
    traces/in: {receivers: [otlp], exporters: [forward]}
    traces/out: {receivers: [forward], processors: [batch], exporters: [otlp_http]}
)";
  CollectorConfig cfg;
  REQUIRE(load_config_text(yaml, cfg).ok);
  cfg.workers = 2;
  Collector collector(cfg);
  REQUIRE(collector.start(&err));
  HttpClient client("127.0.0.1", collector.port(), 5000);
  auto body = gen::traces(8, 256);
  REQUIRE(body.size() >= 64 * 1024);
  for (int i = 0; i < 32; ++i)
    REQUIRE(client.post("/v1/traces", "application/x-protobuf", "", body.data(), body.size()).status == 200);
  collector.stop();
  CHECK_EQ(sink.snapshot().items[0], 32u * 256u);
  CHECK_EQ(collector.stats().dropped_items.load(), 0u);
  CHECK_EQ(collector.memory_in_use(), 0);
}

TEST(e2e_retries_until_backend_recovers) {
  SinkConfig sc = sink_cfg();
  sc.fail_first = 3;
  Pipeline p(sc, [](CollectorConfig& c) { c.batch = {100, 0, 10'000'000}; });
  HttpClient c("127.0.0.1", p.port(), 5000);
  for (int i = 0; i < 5; ++i) {
    const Buf req = gen::logs(static_cast<uint64_t>(i), 100);
    CHECK_EQ(c.post("/v1/logs", "application/x-protobuf", "", req.data(), req.size()).status, 200);
  }
  for (int i = 0; i < 200 && p.sink.snapshot().items[2] < 500; ++i)
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  p.col->stop();
  CHECK_EQ(p.sink.snapshot().items[2], 500u);
  CHECK_EQ(p.sink.snapshot().failed, 3u);
  CHECK(p.col->stats().retries.load() >= 3u);
  CHECK_EQ(p.col->stats().dropped_items.load(), 0u);
}

TEST(e2e_permanent_errors_are_dropped_not_retried) {
  SinkConfig sc = sink_cfg();
  sc.fail_first = 1000000;
  sc.fail_status = 400;
  Pipeline p(sc, [](CollectorConfig& c) { c.batch = {100, 0, 10'000'000}; });
  HttpClient c("127.0.0.1", p.port(), 5000);
  const Buf req = gen::traces(1, 250);
  CHECK_EQ(c.post("/v1/traces", "application/x-protobuf", "", req.data(), req.size()).status, 200);
  p.col->stop();
  CHECK_EQ(p.col->stats().dropped_items.load(), 250u);
  CHECK_EQ(p.col->stats().retries.load(), 0u);
}

TEST(e2e_chunked_pipelined_and_expect_continue) {
  Pipeline p(sink_cfg());
  const Buf req = gen::traces(4, 20);
  const std::string body(req.begin(), req.end());
  RawConn rc(p.port());
  REQUIRE(rc.fd >= 0);
  // Two pipelined requests in one write: chunked, then content-length.
  char hex[16];
  snprintf(hex, sizeof hex, "%zx", body.size() - 10);
  std::string two = "POST /v1/traces HTTP/1.1\r\nHost: x\r\nContent-Type: application/x-protobuf\r\n"
                    "Transfer-Encoding: chunked\r\n\r\n" +
                    std::string("a\r\n") + body.substr(0, 10) + "\r\n" + hex + "\r\n" + body.substr(10) +
                    "\r\n0\r\n\r\n" + "POST /v1/traces HTTP/1.1\r\nHost: x\r\nContent-Type: application/x-protobuf\r\n" +
                    "Content-Length: " + std::to_string(body.size()) + "\r\n\r\n" + body;
  rc.send_str(two);
  const std::string got = rc.read_until("HTTP/1.1 200 OK", 2);
  CHECK_EQ(count_of(got, "HTTP/1.1 200 OK"), 2);
  // Expect: 100-continue: the body is only sent after the interim response.
  rc.send_str("POST /v1/traces HTTP/1.1\r\nHost: x\r\nContent-Type: application/x-protobuf\r\nExpect: 100-continue\r\n"
              "Content-Length: " +
              std::to_string(body.size()) + "\r\n\r\n");
  const std::string cont = rc.read_until("100 Continue", 1);
  CHECK(cont.find("HTTP/1.1 100 Continue") != std::string::npos);
  rc.send_str(body);
  CHECK(rc.read_until("HTTP/1.1 200 OK", 1).find("200 OK") != std::string::npos);
  p.col->stop();
  CHECK_EQ(p.sink.snapshot().items[0], 60u);
}

TEST(e2e_byte_at_a_time_client) {
  Pipeline p(sink_cfg());
  const Buf req = gen::metrics(9, 12);
  std::string msg = "POST /v1/metrics HTTP/1.1\r\nHost: x\r\nContent-Type: application/x-protobuf\r\nContent-Length: " +
                    std::to_string(req.size()) + "\r\n\r\n" + std::string(req.begin(), req.end());
  RawConn rc(p.port());
  REQUIRE(rc.fd >= 0);
  for (char ch : msg) rc.send_bytes(&ch, 1);
  CHECK(rc.read_until("HTTP/1.1 200 OK", 1).find("200 OK") != std::string::npos);
  p.col->stop();
  CHECK_EQ(p.sink.snapshot().items[1], 12u);
}

TEST(http_server_balances_connections_across_workers) {
  HttpServerConfig sc;
  sc.host = "127.0.0.1";
  sc.workers = 4;
  HttpServer srv(sc, [](int, const HttpRequest&, HttpResponse& r) { r.content_type = "text/plain"; });
  std::string err;
  REQUIRE(srv.start(&err));
  std::vector<std::unique_ptr<RawConn>> conns;
  for (int i = 0; i < 20; ++i) {  // open them all at once, as a client pool does
    conns.push_back(std::make_unique<RawConn>(srv.port()));
    REQUIRE(conns.back()->fd >= 0);
  }
  for (auto& c : conns) {  // one request each, so every connection is adopted by its worker
    c->send_str("GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    CHECK(c->read_until("\r\n\r\n", 1).find("200 OK") != std::string::npos);
  }
  const std::vector<int> per = srv.worker_connections();
  REQUIRE(per.size() == 4u);
  for (int n : per) CHECK_EQ(n, 5);  // least-loaded dispatch: 20 connections over 4 workers
}

TEST(e2e_garbage_http_gets_400_and_close) {
  Pipeline p(sink_cfg());
  RawConn rc(p.port());
  REQUIRE(rc.fd >= 0);
  rc.send_str("THIS IS NOT HTTP\r\n\r\n");
  const std::string got = rc.read_until("\r\n\r\n", 1);
  CHECK(got.find("400 Bad Request") != std::string::npos);
  CHECK(got.find("Connection: close") != std::string::npos);
}

// ---- HPACK (RFC 7541) ----------------------------------------------------------------------------

namespace {
Buf hex(std::string_view h) {
  Buf b;
  for (size_t i = 0; i + 1 < h.size(); i += 2) {
    while (h[i] == ' ') ++i;
    b.push_back(static_cast<uint8_t>(std::stoi(std::string(h.substr(i, 2)), nullptr, 16)));
  }
  return b;
}
std::string headers_str(const std::vector<hpack::Header>& hs) {
  std::string s;
  for (const auto& h : hs) s += h.name + ": " + h.value + "\n";
  return s;
}
}  // namespace

TEST(hpack_integers_rfc7541_c1) {
  std::string out;
  hpack::encode_int(out, 10, 5, 0);
  CHECK(out == std::string("\x0a", 1));
  out.clear();
  hpack::encode_int(out, 1337, 5, 0);
  CHECK(out == std::string("\x1f\x9a\x0a", 3));
  out.clear();
  hpack::encode_int(out, 42, 8, 0);
  CHECK(out == std::string("\x2a", 1));
  for (uint64_t v : {0ull, 30ull, 31ull, 127ull, 1337ull, 1ull << 20}) {
    std::string e;
    hpack::encode_int(e, v, 5, 0xA0);
    const uint8_t* p = reinterpret_cast<const uint8_t*>(e.data());
    uint64_t got = 0;
    CHECK(hpack::decode_int(p, p + e.size(), 5, got));
    CHECK_EQ(got, v);
  }
}

TEST(hpack_huffman_decode) {
  std::string out;
  const Buf www = hex("f1e3c2e5f23a6ba0ab90f4ff");  // RFC 7541 C.4.1
  REQUIRE(hpack::huffman_decode(www.data(), www.size(), out));
  CHECK(out == "www.example.com");
  // Round-trip every byte value through a straightforward encoder built from the same table.
  std::string all;
  for (int i = 0; i < 256; ++i) all.push_back(static_cast<char>(i));
  Buf enc;
  uint64_t acc = 0;
  int bits = 0;
  for (unsigned char c : all) {
    acc = (acc << hpack::kHuffmanLengths[c]) | hpack::kHuffmanCodes[c];
    bits += hpack::kHuffmanLengths[c];
    while (bits >= 8) {
      enc.push_back(static_cast<uint8_t>(acc >> (bits - 8)));
      bits -= 8;
    }
  }
  if (bits > 0) enc.push_back(static_cast<uint8_t>((acc << (8 - bits)) | ((1u << (8 - bits)) - 1)));  // EOS padding
  out.clear();
  REQUIRE(hpack::huffman_decode(enc.data(), enc.size(), out));
  CHECK(out == all);
  // Padding longer than 7 bits, or not all ones, is an error.
  const Buf bad_pad = hex("f1e3c2e5f23a6ba0ab90f4ffff");
  out.clear();
  CHECK(!hpack::huffman_decode(bad_pad.data(), bad_pad.size(), out));
}

TEST(hpack_decoder_dynamic_table_rfc7541_c3) {
  hpack::Decoder d;
  std::vector<hpack::Header> hs;
  const Buf r1 = hex("828684410f7777772e6578616d706c652e636f6d");
  REQUIRE(d.decode(r1.data(), r1.size(), hs));
  CHECK(headers_str(hs) == ":method: GET\n:scheme: http\n:path: /\n:authority: www.example.com\n");
  CHECK_EQ(d.table_size(), 57u);
  hs.clear();
  const Buf r2 = hex("828684be58086e6f2d6361636865");
  REQUIRE(d.decode(r2.data(), r2.size(), hs));
  CHECK(headers_str(hs) ==
        ":method: GET\n:scheme: http\n:path: /\n:authority: www.example.com\ncache-control: no-cache\n");
  CHECK_EQ(d.table_size(), 110u);
  hs.clear();
  const Buf r3 = hex("828785bf400a637573746f6d2d6b65790c637573746f6d2d76616c7565");
  REQUIRE(d.decode(r3.data(), r3.size(), hs));
  CHECK(headers_str(hs) == ":method: GET\n:scheme: https\n:path: /index.html\n:authority: www.example.com\n"
                           "custom-key: custom-value\n");
  CHECK_EQ(d.table_size(), 164u);
  hs.clear();
  const Buf zero{0x80};  // index 0 is invalid
  CHECK(!d.decode(zero.data(), zero.size(), hs));
  const Buf beyond{0xFF, 0x00};  // index 127: past the static + dynamic tables
  CHECK(!hpack::Decoder().decode(beyond.data(), beyond.size(), hs));
  const Buf at_limit = hex("3fe11f");  // dynamic table size update to 4096: allowed
  CHECK(hpack::Decoder(4096).decode(at_limit.data(), at_limit.size(), hs));
  const Buf too_big = hex("3fe21f");   // 4097: beyond the limit we advertise
  CHECK(!hpack::Decoder(4096).decode(too_big.data(), too_big.size(), hs));
}

// ---- OTLP/gRPC end to end -------------------------------------------------------------------------

TEST(grpc_e2e_pipeline_delivers_every_item) {
  Pipeline p(sink_cfg());
  REQUIRE(p.col->grpc_port() > 0);
  std::atomic<int> failures{0};
  std::vector<std::thread> ts;
  for (int t = 0; t < 4; ++t)
    ts.emplace_back([&, t] {
      h2::GrpcClient c("127.0.0.1", p.col->grpc_port(), 5000);
      for (int i = 0; i < 25; ++i) {
        const Signal s = static_cast<Signal>(i % 3);
        Buf body = gen::request(s, static_cast<uint64_t>(t * 1000 + i), 100, {2, 2});
        const bool gz = i % 2 == 0;
        if (gz) {
          std::vector<uint8_t> z;
          gzip_body(body.data(), body.size(), z);
          body.assign(z.begin(), z.end());
        }
        const auto r = c.call(grpc::export_path(s), body.data(), body.size(), gz ? "gzip" : "");
        if (r.status != grpc::kOk) {
          std::fprintf(stderr, "    grpc call failed: status=%d %s %s\n", r.status, r.message.c_str(), r.error.c_str());
          ++failures;
        }
      }
    });
  for (auto& t : ts) t.join();
  CHECK_EQ(failures.load(), 0);
  // A message well beyond the client's default 64 KiB window, on the HTTP port (HTTP/2 is sniffed there too).
  h2::GrpcClient c2("127.0.0.1", p.port(), 5000);
  const Buf big = gen::traces(77, 3000);
  CHECK(big.size() > 1000000u);
  CHECK_EQ(c2.call(grpc::export_path(Signal::Traces), big.data(), big.size(), "").status, grpc::kOk);
  p.col->stop();
  const Sink::Snapshot s = p.sink.snapshot();
  CHECK_EQ(s.items[0], 3600u + 3000u);
  CHECK_EQ(s.items[1], 3200u);
  CHECK_EQ(s.items[2], 3200u);
  CHECK_EQ(s.invalid, 0u);
}

TEST(grpc_error_statuses) {
  Pipeline p(sink_cfg(), [](CollectorConfig& c) {
    c.memory_limit = 100 * 1024;
    c.admission_wait_ms = 0;
    c.batch = {100000, 0, 60'000'000'000};
  });
  h2::GrpcClient c("127.0.0.1", p.col->grpc_port(), 5000);
  const Buf ok = gen::traces(1, 10);
  CHECK_EQ(c.call("/opentelemetry.proto.collector.trace.v1.TraceService/Nope", ok.data(), ok.size(), "").status,
           grpc::kUnimplemented);
  const Buf junk{0xFF, 0xFF, 0xFF};
  const auto bad = c.call(grpc::export_path(Signal::Traces), junk.data(), junk.size(), "");
  CHECK_EQ(bad.status, grpc::kInvalidArgument);
  CHECK(bad.message.find("malformed") != std::string::npos);  // grpc-message round-trips (percent-encoded)
  CHECK_EQ(c.call(grpc::export_path(Signal::Traces), ok.data(), ok.size(), "").status, grpc::kOk);
  const Buf big = gen::traces(2, 400);  // fills the 100 KiB memory limit quickly
  int unavailable = 0;
  for (int i = 0; i < 6; ++i)
    if (c.call(grpc::export_path(Signal::Traces), big.data(), big.size(), "").status == grpc::kUnavailable) ++unavailable;
  CHECK(unavailable >= 4);
  // The connection is still healthy after errors.
  CHECK_EQ(c.call("/x.Y/Z", ok.data(), ok.size(), "").status, grpc::kUnimplemented);
}

TEST(grpc_export_with_retries) {
  SinkConfig sc = sink_cfg();
  sc.fail_first = 3;  // answered as UNAVAILABLE over gRPC
  Pipeline p(sc, [](CollectorConfig& c) {
    c.grpc_export = true;
    c.endpoint = c.endpoint.substr(7);  // "127.0.0.1:port", the usual gRPC endpoint form
    c.batch = {100, 0, 10'000'000};
  });
  HttpClient c("127.0.0.1", p.port(), 5000);
  for (int i = 0; i < 5; ++i) {
    const Buf req = gen::metrics(static_cast<uint64_t>(i), 100);
    CHECK_EQ(c.post("/v1/metrics", "application/x-protobuf", "", req.data(), req.size()).status, 200);
  }
  for (int i = 0; i < 300 && p.sink.snapshot().items[1] < 500; ++i)
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  p.col->stop();
  CHECK_EQ(p.sink.snapshot().items[1], 500u);
  CHECK_EQ(p.sink.snapshot().failed, 3u);
  CHECK(p.col->stats().retries.load() >= 3u);
  CHECK_EQ(p.col->stats().dropped_items.load(), 0u);
}

TEST(h2_raw_framing_ping_and_goaway) {
  Pipeline p(sink_cfg());
  RawConn rc(p.col->grpc_port());
  REQUIRE(rc.fd >= 0);
  std::string out(h2::kPreface);
  h2::append_frame(out, h2::kSettings, 0, 0, {});
  h2::append_frame(out, h2::kPing, 0, 0, "12345678");
  rc.send_str(out);
  const std::string got = rc.read_until("12345678", 1);
  CHECK(got.find("12345678") != std::string::npos);  // PING ACK echoes the payload
  // A frame on an even (server-initiated) stream id is a protocol error: GOAWAY, then close.
  std::string bad;
  h2::append_frame(bad, h2::kHeaders, h2::kEndHeaders, 2, std::string("\x82", 1));
  rc.send_str(bad);
  std::string rest;
  char buf[256];
  for (ssize_t n; (n = recv(rc.fd, buf, sizeof buf, 0)) > 0;) rest.append(buf, static_cast<size_t>(n));
  bool saw_goaway = false;
  for (size_t i = 0; i + 9 <= rest.size();) {
    const h2::FrameHeader h = h2::read_frame_header(reinterpret_cast<const uint8_t*>(rest.data() + i));
    if (h.type == h2::kGoaway) saw_goaway = true;
    i += 9 + h.length;
  }
  CHECK(saw_goaway);
  // HTTP/1.1 still works on the gRPC port.
  HttpClient hc("127.0.0.1", p.col->grpc_port(), 5000);
  const Buf req = gen::logs(3, 10);
  CHECK_EQ(hc.post("/v1/logs", "application/x-protobuf", "", req.data(), req.size()).status, 200);
}


// ---- YAML and configuration ---------------------------------------------------------------------

TEST(yaml_parser_subset) {
  setenv("OTL_TEST_ENDPOINT", "10.0.0.9:4317", 1);
  unsetenv("OTL_TEST_MISSING");
  const char* text = R"(# a comment
receivers:
  otlp:
    protocols:
      grpc:
        endpoint: ${env:OTL_TEST_ENDPOINT}
      http:   # trailing comment
        endpoint: "0.0.0.0:4318"
service:
  pipelines:
    traces:
      receivers: [otlp, "otlp/2"]
      exporters:
        - debug
        - otlp_http
    logs:
      receivers: [otlp]
      exporters: [nop]
list_of_maps:
  - name: a
    value: 'it''s'
  - name: b
    value: ${OTL_TEST_MISSING:-fallback}
empty: {}
nothing:
price: $$5
)";
  yaml::Node root;
  std::string err;
  REQUIRE(yaml::parse(text, root, &err));
  const yaml::Node* grpc = root.get("receivers")->get("otlp")->get("protocols")->get("grpc");
  REQUIRE(grpc != nullptr);
  CHECK(grpc->get("endpoint")->value == "10.0.0.9:4317");
  CHECK(root.get("receivers")->get("otlp")->get("protocols")->get("http")->get("endpoint")->value == "0.0.0.0:4318");
  const yaml::Node* traces = root.get("service")->get("pipelines")->get("traces");
  REQUIRE(traces->get("receivers")->is_seq());
  CHECK_EQ(traces->get("receivers")->seq.size(), 2u);
  CHECK(traces->get("receivers")->seq[1].value == "otlp/2");
  CHECK(traces->get("exporters")->seq[1].value == "otlp_http");
  const yaml::Node* lom = root.get("list_of_maps");
  REQUIRE(lom->is_seq() && lom->seq.size() == 2u);
  CHECK(lom->seq[0].get("value")->value == "it's");
  CHECK(lom->seq[1].get("value")->value == "fallback");
  CHECK(root.get("empty")->is_map() && root.get("empty")->map.empty());
  CHECK(root.get("nothing")->kind == yaml::Node::Null);
  CHECK(root.get("price")->value == "$5");

  CHECK(!yaml::parse("a:\n\tb: 1\n", root, &err));             // tabs
  CHECK(!yaml::parse("a: 1\na: 2\n", root, &err));             // duplicate key
  CHECK(err.find("duplicate") != std::string::npos);
  CHECK(!yaml::parse("a:\n    b: 1\n  c: 2\n", root, &err));    // inconsistent indentation
  CHECK(!yaml::parse("a: [1, 2\n", root, &err));               // unterminated flow
}

TEST(durations_go_style) {
  int64_t ns = 0;
  CHECK(parse_duration_ns("200ms", ns) && ns == 200'000'000);
  CHECK(parse_duration_ns("5s", ns) && ns == 5'000'000'000);
  CHECK(parse_duration_ns("1m30s", ns) && ns == 90'000'000'000);
  CHECK(parse_duration_ns("1.5h", ns) && ns == 5'400'000'000'000);
  CHECK(parse_duration_ns("0", ns) && ns == 0);
  CHECK(!parse_duration_ns("5", ns));
  CHECK(!parse_duration_ns("5 seconds", ns));
}

TEST(config_loads_a_go_collector_config) {
  const std::string text = R"(
receivers:
  otlp:
    protocols:
      grpc:
        endpoint: 0.0.0.0:4317
      http:
        endpoint: localhost:4318
  otlp/internal:
    protocols:
      http:
        endpoint: :14318
processors:
  memory_limiter:
    check_interval: 1s
    limit_mib: 256
    spike_limit_mib: 64
  batch:
    send_batch_size: 1000
    send_batch_max_size: 2000
    timeout: 1s
exporters:
  otlphttp/backend:
    endpoint: http://backend:4318/otlp
    headers:
      authorization: Bearer abc123
    compression: none
    retry_on_failure:
      initial_interval: 1s
      max_elapsed_time: 30s
    sending_queue:
      num_consumers: 4
  otlp/peer:
    endpoint: peer:4317
    tls:
      insecure: true
  debug:
    verbosity: detailed
extensions:
  health_check: {}
service:
  extensions: [health_check]
  pipelines:
    traces:
      receivers: [otlp, otlp/internal]
      processors: [memory_limiter, batch]
      exporters: [otlphttp/backend, otlp/peer]
    logs:
      receivers: [otlp]
      exporters: [debug]
)";
  CollectorConfig c;
  const ConfigResult r = load_config_text(text, c);
  REQUIRE(r.ok);
  CHECK_EQ(c.memory_limit, size_t{256} << 20);
  REQUIRE(c.receiver_list.size() == 2u);
  CHECK(c.receiver_list[0].name == "otlp");
  CHECK(c.receiver_list[0].grpc == "0.0.0.0:4317");
  CHECK(c.receiver_list[0].http == "127.0.0.1:4318");  // localhost mapped
  CHECK(c.receiver_list[1].http == "0.0.0.0:14318");
  CHECK(c.receiver_list[1].grpc.empty());
  REQUIRE(c.exporter_list.size() == 3u);
  const ExporterConfig* be = nullptr;
  for (const auto& e : c.exporter_list)
    if (e.name == "otlphttp/backend") be = &e;
  REQUIRE(be != nullptr);
  CHECK(be->kind == ExporterKind::OtlpHttp);
  CHECK(be->compression == Codec::None);
  CHECK_EQ(be->consumers, 4);
  CHECK_EQ(be->retry_initial_ms, 1000);
  CHECK_EQ(be->retry_max_elapsed_ms, 30000);
  REQUIRE(be->headers.size() == 1u);
  CHECK(be->headers[0].second == "Bearer abc123");
  for (const auto& e : c.exporter_list) {
    if (e.name == "otlp/peer") CHECK(e.kind == ExporterKind::OtlpGrpc && e.compression == Codec::Gzip);  // gzip by default, like Go
    if (e.name == "debug") CHECK(e.kind == ExporterKind::Debug && e.verbosity == 2);
  }
  REQUIRE(c.pipelines.size() == 2u);
  CHECK(c.pipelines[0].signal == Signal::Traces);
  CHECK(c.pipelines[0].batch);
  CHECK_EQ(c.pipelines[0].batch_cfg.send_batch_size, 1000u);
  CHECK_EQ(c.pipelines[0].batch_cfg.send_batch_max_size, 2000u);
  CHECK_EQ(c.pipelines[0].batch_cfg.timeout_ns, 1'000'000'000);
  CHECK(!c.pipelines[1].batch);  // no batch processor in the logs pipeline
  CHECK(c.health_listen == "127.0.0.1:13133");  // health_check extension: the Go default endpoint
  CHECK(r.warnings.empty());
}

TEST(config_errors_are_specific) {
  auto err_of = [](const std::string& text) {
    CollectorConfig c;
    const ConfigResult r = load_config_text(text, c);
    return r.ok ? std::string("(ok)") : r.error;
  };
  const std::string base = "receivers:\n  otlp:\n    protocols:\n      http:\n";
  CHECK(err_of(base + "exporters:\n  kafka:\n    brokers: [x]\nservice:\n  pipelines:\n    traces:\n      receivers: [otlp]\n      exporters: [kafka]\n")
            .find("'kafka' is not supported") != std::string::npos);
  CHECK(err_of(base + "exporters:\n  debug:\nservice:\n  pipelines:\n    traces:\n      receivers: [otlp]\n      exporters: [nope]\n")
            .find("nope, which is not defined") != std::string::npos);
  CHECK(err_of(base + "exporters:\n  otlp_http:\nservice:\n  pipelines:\n    traces:\n      receivers: [otlp]\n      exporters: [otlp_http]\n")
            .find("endpoint is required") != std::string::npos);
  CHECK(err_of(base + "processors:\n  unknown_processor:\nexporters:\n  debug:\nservice:\n  pipelines:\n    traces:\n      receivers: [otlp]\n      processors: [unknown_processor]\n      exporters: [debug]\n")
            .find("'unknown_processor' is not supported") != std::string::npos);
  CHECK(err_of(base + "exporters:\n  debug:\nservice:\n  pipelines:\n    unknown_signal:\n      receivers: [otlp]\n      exporters: [debug]\n")
            .find("'unknown_signal' is not supported") != std::string::npos);
  CHECK(err_of("receivers:\n  otlp:\n    protocols:\n      grpc:\n        tls: {cert_file: a.pem}\n"
               "exporters:\n  debug:\nservice:\n  pipelines:\n    traces:\n      receivers: [otlp]\n      exporters: [debug]\n")
            .find("cert_file and key_file") != std::string::npos);
}

TEST(e2e_config_fan_out_routing_and_headers) {
  Sink a(sink_cfg()), b(sink_cfg());
  std::string err;
  REQUIRE(a.start(&err));
  REQUIRE(b.start(&err));
  const std::string text = R"(
receivers:
  otlp:
    protocols:
      http:
        endpoint: 127.0.0.1:0
      grpc:
        endpoint: 127.0.0.1:0
  otlp/side:
    protocols:
      http:
        endpoint: 127.0.0.1:0
processors:
  batch:
    send_batch_size: 200
    timeout: 20ms
exporters:
  otlp_http/a:
    endpoint: http://127.0.0.1:)" + std::to_string(a.port()) + R"(
    compression: none
    headers:
      x-test: "yes"
  otlp_grpc/b:
    endpoint: 127.0.0.1:)" + std::to_string(b.port()) + R"(
    tls:
      insecure: true
  nop:
  debug:
service:
  pipelines:
    traces:
      receivers: [otlp]
      processors: [batch]
      exporters: [otlp_http/a, otlp_grpc/b]
    logs:
      receivers: [otlp]
      exporters: [otlp_http/a]
    metrics:
      receivers: [otlp]
      processors: [batch]
      exporters: [nop, debug]
    traces/side:
      receivers: [otlp/side]
      exporters: [otlp_grpc/b]
)";
  CollectorConfig cc;
  const ConfigResult r = load_config_text(text, cc);
  REQUIRE(r.ok);
  cc.workers = 2;
  Collector col(cc);
  REQUIRE(col.start(&err));
  REQUIRE(col.ports().size() == 3u);  // otlp http, otlp grpc, otlp/side http
  HttpClient main_http("127.0.0.1", col.ports()[0], 5000), side("127.0.0.1", col.ports()[2], 5000);
  h2::GrpcClient main_grpc("127.0.0.1", col.ports()[1], 5000);
  const Buf metric = gen::metrics(1, 5);
  h2::GrpcClient side_grpc("127.0.0.1", col.ports()[2], 5000);
  CHECK_EQ(side.post("/v1/metrics", "application/x-protobuf", "", metric.data(), metric.size()).status, 404);
  CHECK_EQ(side_grpc.call(grpc::export_path(Signal::Metrics), metric.data(), metric.size(), "").status, grpc::kUnimplemented);
  CHECK_EQ(col.stats().received_items[1].load(), 0u);
  for (int i = 0; i < 5; ++i) {
    const Buf t = gen::traces(static_cast<uint64_t>(i), 100), l = gen::logs(static_cast<uint64_t>(i), 100),
              m = gen::metrics(static_cast<uint64_t>(i), 100);
    CHECK_EQ(main_http.post("/v1/traces", "application/x-protobuf", "", t.data(), t.size()).status, 200);
    CHECK_EQ(main_grpc.call(grpc::export_path(Signal::Logs), l.data(), l.size(), "").status, grpc::kOk);
    CHECK_EQ(main_http.post("/v1/metrics", "application/x-protobuf", "", m.data(), m.size()).status, 200);
    CHECK_EQ(side.post("/v1/traces", "application/x-protobuf", "", t.data(), t.size()).status, 200);
  }
  col.stop();
  const Sink::Snapshot sa = a.snapshot(), sb = b.snapshot();
  CHECK_EQ(sa.items[0], 500u);   // traces from otlp: fanned out to a ...
  CHECK_EQ(sb.items[0], 1000u);  // ... and b, plus traces/side's 500 (b only)
  CHECK_EQ(sa.items[2], 500u);   // logs to a only
  CHECK_EQ(sb.items[2], 0u);
  CHECK_EQ(sa.items[1] + sb.items[1], 0u);  // metrics only to nop and debug
  CHECK_EQ(col.exported_by("nop", Signal::Metrics), 500u);
  CHECK_EQ(col.exported_by("debug", Signal::Metrics), 500u);
  CHECK_EQ(sa.tagged, sa.requests);  // every request to a carried the configured header
  CHECK(sa.requests > 0);
  CHECK_EQ(sa.invalid + sb.invalid, 0u);
  CHECK_EQ(col.memory_in_use(), 0);  // shared batches released once every exporter is done
}

TEST(e2e_health_and_prometheus_metrics) {
  Pipeline p(sink_cfg(), [](CollectorConfig& c) {
    c.health_listen = "127.0.0.1:0";
    c.metrics_listen = "127.0.0.1:0";
    c.batch = {100, 0, 10'000'000};
  });
  HttpClient health("127.0.0.1", p.col->admin_port(0), 5000), metrics("127.0.0.1", p.col->admin_port(1), 5000);
  const auto h = health.get("/");
  CHECK_EQ(h.status, 200);
  CHECK(h.body.find("Server available") != std::string::npos);
  HttpClient c("127.0.0.1", p.port(), 5000);
  const Buf req = gen::traces(1, 250);
  CHECK_EQ(c.post("/v1/traces", "application/x-protobuf", "", req.data(), req.size()).status, 200);
  for (int i = 0; i < 200 && p.sink.snapshot().items[0] < 250; ++i) std::this_thread::sleep_for(std::chrono::milliseconds(5));
  const auto m = metrics.get("/metrics");
  CHECK_EQ(m.status, 200);
  const std::string text = p.col->metrics_text();
  CHECK(text.find("otelcol_receiver_accepted_spans_total 250") != std::string::npos);
  CHECK(text.find("otelcol_exporter_sent_spans_total{exporter=\"otlp_http\"} 250") != std::string::npos);
  CHECK(text.find("# TYPE otelcol_exporter_queue_size gauge") != std::string::npos);
  CHECK(m.body.find("otelcol_receiver_accepted_spans_total") != std::string::npos);
  CHECK_EQ(health.get("/nope").status, 404);
}

TEST(debug_exporter_renders_items) {
  const Buf t = gen::traces(1, 3);
  const std::string basic = describe(Signal::Traces, t.data(), t.size(), 0);
  CHECK(basic == "traces: 1 resources, 3 spans");
  const std::string detailed = describe(Signal::Traces, t.data(), t.size(), 2);
  CHECK(detailed.find("span \"GET /api/v1/users/{id}\" trace_id=") != std::string::npos);
  CHECK(detailed.find("http.request.method=\"GET\"") != std::string::npos);
  CHECK(detailed.find("http.response.status_code=") != std::string::npos);
  const Buf l = gen::logs(2, 1);
  CHECK(describe(Signal::Logs, l.data(), l.size(), 1).find("severity=") != std::string::npos);
}

TEST(exporter_tls_files_are_checked_at_start) {
  if (!net::tls_available()) return;
  CollectorConfig c;
  const ConfigResult r = load_config_text(
      "receivers:\n  otlp:\n    protocols:\n      http: {endpoint: 127.0.0.1:0}\n"
      "exporters:\n  otlp_grpc:\n    endpoint: 127.0.0.1:1\n    tls: {ca_file: /nonexistent/ca.pem}\n"
      "service:\n  pipelines:\n    traces: {receivers: [otlp], exporters: [otlp_grpc]}\n",
      c);
  REQUIRE(r.ok);
  Collector col(c);
  std::string err;
  CHECK(!col.start(&err));  // fails before listening, naming the exporter and the file
  CHECK(err.find("otlp_grpc") != std::string::npos && err.find("/nonexistent/ca.pem") != std::string::npos);
}

TEST(buffer_pool_reuses_and_trims_idle_buffers) {
  BufferPool pool(8u << 20);
  CHECK_EQ(BufferPool::size_class(1), size_t{64 * 1024});
  CHECK_EQ(BufferPool::size_class(100 * 1024), size_t{128 * 1024});
  std::vector<uint8_t> a = pool.take(100 * 1024);
  CHECK(a.capacity() >= 128 * 1024 && a.empty());
  a.assign(1000, 7);
  const uint8_t* p = a.data();
  pool.give(std::move(a));
  CHECK_EQ(pool.retained_bytes(), size_t{128 * 1024});
  std::vector<uint8_t> b = pool.take(90 * 1024);  // same class: the pooled buffer comes back, empty
  CHECK(b.data() == p && b.empty());
  std::vector<uint8_t> big = pool.take(1u << 20);  // nothing pooled fits: a new one
  CHECK(big.capacity() >= (1u << 20) && big.data() != p);
  pool.give(std::move(b));
  pool.give(std::move(big));
  std::vector<uint8_t> small(100);
  pool.give(std::move(small));  // under 64 KiB: not pooled
  CHECK_EQ(pool.retained_bytes(), size_t{128 * 1024 + (1u << 20)});
  pool.trim();  // starts an interval: the low-water mark so far was 0, so nothing is freed
  CHECK_EQ(pool.retained_bytes(), size_t{128 * 1024 + (1u << 20)});
  std::vector<uint8_t> c = pool.take(64 * 1024);  // uses the 128 KiB buffer during the interval
  pool.give(std::move(c));
  CHECK_EQ(pool.trim(), size_t{1u << 20});  // the 1 MiB buffer sat idle all interval
  CHECK_EQ(pool.retained_bytes(), size_t{128 * 1024});
  CHECK_EQ(pool.trim(), size_t{128 * 1024});  // idle for a whole interval too
  CHECK_EQ(pool.retained_bytes(), size_t{0});
  BufferPool tiny(100 * 1024);  // a full pool frees instead of keeping
  tiny.give(tiny.take(200 * 1024));
  CHECK_EQ(tiny.retained_bytes(), size_t{0});
}

TEST(gzip_streams_are_reused_across_calls) {
  // The per-thread deflate/inflate state is reset between uses; interleaved sizes and levels must
  // still round-trip exactly.
  std::string err;
  for (int round = 0; round < 6; ++round) {
    const Buf req = gen::traces(1 + round * 3, 20 + round * 40);
    ByteBuf z;
    REQUIRE(gzip_body(req.data(), req.size(), z, round % 2 == 0 ? 1 : 6));
    ByteBuf out;
    REQUIRE(inflate_body(z.data(), z.size(), 64 << 20, out, &err));
    CHECK_EQ(out.size(), req.size());
    CHECK(std::memcmp(out.data(), req.data(), req.size()) == 0);
    if (round == 2) CHECK(!inflate_body(z.data(), z.size() / 2, 64 << 20, out, &err));  // truncated
  }
  std::vector<uint8_t> v;  // rounds after the failed inflate pass too; and the std::vector overload
  const Buf req = gen::logs(3, 50);
  REQUIRE(gzip_body(req.data(), req.size(), v));
  ByteBuf out;
  REQUIRE(inflate_body(v.data(), v.size(), 64 << 20, out, &err));
  CHECK_EQ(out.size(), req.size());
}


TEST(codecs_round_trip_and_enforce_limits) {
  const Buf req = gen::traces(42, 300, {2, 2});
  std::string err;
  for (Codec c : {Codec::Gzip, Codec::Zlib, Codec::Zstd, Codec::Snappy, Codec::SnappyFramed, Codec::Lz4}) {
    if (!codec_available(c)) continue;
    ByteBuf z, out;
    REQUIRE(compress(c, req.data(), req.size(), z));
    CHECK(z.size() < req.size());
    REQUIRE(decompress(c, z.data(), z.size(), 64 << 20, out, &err));
    CHECK_EQ(out.size(), req.size());
    CHECK(std::memcmp(out.data(), req.data(), req.size()) == 0);
    CHECK(!decompress(c, z.data(), z.size(), req.size() - 1, out, &err));  // decompression-bomb guard
    CHECK(err.find("size limit") != std::string::npos);
    CHECK(!decompress(c, z.data(), z.size() / 2, 64 << 20, out, &err));  // truncated
    ByteBuf e0, e1;  // empty input round-trips too
    REQUIRE(compress(c, req.data(), 0, e0));
    REQUIRE(decompress(c, e0.data(), e0.size(), 64 << 20, e1, &err));
    CHECK_EQ(e1.size(), size_t{0});
  }
  {  // gzip with two members back to back decodes both (as Go does); garbage after a member is an error
    const Buf a = gen::logs(1, 20), b = gen::logs(2, 30);
    ByteBuf za, zb, out;
    REQUIRE(compress(Codec::Gzip, a.data(), a.size(), za));
    REQUIRE(compress(Codec::Gzip, b.data(), b.size(), zb));
    Buf two(za.data(), za.data() + za.size());
    two.insert(two.end(), zb.data(), zb.data() + zb.size());
    REQUIRE(decompress(Codec::Gzip, two.data(), two.size(), 64 << 20, out, &err));
    CHECK_EQ(out.size(), a.size() + b.size());
    CHECK(std::memcmp(out.data() + a.size(), b.data(), b.size()) == 0);
    two.resize(za.size());
    two.push_back('x');
    two.push_back('y');
    CHECK(!decompress(Codec::Gzip, two.data(), two.size(), 64 << 20, out, &err));
  }
  if (codec_available(Codec::SnappyFramed)) {
    const Buf big = gen::logs(7, 3000);  // several 64 KiB chunks
    ByteBuf z, out;
    REQUIRE(compress(Codec::SnappyFramed, big.data(), big.size(), z));
    REQUIRE(decompress(Codec::Snappy, z.data(), z.size(), 64 << 20, out, &err));  // HTTP "snappy" accepts framed
    CHECK_EQ(out.size(), big.size());
    z.data()[14] ^= 0x40;  // corrupt the first chunk's data: the CRC-32C check catches it
    CHECK(!decompress(Codec::SnappyFramed, z.data(), z.size(), 64 << 20, out, &err));
  }
  // CRC-32C test vectors (RFC 3720): 32 zero bytes, and "123456789".
  const uint8_t zeros[32] = {};
  CHECK_EQ(crc32c(zeros, 32), 0x8A9136AAu);
  CHECK_EQ(crc32c(reinterpret_cast<const uint8_t*>("123456789"), 9), 0xE3069283u);
  Codec c;
  CHECK(codec_from_http("x-gzip", c) && c == Codec::Gzip);
  CHECK(codec_from_grpc("snappy", c) && c == Codec::SnappyFramed);  // grpc-go's snappy is framed
  CHECK(codec_from_http("snappy", c) && c == Codec::Snappy);        // HTTP snappy is the block format
  CHECK(!codec_from_http("br", c));
  CHECK(!codec_from_config("lz4", true, c));  // not a gRPC codec
}

TEST(json_round_trips_every_signal) {
  // proto -> JSON -> proto -> JSON: the second JSON equals the first, the protobuf validates with the
  // same item count, and a second protobuf pass is byte-identical.
  std::string err;
  for (Signal s : {Signal::Traces, Signal::Metrics, Signal::Logs})
    for (uint64_t seed : {1u, 2u, 3u}) {
      const Buf req = gen::request(s, seed, 40 + static_cast<int>(seed) * 7, {static_cast<int>(seed), 2});
      ByteBuf j1, p1, j2, p2;
      REQUIRE(proto_to_json(s, req.data(), req.size(), j1, &err));
      REQUIRE(json_to_proto(s, j1.data(), j1.size(), 64 << 20, p1, &err));
      REQUIRE(proto_to_json(s, p1.data(), p1.size(), j2, &err));
      CHECK(j1.size() == j2.size() && std::memcmp(j1.data(), j2.data(), j1.size()) == 0);
      REQUIRE(json_to_proto(s, j2.data(), j2.size(), 64 << 20, p2, &err));
      CHECK(p1.size() == p2.size() && std::memcmp(p1.data(), p2.data(), p1.size()) == 0);
      ParsedRequest a, b;
      REQUIRE(parse_request(s, req.data(), req.size(), a, &err));
      REQUIRE(parse_request(s, p1.data(), p1.size(), b, &err));
      CHECK_EQ(a.items, b.items);
    }
  const Buf t = gen::traces(9, 2);
  ByteBuf j;
  REQUIRE(proto_to_json(Signal::Traces, t.data(), t.size(), j, &err));
  const std::string js(reinterpret_cast<const char*>(j.data()), j.size());
  CHECK(js.rfind("{\"resourceSpans\":[{\"resource\":{\"attributes\":[{\"key\":", 0) == 0);
  CHECK(js.find("\"traceId\":\"") != std::string::npos);            // hex ids
  CHECK(js.find("\"startTimeUnixNano\":\"") != std::string::npos);  // 64-bit integers as strings
  CHECK(js.find("\"kind\":") != std::string::npos);
}

TEST(json_accepts_what_go_accepts) {
  // snake_case names, enum names, integers as numbers or strings, NaN, base64 bytes, escapes,
  // nested values, nulls and unknown fields.
  const std::string text = R"({
    "resource_spans": [{
      "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "caf\u00e9 \ud83d\ude00\n"}}],
                   "droppedAttributesCount": 0},
      "scopeSpans": [{
        "scope": {"name": "lib", "version": "1.0"},
        "spans": [{
          "trace_id": "5B8EFFF798038103D269B633813FC60C", "spanId": "eee19b7ec3c1b174", "parentSpanId": "",
          "name": "GET /", "kind": "SPAN_KIND_SERVER", "start_time_unix_nano": 1544712660000000000,
          "endTimeUnixNano": "1544712661000000000", "flags": 257,
          "attributes": [
            {"key": "b", "value": {"boolValue": true}}, {"key": "i", "value": {"intValue": "-42"}},
            {"key": "d", "value": {"doubleValue": "NaN"}}, {"key": "z", "value": {"bytesValue": "AQID"}},
            {"key": "a", "value": {"arrayValue": {"values": [{"intValue": 1}, {"stringValue": ""}, {"kvlistValue": {"values": []}}]}}},
            {"key": "n", "value": null}],
          "events": [], "status": {"code": 2, "message": "boom"},
          "someFutureField": {"nested": [1, 2.5e3, "x", true, null, {"k": []}]}
        }]
      }]
    }]
  })";
  ByteBuf pb, j;
  std::string err;
  REQUIRE(json_to_proto(Signal::Traces, reinterpret_cast<const uint8_t*>(text.data()), text.size(), 1 << 20, pb, &err));
  ParsedRequest pr;
  REQUIRE(parse_request(Signal::Traces, pb.data(), pb.size(), pr, &err));
  CHECK_EQ(pr.items, 1u);
  REQUIRE(proto_to_json(Signal::Traces, pb.data(), pb.size(), j, &err));
  const std::string out(reinterpret_cast<const char*>(j.data()), j.size());
  for (const char* want : {"\"traceId\":\"5b8efff798038103d269b633813fc60c\"", "\"spanId\":\"eee19b7ec3c1b174\"",
                           "\"kind\":2", "\"startTimeUnixNano\":\"1544712660000000000\"", "\"flags\":257",
                           "\"boolValue\":true", "\"intValue\":\"-42\"", "\"doubleValue\":\"NaN\"",
                           "\"bytesValue\":\"AQID\"", "{\"stringValue\":\"\"}", "\"kvlistValue\":{}",
                           "\"status\":{\"message\":\"boom\",\"code\":2}", "caf\xc3\xa9 \xf0\x9f\x98\x80\\n"})
    if (out.find(want) == std::string::npos) {
      std::fprintf(stderr, "    missing %s in %s\n", want, out.c_str());
      CHECK(false);
    }
  CHECK(out.find("parentSpanId") == std::string::npos);  // "" means absent
  CHECK(out.find("someFutureField") == std::string::npos);
  CHECK(out.find("\"events\"") == std::string::npos);  // [] means none
  // Metrics: enum names, packed arrays, sint32 and optional fields.
  const std::string m = R"({"resourceMetrics":[{"scopeMetrics":[{"metrics":[
      {"name":"h","histogram":{"aggregationTemporality":"AGGREGATION_TEMPORALITY_DELTA","dataPoints":[
        {"count":"3","sum":0,"bucketCounts":["1",2,"0"],"explicitBounds":[1.5,"Infinity"],"min":-0.5}]}},
      {"name":"e","exponentialHistogram":{"dataPoints":[{"scale":-3,"positive":{"offset":-2,"bucketCounts":[4,5]}}]}},
      {"name":"g","gauge":{"dataPoints":[{"asInt":"-7"},{"asDouble":0}]}}]}]}]})";
  REQUIRE(json_to_proto(Signal::Metrics, reinterpret_cast<const uint8_t*>(m.data()), m.size(), 1 << 20, pb, &err));
  REQUIRE(parse_request(Signal::Metrics, pb.data(), pb.size(), pr, &err));
  CHECK_EQ(pr.items, 4u);
  REQUIRE(proto_to_json(Signal::Metrics, pb.data(), pb.size(), j, &err));
  const std::string mo(reinterpret_cast<const char*>(j.data()), j.size());
  for (const char* want : {"\"aggregationTemporality\":1", "\"bucketCounts\":[\"1\",\"2\",\"0\"]",
                           "\"explicitBounds\":[1.5,\"Infinity\"]", "\"sum\":0", "\"min\":-0.5", "\"scale\":-3",
                           "\"offset\":-2", "\"bucketCounts\":[\"4\",\"5\"]", "\"asInt\":\"-7\"", "\"asDouble\":0"})
    if (mo.find(want) == std::string::npos) {
      std::fprintf(stderr, "    missing %s in %s\n", want, mo.c_str());
      CHECK(false);
    }
  // Logs: severity by name, body, event name.
  const std::string l = R"({"resourceLogs":[{"scopeLogs":[{"logRecords":[{"severityNumber":"SEVERITY_NUMBER_WARN",
      "body":{"stringValue":"disk low"},"eventName":"x","observed_time_unix_nano":"5"}]}]}]})";
  REQUIRE(json_to_proto(Signal::Logs, reinterpret_cast<const uint8_t*>(l.data()), l.size(), 1 << 20, pb, &err));
  REQUIRE(proto_to_json(Signal::Logs, pb.data(), pb.size(), j, &err));
  const std::string lo(reinterpret_cast<const char*>(j.data()), j.size());
  CHECK(lo.find("\"severityNumber\":13") != std::string::npos && lo.find("\"observedTimeUnixNano\":\"5\"") != std::string::npos);
  // An empty request is valid: {} and whitespace.
  REQUIRE(json_to_proto(Signal::Logs, reinterpret_cast<const uint8_t*>(" { } "), 5, 1 << 20, pb, &err));
  CHECK_EQ(pb.size(), size_t{0});
}

TEST(json_rejects_invalid_input) {
  auto err_of = [](Signal s, const std::string& t, size_t max_out = 1 << 20) {
    ByteBuf pb;
    std::string err;
    return json_to_proto(s, reinterpret_cast<const uint8_t*>(t.data()), t.size(), max_out, pb, &err) ? std::string("(ok)") : err;
  };
  const std::string span_pre = R"({"resourceSpans":[{"scopeSpans":[{"spans":[{)", span_post = "}]}]}]}";
  CHECK(err_of(Signal::Traces, span_pre + R"("traceId":"abcd")" + span_post).find("32 hex digits") != std::string::npos);
  CHECK(err_of(Signal::Traces, span_pre + R"("spanId":"zzzzzzzzzzzzzzzz")" + span_post).find("invalid hex") != std::string::npos);
  CHECK(err_of(Signal::Traces, span_pre + R"("kind":"SPAN_KIND_NOPE")" + span_post).find("unknown enum") != std::string::npos);
  CHECK(err_of(Signal::Traces, span_pre + R"("droppedAttributesCount":-1)" + span_post).find("unsigned") != std::string::npos);
  CHECK(err_of(Signal::Traces, span_pre + R"("droppedAttributesCount":4294967296)" + span_post).find("out-of-range") != std::string::npos);
  CHECK(err_of(Signal::Traces, span_pre + R"("startTimeUnixNano":1.5)" + span_post).find("integer") != std::string::npos);
  CHECK(err_of(Signal::Traces, span_pre + R"("name":5)" + span_post).find("expected a string") != std::string::npos);
  CHECK(err_of(Signal::Traces, span_pre + R"("attributes":{})" + span_post).find("expected an array") != std::string::npos);
  CHECK(err_of(Signal::Traces, span_pre + R"("name":"a\x")" + span_post).find("invalid escape") != std::string::npos);
  CHECK(err_of(Signal::Traces, R"({"resourceSpans":[])").find("expected ',' or '}'") != std::string::npos);
  CHECK(err_of(Signal::Traces, R"({"resourceSpans":[]} x)").find("after the JSON") != std::string::npos);
  CHECK(err_of(Signal::Traces, "[]").find("expected an object") != std::string::npos);
  CHECK(err_of(Signal::Traces, "").find("expected an object") != std::string::npos);
  CHECK(err_of(Signal::Logs, R"({"resourceLogs":[{"scopeLogs":[{"logRecords":[{"body":{"bytesValue":"!!"}}]}]}]})")
            .find("base64") != std::string::npos);
  std::string deep = R"({"resourceLogs":[{"scopeLogs":[{"logRecords":[{"body":)";
  for (int i = 0; i < 80; ++i) deep += R"({"arrayValue":{"values":[)";
  CHECK(err_of(Signal::Logs, deep).find("nesting too deep") != std::string::npos);
  CHECK(err_of(Signal::Metrics, "{\"resourceMetrics\":[{\"scopeMetrics\":[{\"metrics\":[{\"name\":\"" + std::string(5000, 'x') + "\"}]}]}]}", 1000)
            .find("size limit") != std::string::npos);
  CHECK_EQ(json_status(3, "bad \"x\"\n"), std::string("{\"code\":3,\"message\":\"bad \\\"x\\\"\\u000a\"}"));
}

TEST(e2e_json_zstd_snappy_over_http_and_grpc) {
  if (!codec_available(Codec::Zstd) || !codec_available(Codec::SnappyFramed)) return;
  for (int round = 0; round < 3; ++round) {
    // round 0: OTLP/HTTP, JSON + zstd out; round 1: OTLP/HTTP, protobuf + snappy out; round 2: gRPC + zstd out
    Pipeline p(sink_cfg(), [&](CollectorConfig& cc) {
      cc.grpc_export = round == 2;
      if (round == 2) cc.endpoint = "127.0.0.1:" + cc.endpoint.substr(cc.endpoint.rfind(':') + 1);
      cc.export_compression = round == 1 ? Codec::Snappy : Codec::Zstd;
      cc.export_json = round == 0;
    });
    HttpClient c("127.0.0.1", p.port(), 5000);
    h2::GrpcClient g("127.0.0.1", p.col->grpc_port(), 5000);
    std::string err;
    uint64_t sent = 0;
    for (int i = 0; i < 12; ++i) {
      const Buf body = gen::traces(static_cast<uint64_t>(round * 100 + i), 50, {2, 1});
      sent += 50;
      const Codec codecs[] = {Codec::None, Codec::Gzip, Codec::Zstd, Codec::Snappy, Codec::SnappyFramed, Codec::Lz4};
      const Codec codec = codecs[i % 6];
      if (i % 4 == 3) {  // gRPC in, with zstd or snappy (framed)
        const Codec gc = i % 8 == 3 ? Codec::Zstd : Codec::SnappyFramed;
        ByteBuf z;
        REQUIRE(compress(gc, body.data(), body.size(), z));
        CHECK_EQ(g.call(grpc::export_path(Signal::Traces), z.data(), z.size(), grpc_encoding(gc)).status, grpc::kOk);
        continue;
      }
      const bool json = i % 2 == 0;
      ByteBuf payload;
      if (json) REQUIRE(proto_to_json(Signal::Traces, body.data(), body.size(), payload, &err));
      else payload.append(body.data(), body.size());
      ByteBuf z;
      REQUIRE(compress(codec, payload.data(), payload.size(), z));
      const auto r = c.post("/v1/traces", json ? "application/json; charset=utf-8" : "application/x-protobuf",
                            http_encoding(codec), z.data(), z.size());
      CHECK_EQ(r.status, 200);
      if (json) CHECK(r.body == "{}");
    }
    p.col->stop();
    const Sink::Snapshot s = p.sink.snapshot();
    CHECK_EQ(s.items[0], sent);
    CHECK_EQ(s.invalid, 0u);
    CHECK(s.requests > 0);
    if (round == 0) CHECK(s.json == s.requests && s.by_codec[static_cast<int>(Codec::Zstd)] == s.requests);
    if (round == 1) CHECK(s.json == 0 && s.by_codec[static_cast<int>(Codec::Snappy)] == s.requests);
    if (round == 2) CHECK(s.by_codec[static_cast<int>(Codec::Zstd)] == s.requests);
  }
}

int main(int argc, char** argv) {
  std::signal(SIGPIPE, SIG_IGN);
  const char* filter = argc > 1 ? argv[1] : nullptr;
  int run = 0, failed = 0;
  for (const auto& t : registry()) {
    if (filter && std::strstr(t.name, filter) == nullptr) continue;
    ++run;
    const int before = g_fails;
    const auto t0 = std::chrono::steady_clock::now();
    try {
      t.fn();
    } catch (const Abort&) {
    } catch (const std::exception& e) {
      std::fprintf(stderr, "    exception: %s\n", e.what());
      ++g_fails;
    }
    const double ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
    const bool ok = g_fails == before;
    if (!ok) ++failed;
    std::printf("%s %-48s %8.1f ms\n", ok ? "PASS" : "FAIL", t.name, ms);
  }
  std::printf("\n%d tests, %d passed, %d failed\n", run, run - failed, failed);
  return failed == 0 ? 0 : 1;
}
