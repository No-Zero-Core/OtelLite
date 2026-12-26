#include "otlp.hpp"

#include <algorithm>
#include <cstdio>
#include <cstring>
#include <initializer_list>

#include "proto.hpp"

namespace otl {

const char* signal_name(Signal s) {
  switch (s) {
    case Signal::Traces: return "traces";
    case Signal::Metrics: return "metrics";
    case Signal::Logs: return "logs";
    case Signal::Profiles: return "profiles";
  }
  return "unknown";
}

const char* item_name(Signal s) {
  switch (s) {
    case Signal::Traces: return "spans";
    case Signal::Metrics: return "metric_points";
    case Signal::Logs: return "log_records";
    case Signal::Profiles: return "samples";
  }
  return "items";
}

const char* signal_path(Signal s) {
  switch (s) {
    case Signal::Traces: return "/v1/traces";
    case Signal::Metrics: return "/v1/metrics";
    case Signal::Logs: return "/v1/logs";
    case Signal::Profiles: return "/v1development/profiles";
  }
  return "/";
}

bool signal_from_path(std::string_view path, Signal& out) {
  if (path == "/v1/traces") out = Signal::Traces;
  else if (path == "/v1/metrics") out = Signal::Metrics;
  else if (path == "/v1/logs") out = Signal::Logs;
  else if (path == "/v1development/profiles") out = Signal::Profiles;
  else return false;
  return true;
}

// ---------------------------------------------------------------------------------------------
// OTLP schema (opentelemetry-proto v1). Only fields whose type we are sure of are listed; any
// other field number is treated as an unknown field and only needs to be well-formed.
// ---------------------------------------------------------------------------------------------
namespace schema {

enum class Kind : uint8_t { Unknown, Varint, I64, I32, Bytes, Id16, Id8, Message, PackedVarint, PackedI64, String };

struct Msg;
struct FieldSpec {
  uint32_t num;
  Kind kind;
  const Msg* msg;
};

// Every OTLP field number we validate is <= 16, so a message's fields are indexed directly by
// number: one array load per field instead of a search.
constexpr uint32_t kMaxKnownField = 16;
struct Msg {
  const char* name;
  FieldSpec by_num[kMaxKnownField + 1];
};

constexpr Msg make_msg(const char* name, std::initializer_list<FieldSpec> fields) {
  Msg m{name, {}};
  for (FieldSpec& s : m.by_num) s = FieldSpec{0, Kind::Unknown, nullptr};
  for (const FieldSpec& f : fields) m.by_num[f.num] = f;
  return m;
}

extern const Msg AnyValue, ArrayValue, KeyValueList, KeyValue, Resource, Scope;
extern const Msg Status, SpanEvent, SpanLink, Span, ScopeSpans, ResourceSpans;
extern const Msg LogRecord, ScopeLogs, ResourceLogs;
extern const Msg Exemplar, NumberDP, HistogramDP, Buckets, ExpHistogramDP, ValueAtQuantile, SummaryDP;
extern const Msg Gauge, Sum, Histogram, ExpHistogram, Summary, Metric, ScopeMetrics, ResourceMetrics;
extern const Msg ValueType, Sample, PMapping, PLine, PLocation, PFunction, PLink, PStack, KeyValueAndUnit, PDictionary;
extern const Msg Profile, ScopeProfiles, ResourceProfiles;

#define F(n, k) FieldSpec{n, Kind::k, nullptr}
#define M(n, m) FieldSpec{n, Kind::Message, &m}
#define DEF(name, ...) constinit const Msg name = make_msg(#name, {__VA_ARGS__});

// common.proto / resource.proto
DEF(AnyValue, F(1, String), F(2, Varint), F(3, Varint), F(4, I64), M(5, ArrayValue), M(6, KeyValueList), F(7, Bytes), F(8, Varint))
DEF(ArrayValue, M(1, AnyValue))
DEF(KeyValueList, M(1, KeyValue))
DEF(KeyValue, F(1, String), M(2, AnyValue), F(3, Varint))
DEF(EntityRef, F(1, String), F(2, String), F(3, String), F(4, String))
DEF(Resource, M(1, KeyValue), F(2, Varint), M(3, EntityRef))
DEF(Scope, F(1, String), F(2, String), M(3, KeyValue), F(4, Varint))

// trace.proto
DEF(Status, F(2, String), F(3, Varint))
DEF(SpanEvent, F(1, I64), F(2, String), M(3, KeyValue), F(4, Varint))
DEF(SpanLink, F(1, Id16), F(2, Id8), F(3, String), M(4, KeyValue), F(5, Varint), F(6, I32))
DEF(Span, F(1, Id16), F(2, Id8), F(3, String), F(4, Id8), F(5, String), F(6, Varint), F(7, I64), F(8, I64),
    M(9, KeyValue), F(10, Varint), M(11, SpanEvent), F(12, Varint), M(13, SpanLink), F(14, Varint), M(15, Status),
    F(16, I32))
DEF(ScopeSpans, M(1, Scope), M(2, Span), F(3, String))
DEF(ResourceSpans, M(1, Resource), M(2, ScopeSpans), F(3, String))

// logs.proto
DEF(LogRecord, F(1, I64), F(11, I64), F(2, Varint), F(3, String), M(5, AnyValue), M(6, KeyValue), F(7, Varint),
    F(8, I32), F(9, Id16), F(10, Id8), F(12, String))
DEF(ScopeLogs, M(1, Scope), M(2, LogRecord), F(3, String))
DEF(ResourceLogs, M(1, Resource), M(2, ScopeLogs), F(3, String))

// metrics.proto
DEF(Exemplar, M(7, KeyValue), F(2, I64), F(3, I64), F(6, I64), F(4, Id8), F(5, Id16))
DEF(NumberDP, M(7, KeyValue), F(2, I64), F(3, I64), F(4, I64), F(6, I64), M(5, Exemplar), F(8, Varint))
DEF(HistogramDP, M(9, KeyValue), F(2, I64), F(3, I64), F(4, I64), F(5, I64), F(6, PackedI64), F(7, PackedI64),
    M(8, Exemplar), F(10, Varint), F(11, I64), F(12, I64))
DEF(Buckets, F(1, Varint), F(2, PackedVarint))
DEF(ExpHistogramDP, M(1, KeyValue), F(2, I64), F(3, I64), F(4, I64), F(5, I64), F(6, Varint), F(7, I64),
    M(8, Buckets), M(9, Buckets), F(10, Varint), M(11, Exemplar), F(12, I64), F(13, I64), F(14, I64))
DEF(ValueAtQuantile, F(1, I64), F(2, I64))
DEF(SummaryDP, M(7, KeyValue), F(2, I64), F(3, I64), F(4, I64), F(5, I64), M(6, ValueAtQuantile), F(8, Varint))
DEF(Gauge, M(1, NumberDP))
DEF(Sum, M(1, NumberDP), F(2, Varint), F(3, Varint))
DEF(Histogram, M(1, HistogramDP), F(2, Varint))
DEF(ExpHistogram, M(1, ExpHistogramDP), F(2, Varint))
DEF(Summary, M(1, SummaryDP))
DEF(Metric, F(1, String), F(2, String), F(3, String), M(5, Gauge), M(7, Sum), M(9, Histogram), M(10, ExpHistogram),
    M(11, Summary), M(12, KeyValue))
DEF(ScopeMetrics, M(1, Scope), M(2, Metric), F(3, String))
DEF(ResourceMetrics, M(1, Resource), M(2, ScopeMetrics), F(3, String))

// profiles.proto (v1development)
DEF(ValueType, F(1, Varint), F(2, Varint))
DEF(Sample, F(1, Varint), F(2, PackedVarint), F(3, Varint), F(4, PackedVarint), F(5, PackedI64))
DEF(PMapping, F(1, Varint), F(2, Varint), F(3, Varint), F(4, Varint), F(5, PackedVarint))
DEF(PLine, F(1, Varint), F(2, Varint), F(3, Varint))
DEF(PLocation, F(1, Varint), F(2, Varint), M(3, PLine), F(4, PackedVarint))
DEF(PFunction, F(1, Varint), F(2, Varint), F(3, Varint), F(4, Varint))
DEF(PLink, F(1, Id16), F(2, Id8))
DEF(PStack, F(1, PackedVarint))
DEF(KeyValueAndUnit, F(1, Varint), M(2, AnyValue), F(3, Varint))
DEF(PDictionary, M(1, PMapping), M(2, PLocation), M(3, PFunction), M(4, PLink), F(5, String), M(6, KeyValueAndUnit),
    M(7, PStack))
DEF(Profile, M(1, ValueType), M(2, Sample), F(3, I64), F(4, Varint), M(5, ValueType), F(6, Varint), F(7, Id16),
    F(8, Varint), F(9, String), F(10, Bytes), F(11, PackedVarint))
DEF(ScopeProfiles, M(1, Scope), M(2, Profile), F(3, String))
DEF(ResourceProfiles, M(1, Resource), M(2, ScopeProfiles), F(3, String))

#undef F
#undef M
#undef DEF

}  // namespace schema

namespace {

using schema::FieldSpec;
using schema::Kind;
using schema::Msg;
using Buf = std::vector<uint8_t>;

constexpr int kMaxDepth = 64;

struct SignalSchema {
  const Msg* resource;
  const Msg* scope;
  const Msg* item;
  bool metrics;
  bool profiles = false;  // items are the samples inside each profile
};

const SignalSchema& schema_for(Signal s) {
  static const SignalSchema kTraces{&schema::ResourceSpans, &schema::ScopeSpans, &schema::Span, false};
  static const SignalSchema kMetrics{&schema::ResourceMetrics, &schema::ScopeMetrics, &schema::Metric, true};
  static const SignalSchema kLogs{&schema::ResourceLogs, &schema::ScopeLogs, &schema::LogRecord, false};
  static const SignalSchema kProfiles{&schema::ResourceProfiles, &schema::ScopeProfiles, &schema::Profile, false, true};
  switch (s) {
    case Signal::Traces: return kTraces;
    case Signal::Metrics: return kMetrics;
    case Signal::Logs: return kLogs;
    case Signal::Profiles: return kProfiles;
  }
  return kTraces;
}

bool fail(std::string* err, const char* msg, uint32_t field, const char* what) {
  if (err != nullptr) {
    char b[200];
    snprintf(b, sizeof b, "invalid %s (field %u): %s", msg, field, what);
    *err = b;
  }
  return false;
}

inline const FieldSpec* find(const Msg& m, uint32_t num) {
  if (num > schema::kMaxKnownField) return nullptr;
  const FieldSpec& s = m.by_num[num];
  return s.kind == Kind::Unknown ? nullptr : &s;
}

bool validate(const Msg& m, const uint8_t* p, const uint8_t* end, int depth, std::string* err);

// Reject overlong sequences, surrogate code points, truncated characters and values above U+10FFFF.
bool valid_utf8(const uint8_t* p, const uint8_t* end) {
  while (p < end) {
    while (end - p >= 8) {
      uint64_t word;
      std::memcpy(&word, p, sizeof word);
      if (word & 0x8080808080808080ULL) break;
      p += 8;
    }
    if (p == end) return true;
    const uint8_t c = *p++;
    if (c < 0x80) continue;
    if (c < 0xc2 || c > 0xf4) return false;
    int following = c < 0xe0 ? 1 : c < 0xf0 ? 2 : 3;
    if (end - p < following) return false;
    if ((c == 0xe0 && *p < 0xa0) || (c == 0xed && *p >= 0xa0) ||
        (c == 0xf0 && *p < 0x90) || (c == 0xf4 && *p >= 0x90)) return false;
    while (following-- > 0)
      if ((*p++ & 0xc0) != 0x80) return false;
  }
  return true;
}

bool check_field(const Msg& owner, const FieldSpec& spec, const pb::Field& f, int depth, std::string* err) {
  switch (spec.kind) {
    case Kind::Unknown:
      return true;
    case Kind::Varint:
      return f.wire_type == pb::kVarint || fail(err, owner.name, f.number, "expected varint");
    case Kind::I64:
      return f.wire_type == pb::kI64 || fail(err, owner.name, f.number, "expected 64-bit value");
    case Kind::I32:
      return f.wire_type == pb::kI32 || fail(err, owner.name, f.number, "expected 32-bit value");
    case Kind::String:
      if (f.wire_type != pb::kLen) return fail(err, owner.name, f.number, "expected string");
      return valid_utf8(f.data, f.end) || fail(err, owner.name, f.number, "invalid UTF-8");
    case Kind::Bytes:
      return f.wire_type == pb::kLen || fail(err, owner.name, f.number, "expected length-delimited value");
    case Kind::Id16:
      if (f.wire_type != pb::kLen) return fail(err, owner.name, f.number, "expected bytes");
      return f.value == 0 || f.value == 16 || fail(err, owner.name, f.number, "trace id must be 16 bytes");
    case Kind::Id8:
      if (f.wire_type != pb::kLen) return fail(err, owner.name, f.number, "expected bytes");
      return f.value == 0 || f.value == 8 || fail(err, owner.name, f.number, "span id must be 8 bytes");
    case Kind::Message:
      if (f.wire_type != pb::kLen) return fail(err, owner.name, f.number, "expected message");
      return validate(*spec.msg, f.data, f.end, depth + 1, err);
    case Kind::PackedI64:
      if (f.wire_type == pb::kI64) return true;
      if (f.wire_type != pb::kLen || f.value % 8 != 0)
        return fail(err, owner.name, f.number, "bad packed 64-bit array");
      return true;
    case Kind::PackedVarint: {
      if (f.wire_type == pb::kVarint) return true;
      if (f.wire_type != pb::kLen) return fail(err, owner.name, f.number, "bad packed varint array");
      const uint8_t* q = f.data;
      uint64_t v;
      while (q < f.end)
        if (!pb::read_varint(q, f.end, v)) return fail(err, owner.name, f.number, "bad packed varint array");
      return true;
    }
  }
  return true;
}

// Wire type each scalar kind must arrive with; 0xFF for kinds that need more than a compare.
constexpr uint8_t kExpectedWire[] = {0xFF, pb::kVarint, pb::kI64, pb::kI32, pb::kLen, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF};

bool validate(const Msg& m, const uint8_t* p, const uint8_t* end, int depth, std::string* err) {
  if (depth > kMaxDepth) return fail(err, m.name, 0, "nesting too deep");
  // A short KeyValue with one string AnyValue has single-byte tags and
  // lengths. These ASCII separators also delimit both UTF-8 strings.
  if (&m == &schema::KeyValue && depth < kMaxDepth && end - p >= 6 && end - p < 128 && p[0] == 0x0a) {
    const auto n = static_cast<size_t>(end - p);
    const size_t i = 2u + p[1];
    if (i <= n - 4 && p[i] == 0x12 && p[i+1] == n - i - 2 &&
        p[i+2] == 0x0a && p[i+3] == n - i - 4 && valid_utf8(p, end)) return true;
  }
  pb::Field f;
  while (p < end) {
    if (!pb::next_field(p, end, f)) return fail(err, m.name, f.number, "malformed protobuf");
    if (f.number > schema::kMaxKnownField) continue;  // unknown field: well-formed is enough
    const FieldSpec& spec = m.by_num[f.number];
    // Scalar and byte fields only need their wire type checked.
    if (kExpectedWire[static_cast<int>(spec.kind)] == f.wire_type || spec.kind == Kind::Unknown) continue;
    if (!check_field(m, spec, f, depth, err)) return false;
  }
  return true;
}

inline bool is_metric_data(uint32_t n) { return n == 5 || n == 7 || n == 9 || n == 10 || n == 11; }

// Data points in one (validated) Metric. With several oneof members present, the last one wins,
// as in every protobuf parser.
uint64_t metric_points(const uint8_t* p, const uint8_t* end) {
  pb::Field f;
  const uint8_t* dp = nullptr;
  const uint8_t* dend = nullptr;
  while (p < end && pb::next_field(p, end, f))
    if (is_metric_data(f.number) && f.wire_type == pb::kLen) {
      dp = f.data;
      dend = f.end;
    }
  uint64_t n = 0;
  while (dp != nullptr && dp < dend && pb::next_field(dp, dend, f))
    if (f.number == 1 && f.wire_type == pb::kLen) ++n;
  return n;
}

uint64_t profile_samples(const uint8_t* p, const uint8_t* end) {
  pb::Field f;
  uint64_t n = 0;
  while (p < end && pb::next_field(p, end, f))
    if (f.number == 2 && f.wire_type == pb::kLen) ++n;
  return n;
}

inline uint64_t item_count(const SignalSchema& sc, const pb::Field& item) {
  return sc.metrics ? metric_points(item.data, item.end) : sc.profiles ? profile_samples(item.data, item.end) : 1;
}

uint64_t scope_count(const SignalSchema& sc, const uint8_t* p, const uint8_t* end) {
  uint64_t n = 0;
  pb::Field f;
  while (p < end && pb::next_field(p, end, f))
    if (f.number == 2 && f.wire_type == pb::kLen) n += item_count(sc, f);
  return n;
}

// Walks a Scope{Spans,Metrics,Logs} payload: validates it and counts items.
bool walk_scope(const SignalSchema& sc, const uint8_t* p, const uint8_t* end, uint64_t& items, std::string* err) {
  pb::Field f;
  while (p < end) {
    if (!pb::next_field(p, end, f)) return fail(err, sc.scope->name, f.number, "malformed protobuf");
    if (f.number == 2) {
      if (f.wire_type != pb::kLen) return fail(err, sc.scope->name, 2, "expected message");
      if (!validate(*sc.item, f.data, f.end, 3, err)) return false;
      items += item_count(sc, f);
    } else if (const FieldSpec* spec = find(*sc.scope, f.number)) {
      if (!check_field(*sc.scope, *spec, f, 2, err)) return false;
    }
  }
  return true;
}

bool walk_resource(const SignalSchema& sc, const uint8_t* p, const uint8_t* end, uint64_t& items, std::string* err) {
  pb::Field f;
  while (p < end) {
    if (!pb::next_field(p, end, f)) return fail(err, sc.resource->name, f.number, "malformed protobuf");
    if (f.number == 2) {
      if (f.wire_type != pb::kLen) return fail(err, sc.resource->name, 2, "expected message");
      if (!walk_scope(sc, f.data, f.end, items, err)) return false;
    } else if (const FieldSpec* spec = find(*sc.resource, f.number)) {
      if (!check_field(*sc.resource, *spec, f, 1, err)) return false;
    }
  }
  return true;
}

void put_wrapped(Buf& out, uint32_t number, const Buf& payload) { pb::put_message(out, number, payload); }

// Splits a Metric payload: the first `take` data points go to head, the rest to tail. All other
// Metric fields (name, unit, temporality, ...) are copied into both halves.
void split_metric(const uint8_t* p, const uint8_t* end, uint64_t take, Buf& head, Buf& tail) {
  pb::Field f;
  const uint8_t* chosen = nullptr;
  for (const uint8_t* q = p; q < end && pb::next_field(q, end, f);)
    if (is_metric_data(f.number) && f.wire_type == pb::kLen) chosen = f.begin;
  for (const uint8_t* q = p; q < end && pb::next_field(q, end, f);) {
    if (is_metric_data(f.number) && f.wire_type == pb::kLen) {
      if (f.begin != chosen) continue;  // superseded oneof member
      Buf hd, tl;
      uint64_t n = 0;
      pb::Field g;
      for (const uint8_t* r = f.data; r < f.end && pb::next_field(r, f.end, g);) {
        if (g.number == 1 && g.wire_type == pb::kLen) {
          pb::put_raw(n < take ? hd : tl, g);
          ++n;
        } else {
          pb::put_raw(hd, g);
          pb::put_raw(tl, g);
        }
      }
      put_wrapped(head, f.number, hd);
      put_wrapped(tail, f.number, tl);
    } else {
      pb::put_raw(head, f);
      pb::put_raw(tail, f);
    }
  }
}

// Copies non-child fields into both halves and distributes the repeated child field (always field
// 2 at the resource and scope levels) so that head receives exactly `take` items.
template <typename Count, typename SplitChild>
void split_container(const uint8_t* p, const uint8_t* end, uint64_t take, Buf& head, Buf& tail, Count count,
                     SplitChild split_child) {
  pb::Field f;
  while (p < end && pb::next_field(p, end, f)) {
    if (f.number != 2 || f.wire_type != pb::kLen) {
      pb::put_raw(head, f);
      pb::put_raw(tail, f);
      continue;
    }
    const uint64_t c = count(f);
    if (take == 0) {
      pb::put_raw(tail, f);
    } else if (c <= take) {
      pb::put_raw(head, f);
      take -= c;
    } else {
      Buf h, t;
      split_child(f.data, f.end, take, h, t);
      put_wrapped(head, 2, h);
      put_wrapped(tail, 2, t);
      take = 0;
    }
  }
}

void split_scope(const SignalSchema& sc, const uint8_t* p, const uint8_t* end, uint64_t take, Buf& head, Buf& tail) {
  split_container(
      p, end, take, head, tail, [&](const pb::Field& f) { return item_count(sc, f); },
      [&](const uint8_t* q, const uint8_t* e, uint64_t t, Buf& h, Buf& tl) { split_metric(q, e, t, h, tl); });
}

}  // namespace

bool parse_request(Signal s, const uint8_t* data, size_t n, ParsedRequest& out, std::string* error) {
  out.resources.clear();
  out.items = 0;
  const SignalSchema& sc = schema_for(s);
  const uint8_t* p = data;
  const uint8_t* end = data + n;
  pb::Field f;
  while (p < end) {
    if (!pb::next_field(p, end, f)) return fail(error, "export request", f.number, "malformed protobuf");
    if (s == Signal::Profiles && f.number == 2) {  // the request-wide dictionary
      if (f.wire_type != pb::kLen) return fail(error, "export request", 2, "expected message");
      if (!validate(schema::PDictionary, f.data, f.end, 1, error)) return false;
      continue;
    }
    if (f.number != 1) continue;  // unknown top-level field
    if (f.wire_type != pb::kLen) return fail(error, "export request", 1, "expected message");
    uint64_t items = 0;
    if (!walk_resource(sc, f.data, f.end, items, error)) return false;
    out.resources.push_back({static_cast<size_t>(f.begin - data), f.size(), items});
    out.items += items;
  }
  return true;
}

void split_resource(Signal s, const uint8_t* field, size_t field_size, uint64_t take, Buf& head, Buf& tail) {
  const SignalSchema& sc = schema_for(s);
  const uint8_t* p = field;
  pb::Field f;
  if (!pb::next_field(p, field + field_size, f)) return;
  Buf h, t;
  split_container(
      f.data, f.end, take, h, t, [&](const pb::Field& g) { return scope_count(sc, g.data, g.end); },
      [&](const uint8_t* q, const uint8_t* e, uint64_t tk, Buf& hh, Buf& tt) { split_scope(sc, q, e, tk, hh, tt); });
  put_wrapped(head, 1, h);
  put_wrapped(tail, 1, t);
}

bool count_request(Signal s, const uint8_t* data, size_t n, uint64_t& items, std::vector<ResourceEntry>* resources) {
  items = 0;
  if (resources) resources->clear();
  const bool metrics = s == Signal::Metrics, profiles = s == Signal::Profiles;
  pb::Field rf, sf, it;
  for (const uint8_t* p = data; p < data + n;) {
    if (!pb::next_field(p, data + n, rf)) return false;
    if (rf.number != 1 || rf.wire_type != pb::kLen) continue;
    const uint64_t before = items;
    for (const uint8_t* q = rf.data; q < rf.end;) {
      if (!pb::next_field(q, rf.end, sf)) return false;
      if (sf.number != 2 || sf.wire_type != pb::kLen) continue;
      for (const uint8_t* r = sf.data; r < sf.end;) {
        if (!pb::next_field(r, sf.end, it)) return false;
        if (it.number == 2 && it.wire_type == pb::kLen)
          items += metrics ? metric_points(it.data, it.end) : profiles ? profile_samples(it.data, it.end) : 1;
      }
    }
    if (resources) resources->push_back({static_cast<size_t>(rf.begin - data), rf.size(), items - before});
  }
  return true;
}

void for_each_item(Signal s, const uint8_t* data, size_t n, const std::function<void(const uint8_t*, size_t)>& fn) {
  const SignalSchema& sc = schema_for(s);
  pb::Field rf, sf, itf, df, pf;
  for (const uint8_t* p = data; p < data + n && pb::next_field(p, data + n, rf);) {
    if (rf.number != 1) continue;
    for (const uint8_t* q = rf.data; q < rf.end && pb::next_field(q, rf.end, sf);) {
      if (sf.number != 2) continue;
      for (const uint8_t* r = sf.data; r < sf.end && pb::next_field(r, sf.end, itf);) {
        if (itf.number != 2) continue;
        if (!sc.metrics) {
          fn(itf.data, itf.payload_size());
          continue;
        }
        const uint8_t* dp = nullptr;
        const uint8_t* dend = nullptr;
        for (const uint8_t* m = itf.data; m < itf.end && pb::next_field(m, itf.end, df);)
          if (is_metric_data(df.number) && df.wire_type == pb::kLen) {
            dp = df.data;
            dend = df.end;
          }
        while (dp != nullptr && dp < dend && pb::next_field(dp, dend, pf))
          if (pf.number == 1 && pf.wire_type == pb::kLen) fn(pf.data, pf.payload_size());
      }
    }
  }
}

namespace {

std::string hex_bytes(const uint8_t* p, size_t n) {
  static const char* kHex = "0123456789abcdef";
  std::string out;
  for (size_t i = 0; i < n; ++i) {
    out.push_back(kHex[p[i] >> 4]);
    out.push_back(kHex[p[i] & 15]);
  }
  return out;
}

uint64_t le64(const uint8_t* p) {
  uint64_t v = 0;
  for (int i = 7; i >= 0; --i) v = (v << 8) | p[i];
  return v;
}

std::string_view as_text(const pb::Field& f) { return {reinterpret_cast<const char*>(f.data), f.payload_size()}; }

void render_any(const uint8_t* p, const uint8_t* end, std::string& out, int depth);

void render_kvs(const uint8_t* p, const uint8_t* end, uint32_t field, std::string& out, int depth) {
  pb::Field f, g;
  bool first = true;
  while (p < end && pb::next_field(p, end, f)) {
    if (f.number != field || f.wire_type != pb::kLen) continue;
    out += first ? "" : " ";
    first = false;
    for (const uint8_t* q = f.data; q < f.end && pb::next_field(q, f.end, g);) {
      if (g.number == 1 && g.wire_type == pb::kLen) out.append(as_text(g)).push_back('=');
      else if (g.number == 2 && g.wire_type == pb::kLen) render_any(g.data, g.end, out, depth + 1);
    }
  }
}

void render_any(const uint8_t* p, const uint8_t* end, std::string& out, int depth) {
  if (depth > 8) {
    out += "...";
    return;
  }
  pb::Field f;
  while (p < end && pb::next_field(p, end, f)) {
    switch (f.number) {
      case 1: out.append("\"").append(as_text(f)).append("\""); break;
      case 2: out += f.value ? "true" : "false"; break;
      case 3: out += std::to_string(static_cast<int64_t>(f.value)); break;
      case 4: {
        double d;
        uint64_t u = le64(f.data);
        std::memcpy(&d, &u, 8);
        char b[32];
        snprintf(b, sizeof b, "%g", d);
        out += b;
        break;
      }
      case 5: {
        out += "[";
        pb::Field g;
        bool first = true;
        for (const uint8_t* q = f.data; q < f.end && pb::next_field(q, f.end, g);)
          if (g.number == 1) {
            if (!first) out += ",";
            first = false;
            render_any(g.data, g.end, out, depth + 1);
          }
        out += "]";
        break;
      }
      case 6: out += "{"; render_kvs(f.data, f.end, 1, out, depth + 1); out += "}"; break;
      case 7: out += "0x" + hex_bytes(f.data, std::min<size_t>(f.payload_size(), 32)); break;
      default: break;
    }
  }
}

}  // namespace

std::string describe(Signal s, const uint8_t* data, size_t n, int verbosity) {
  uint64_t resources = 0, items = 0;
  std::string lines;
  static const char* kItem[] = {"spans", "data points", "log records"};
  pb::Field rf, sf, it, f;
  for (const uint8_t* p = data; p < data + n && pb::next_field(p, data + n, rf);) {
    if (rf.number != 1) continue;
    ++resources;
    for (const uint8_t* q = rf.data; q < rf.end && pb::next_field(q, rf.end, sf);) {
      if (sf.number != 2) continue;
      for (const uint8_t* r = sf.data; r < sf.end && pb::next_field(r, sf.end, it);) {
        if (it.number != 2 || it.wire_type != pb::kLen) continue;
        const uint64_t count = s == Signal::Metrics ? metric_points(it.data, it.end) : 1;
        items += count;
        if (verbosity < 1) continue;
        std::string line = "\n  ";
        std::string name, attrs, extra;
        for (const uint8_t* m = it.data; m < it.end && pb::next_field(m, it.end, f);) {
          if (s == Signal::Traces) {
            if (f.number == 5) name = std::string(as_text(f));
            else if (verbosity >= 2 && f.number == 1) extra += " trace_id=" + hex_bytes(f.data, f.payload_size());
            else if (verbosity >= 2 && f.number == 2) extra += " span_id=" + hex_bytes(f.data, f.payload_size());
            else if (verbosity >= 2 && f.number == 8 && f.wire_type == pb::kI64) extra += " end=" + std::to_string(le64(f.data));
            else if (verbosity >= 2 && f.number == 9) render_kvs(f.begin, f.end, 9, attrs, 0);
          } else if (s == Signal::Logs) {
            if (f.number == 5 && f.wire_type == pb::kLen) render_any(f.data, f.end, name, 0);
            else if (f.number == 3) extra = " severity=" + std::string(as_text(f)) + extra;
            else if (verbosity >= 2 && f.number == 6) render_kvs(f.begin, f.end, 6, attrs, 0);
          } else if (f.number == 1) {
            name = std::string(as_text(f));
          }
        }
        if (s == Signal::Traces) line += "span \"" + name + "\"" + extra;
        else if (s == Signal::Logs) line += "log" + extra + " body=" + name;
        else line += "metric \"" + name + "\" points=" + std::to_string(count);
        if (!attrs.empty()) line += " {" + attrs + "}";
        lines += line;
      }
    }
  }
  return std::string(signal_name(s)) + ": " + std::to_string(resources) + " resources, " + std::to_string(items) + " " +
         kItem[static_cast<int>(s)] + lines;
}

std::string encode_status(int grpc_code, std::string_view message) {
  Buf b;
  if (grpc_code != 0) pb::put_uint(b, 1, static_cast<uint64_t>(grpc_code));
  if (!message.empty()) pb::put_string(b, 2, message);
  return std::string(b.begin(), b.end());
}

}  // namespace otl
