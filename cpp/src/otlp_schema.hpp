#pragma once

// The OTLP schema: every message and field of opentelemetry-proto v1.x (traces, metrics, logs and
// the development profiles signal) with its exact protobuf type and both JSON names. Shared by the
// JSON transcoder and the edit layer behind the data-changing processors.

#include <cstddef>
#include <cstdint>
#include <string_view>

#include "otlp.hpp"

namespace otl::om {

enum class T : uint8_t { String, Bytes, Id, Bool, Int32, Enum, Uint32, Int64, Uint64, Sint32, Fixed32, Fixed64, Sfixed64, Double, Message };
constexpr uint8_t kRep = 1;       // repeated
constexpr uint8_t kPacked = 2;    // repeated scalar, packed
constexpr uint8_t kPresence = 4;  // oneof member or proto3 `optional`: present even when zero

struct Msg;
struct EnumDef {
  const char* const* names;
  int count;
};
struct Field {
  std::string_view camel;
  std::string_view snake;  // empty when the same as camel
  uint32_t num;
  T type;
  uint8_t flags;
  const Msg* msg;
  const EnumDef* en;
  uint8_t id_len;
};
struct Msg {
  const Field* fields;
  size_t count;
  uint8_t id;  // dense index, for per-type state
  const char* name;
};
constexpr int kMsgTypes = 64;
constexpr int kMaxDepth = 64;  // message nesting, as in the protobuf validator

const Msg& request_msg(Signal s);
const Msg& response_msg(Signal s);
uint8_t wire_of(T t);
const Field* by_num(const Msg& m, uint32_t num);
const Field* by_name(const Msg& m, std::string_view name);  // camelCase or snake_case

extern const EnumDef kSpanKind, kStatusCode, kTemporality, kSeverity;
extern const Msg AnyValue, ArrayValue, KeyValueList, KeyValue, EntityRef, Resource, Scope;
extern const Msg Status, Event, Link, Span, ScopeSpans, ResourceSpans, TraceRequest;
extern const Msg LogRecord, ScopeLogs, ResourceLogs, LogsRequest;
extern const Msg Exemplar, NumberDP, HistogramDP, Buckets, ExpHistogramDP, Quantile, SummaryDP;
extern const Msg Gauge, Sum, Histogram, ExpHistogram, Summary, Metric, ScopeMetrics, ResourceMetrics, MetricsRequest;
extern const Msg ValueType, Sample, ProfileMapping, ProfileLocation, ProfileLine, ProfileFunction, ProfileLink, ProfileStack;
extern const Msg KeyValueAndUnit, ProfilesDictionary, Profile, ScopeProfiles, ResourceProfiles, ProfilesRequest;

}  // namespace otl::om
