#include "otlp_schema.hpp"

#include <iterator>

#include "proto.hpp"

namespace otl::om {

namespace {
constexpr std::string_view sv(const char* s) { return s == nullptr ? std::string_view() : std::string_view(s); }
constexpr Field f(const char* camel, const char* snake, uint32_t num, T t, uint8_t flags = 0) {
  return Field{camel, sv(snake), num, t, flags, nullptr, nullptr, 0};
}
constexpr Field m(const char* camel, const char* snake, uint32_t num, const Msg* msg, uint8_t flags = 0) {
  return Field{camel, sv(snake), num, T::Message, flags, msg, nullptr, 0};
}
constexpr Field e(const char* camel, const char* snake, uint32_t num, const EnumDef* en) {
  return Field{camel, sv(snake), num, T::Enum, 0, nullptr, en, 0};
}
constexpr Field id(const char* camel, const char* snake, uint32_t num, uint8_t len) {
  return Field{camel, sv(snake), num, T::Id, 0, nullptr, nullptr, len};
}

}  // namespace

const char* const kSpanKindNames[] = {"SPAN_KIND_UNSPECIFIED", "SPAN_KIND_INTERNAL", "SPAN_KIND_SERVER",
                                      "SPAN_KIND_CLIENT", "SPAN_KIND_PRODUCER", "SPAN_KIND_CONSUMER"};
const char* const kStatusCodeNames[] = {"STATUS_CODE_UNSET", "STATUS_CODE_OK", "STATUS_CODE_ERROR"};
const char* const kTemporalityNames[] = {"AGGREGATION_TEMPORALITY_UNSPECIFIED", "AGGREGATION_TEMPORALITY_DELTA",
                                         "AGGREGATION_TEMPORALITY_CUMULATIVE"};
const char* const kSeverityNames[] = {
    "SEVERITY_NUMBER_UNSPECIFIED", "SEVERITY_NUMBER_TRACE",  "SEVERITY_NUMBER_TRACE2", "SEVERITY_NUMBER_TRACE3",
    "SEVERITY_NUMBER_TRACE4",      "SEVERITY_NUMBER_DEBUG",  "SEVERITY_NUMBER_DEBUG2", "SEVERITY_NUMBER_DEBUG3",
    "SEVERITY_NUMBER_DEBUG4",      "SEVERITY_NUMBER_INFO",   "SEVERITY_NUMBER_INFO2",  "SEVERITY_NUMBER_INFO3",
    "SEVERITY_NUMBER_INFO4",       "SEVERITY_NUMBER_WARN",   "SEVERITY_NUMBER_WARN2",  "SEVERITY_NUMBER_WARN3",
    "SEVERITY_NUMBER_WARN4",       "SEVERITY_NUMBER_ERROR",  "SEVERITY_NUMBER_ERROR2", "SEVERITY_NUMBER_ERROR3",
    "SEVERITY_NUMBER_ERROR4",      "SEVERITY_NUMBER_FATAL",  "SEVERITY_NUMBER_FATAL2", "SEVERITY_NUMBER_FATAL3",
    "SEVERITY_NUMBER_FATAL4"};
extern const EnumDef kSpanKind{kSpanKindNames, 6};
extern const EnumDef kStatusCode{kStatusCodeNames, 3};
extern const EnumDef kTemporality{kTemporalityNames, 3};
extern const EnumDef kSeverity{kSeverityNames, 25};

extern const Msg AnyValue, ArrayValue, KeyValueList, KeyValue, EntityRef, Resource, Scope;
extern const Msg Status, Event, Link, Span, ScopeSpans, ResourceSpans, TraceRequest;
extern const Msg LogRecord, ScopeLogs, ResourceLogs, LogsRequest;
extern const Msg Exemplar, NumberDP, HistogramDP, Buckets, ExpHistogramDP, Quantile, SummaryDP;
extern const Msg Gauge, Sum, Histogram, ExpHistogram, Summary, Metric, ScopeMetrics, ResourceMetrics, MetricsRequest;

constexpr int kMsgBase = __COUNTER__;
#define MSG(name, ...)                         \
  const Field name##_fields[] = {__VA_ARGS__}; \
  const Msg name{name##_fields, std::size(name##_fields), static_cast<uint8_t>(__COUNTER__ - kMsgBase - 1), #name};

// common.proto / resource.proto
MSG(AnyValue, f("stringValue", "string_value", 1, T::String, kPresence), f("boolValue", "bool_value", 2, T::Bool, kPresence),
    f("intValue", "int_value", 3, T::Int64, kPresence), f("doubleValue", "double_value", 4, T::Double, kPresence),
    m("arrayValue", "array_value", 5, &ArrayValue, kPresence), m("kvlistValue", "kvlist_value", 6, &KeyValueList, kPresence),
    f("bytesValue", "bytes_value", 7, T::Bytes, kPresence),
    f("stringValueStrindex", "string_value_strindex", 8, T::Int32, kPresence))
MSG(ArrayValue, m("values", nullptr, 1, &AnyValue, kRep))
MSG(KeyValueList, m("values", nullptr, 1, &KeyValue, kRep))
MSG(KeyValue, f("key", nullptr, 1, T::String), m("value", nullptr, 2, &AnyValue), f("keyStrindex", "key_strindex", 3, T::Int32))
MSG(EntityRef, f("schemaUrl", "schema_url", 1, T::String), f("type", nullptr, 2, T::String),
    f("idKeys", "id_keys", 3, T::String, kRep), f("descriptionKeys", "description_keys", 4, T::String, kRep))
MSG(Resource, m("attributes", nullptr, 1, &KeyValue, kRep),
    f("droppedAttributesCount", "dropped_attributes_count", 2, T::Uint32), m("entityRefs", "entity_refs", 3, &EntityRef, kRep))
MSG(Scope, f("name", nullptr, 1, T::String), f("version", nullptr, 2, T::String), m("attributes", nullptr, 3, &KeyValue, kRep),
    f("droppedAttributesCount", "dropped_attributes_count", 4, T::Uint32))

// trace.proto
MSG(Status, f("message", nullptr, 2, T::String), e("code", nullptr, 3, &kStatusCode))
MSG(Event, f("timeUnixNano", "time_unix_nano", 1, T::Fixed64), f("name", nullptr, 2, T::String),
    m("attributes", nullptr, 3, &KeyValue, kRep), f("droppedAttributesCount", "dropped_attributes_count", 4, T::Uint32))
MSG(Link, id("traceId", "trace_id", 1, 16), id("spanId", "span_id", 2, 8), f("traceState", "trace_state", 3, T::String),
    m("attributes", nullptr, 4, &KeyValue, kRep), f("droppedAttributesCount", "dropped_attributes_count", 5, T::Uint32),
    f("flags", nullptr, 6, T::Fixed32))
MSG(Span, id("traceId", "trace_id", 1, 16), id("spanId", "span_id", 2, 8), f("traceState", "trace_state", 3, T::String),
    id("parentSpanId", "parent_span_id", 4, 8), f("flags", nullptr, 16, T::Fixed32), f("name", nullptr, 5, T::String),
    e("kind", nullptr, 6, &kSpanKind), f("startTimeUnixNano", "start_time_unix_nano", 7, T::Fixed64),
    f("endTimeUnixNano", "end_time_unix_nano", 8, T::Fixed64), m("attributes", nullptr, 9, &KeyValue, kRep),
    f("droppedAttributesCount", "dropped_attributes_count", 10, T::Uint32), m("events", nullptr, 11, &Event, kRep),
    f("droppedEventsCount", "dropped_events_count", 12, T::Uint32), m("links", nullptr, 13, &Link, kRep),
    f("droppedLinksCount", "dropped_links_count", 14, T::Uint32), m("status", nullptr, 15, &Status))
MSG(ScopeSpans, m("scope", nullptr, 1, &Scope), m("spans", nullptr, 2, &Span, kRep), f("schemaUrl", "schema_url", 3, T::String))
MSG(ResourceSpans, m("resource", nullptr, 1, &Resource), m("scopeSpans", "scope_spans", 2, &ScopeSpans, kRep),
    f("schemaUrl", "schema_url", 3, T::String))
MSG(TraceRequest, m("resourceSpans", "resource_spans", 1, &ResourceSpans, kRep))

// logs.proto
MSG(LogRecord, f("timeUnixNano", "time_unix_nano", 1, T::Fixed64),
    f("observedTimeUnixNano", "observed_time_unix_nano", 11, T::Fixed64), e("severityNumber", "severity_number", 2, &kSeverity),
    f("severityText", "severity_text", 3, T::String), m("body", nullptr, 5, &AnyValue), m("attributes", nullptr, 6, &KeyValue, kRep),
    f("droppedAttributesCount", "dropped_attributes_count", 7, T::Uint32), f("flags", nullptr, 8, T::Fixed32),
    id("traceId", "trace_id", 9, 16), id("spanId", "span_id", 10, 8), f("eventName", "event_name", 12, T::String))
MSG(ScopeLogs, m("scope", nullptr, 1, &Scope), m("logRecords", "log_records", 2, &LogRecord, kRep),
    f("schemaUrl", "schema_url", 3, T::String))
MSG(ResourceLogs, m("resource", nullptr, 1, &Resource), m("scopeLogs", "scope_logs", 2, &ScopeLogs, kRep),
    f("schemaUrl", "schema_url", 3, T::String))
MSG(LogsRequest, m("resourceLogs", "resource_logs", 1, &ResourceLogs, kRep))

// metrics.proto
MSG(Exemplar, m("filteredAttributes", "filtered_attributes", 7, &KeyValue, kRep), f("timeUnixNano", "time_unix_nano", 2, T::Fixed64),
    f("asDouble", "as_double", 3, T::Double, kPresence), f("asInt", "as_int", 6, T::Sfixed64, kPresence),
    id("spanId", "span_id", 4, 8), id("traceId", "trace_id", 5, 16))
MSG(NumberDP, m("attributes", nullptr, 7, &KeyValue, kRep), f("startTimeUnixNano", "start_time_unix_nano", 2, T::Fixed64),
    f("timeUnixNano", "time_unix_nano", 3, T::Fixed64), f("asDouble", "as_double", 4, T::Double, kPresence),
    f("asInt", "as_int", 6, T::Sfixed64, kPresence), m("exemplars", nullptr, 5, &Exemplar, kRep), f("flags", nullptr, 8, T::Uint32))
MSG(HistogramDP, m("attributes", nullptr, 9, &KeyValue, kRep), f("startTimeUnixNano", "start_time_unix_nano", 2, T::Fixed64),
    f("timeUnixNano", "time_unix_nano", 3, T::Fixed64), f("count", nullptr, 4, T::Fixed64), f("sum", nullptr, 5, T::Double, kPresence),
    f("bucketCounts", "bucket_counts", 6, T::Fixed64, kRep | kPacked),
    f("explicitBounds", "explicit_bounds", 7, T::Double, kRep | kPacked), m("exemplars", nullptr, 8, &Exemplar, kRep),
    f("flags", nullptr, 10, T::Uint32), f("min", nullptr, 11, T::Double, kPresence), f("max", nullptr, 12, T::Double, kPresence))
MSG(Buckets, f("offset", nullptr, 1, T::Sint32), f("bucketCounts", "bucket_counts", 2, T::Uint64, kRep | kPacked))
MSG(ExpHistogramDP, m("attributes", nullptr, 1, &KeyValue, kRep), f("startTimeUnixNano", "start_time_unix_nano", 2, T::Fixed64),
    f("timeUnixNano", "time_unix_nano", 3, T::Fixed64), f("count", nullptr, 4, T::Fixed64), f("sum", nullptr, 5, T::Double, kPresence),
    f("scale", nullptr, 6, T::Sint32), f("zeroCount", "zero_count", 7, T::Fixed64), m("positive", nullptr, 8, &Buckets),
    m("negative", nullptr, 9, &Buckets), f("flags", nullptr, 10, T::Uint32), m("exemplars", nullptr, 11, &Exemplar, kRep),
    f("min", nullptr, 12, T::Double, kPresence), f("max", nullptr, 13, T::Double, kPresence),
    f("zeroThreshold", "zero_threshold", 14, T::Double))
MSG(Quantile, f("quantile", nullptr, 1, T::Double), f("value", nullptr, 2, T::Double))
MSG(SummaryDP, m("attributes", nullptr, 7, &KeyValue, kRep), f("startTimeUnixNano", "start_time_unix_nano", 2, T::Fixed64),
    f("timeUnixNano", "time_unix_nano", 3, T::Fixed64), f("count", nullptr, 4, T::Fixed64), f("sum", nullptr, 5, T::Double),
    m("quantileValues", "quantile_values", 6, &Quantile, kRep), f("flags", nullptr, 8, T::Uint32))
MSG(Gauge, m("dataPoints", "data_points", 1, &NumberDP, kRep))
MSG(Sum, m("dataPoints", "data_points", 1, &NumberDP, kRep),
    e("aggregationTemporality", "aggregation_temporality", 2, &kTemporality), f("isMonotonic", "is_monotonic", 3, T::Bool))
MSG(Histogram, m("dataPoints", "data_points", 1, &HistogramDP, kRep),
    e("aggregationTemporality", "aggregation_temporality", 2, &kTemporality))
MSG(ExpHistogram, m("dataPoints", "data_points", 1, &ExpHistogramDP, kRep),
    e("aggregationTemporality", "aggregation_temporality", 2, &kTemporality))
MSG(Summary, m("dataPoints", "data_points", 1, &SummaryDP, kRep))
MSG(Metric, f("name", nullptr, 1, T::String), f("description", nullptr, 2, T::String), f("unit", nullptr, 3, T::String),
    m("gauge", nullptr, 5, &Gauge, kPresence), m("sum", nullptr, 7, &Sum, kPresence), m("histogram", nullptr, 9, &Histogram, kPresence),
    m("exponentialHistogram", "exponential_histogram", 10, &ExpHistogram, kPresence),
    m("summary", nullptr, 11, &Summary, kPresence), m("metadata", nullptr, 12, &KeyValue, kRep))
MSG(ScopeMetrics, m("scope", nullptr, 1, &Scope), m("metrics", nullptr, 2, &Metric, kRep), f("schemaUrl", "schema_url", 3, T::String))
MSG(ResourceMetrics, m("resource", nullptr, 1, &Resource), m("scopeMetrics", "scope_metrics", 2, &ScopeMetrics, kRep),
    f("schemaUrl", "schema_url", 3, T::String))
MSG(MetricsRequest, m("resourceMetrics", "resource_metrics", 1, &ResourceMetrics, kRep))




// profiles.proto (v1development): samples reference a request-level dictionary by index.
MSG(ValueType, f("typeStrindex", "type_strindex", 1, T::Int32), f("unitStrindex", "unit_strindex", 2, T::Int32))
MSG(Sample, f("stackIndex", "stack_index", 1, T::Int32), f("attributeIndices", "attribute_indices", 2, T::Int32, kRep | kPacked),
    f("linkIndex", "link_index", 3, T::Int32), f("values", nullptr, 4, T::Int64, kRep | kPacked),
    f("timestampsUnixNano", "timestamps_unix_nano", 5, T::Fixed64, kRep | kPacked))
MSG(ProfileMapping, f("memoryStart", "memory_start", 1, T::Uint64), f("memoryLimit", "memory_limit", 2, T::Uint64),
    f("fileOffset", "file_offset", 3, T::Uint64), f("filenameStrindex", "filename_strindex", 4, T::Int32),
    f("attributeIndices", "attribute_indices", 5, T::Int32, kRep | kPacked))
MSG(ProfileLine, f("functionIndex", "function_index", 1, T::Int32), f("line", nullptr, 2, T::Int64), f("column", nullptr, 3, T::Int64))
MSG(ProfileLocation, f("mappingIndex", "mapping_index", 1, T::Int32), f("address", nullptr, 2, T::Uint64),
    m("lines", nullptr, 3, &ProfileLine, kRep), f("attributeIndices", "attribute_indices", 4, T::Int32, kRep | kPacked))
MSG(ProfileFunction, f("nameStrindex", "name_strindex", 1, T::Int32), f("systemNameStrindex", "system_name_strindex", 2, T::Int32),
    f("filenameStrindex", "filename_strindex", 3, T::Int32), f("startLine", "start_line", 4, T::Int64))
MSG(ProfileLink, id("traceId", "trace_id", 1, 16), id("spanId", "span_id", 2, 8))
MSG(ProfileStack, f("locationIndices", "location_indices", 1, T::Int32, kRep | kPacked))
MSG(KeyValueAndUnit, f("keyStrindex", "key_strindex", 1, T::Int32), m("value", nullptr, 2, &AnyValue),
    f("unitStrindex", "unit_strindex", 3, T::Int32))
MSG(ProfilesDictionary, m("mappingTable", "mapping_table", 1, &ProfileMapping, kRep),
    m("locationTable", "location_table", 2, &ProfileLocation, kRep), m("functionTable", "function_table", 3, &ProfileFunction, kRep),
    m("linkTable", "link_table", 4, &ProfileLink, kRep), f("stringTable", "string_table", 5, T::String, kRep),
    m("attributeTable", "attribute_table", 6, &KeyValueAndUnit, kRep), m("stackTable", "stack_table", 7, &ProfileStack, kRep))
MSG(Profile, m("sampleType", "sample_type", 1, &ValueType), m("samples", nullptr, 2, &Sample, kRep),
    f("timeUnixNano", "time_unix_nano", 3, T::Fixed64), f("durationNano", "duration_nano", 4, T::Uint64),
    m("periodType", "period_type", 5, &ValueType), f("period", nullptr, 6, T::Int64), id("profileId", "profile_id", 7, 16),
    f("droppedAttributesCount", "dropped_attributes_count", 8, T::Uint32),
    f("originalPayloadFormat", "original_payload_format", 9, T::String), f("originalPayload", "original_payload", 10, T::Bytes),
    f("attributeIndices", "attribute_indices", 11, T::Int32, kRep | kPacked))
MSG(ScopeProfiles, m("scope", nullptr, 1, &Scope), m("profiles", nullptr, 2, &Profile, kRep), f("schemaUrl", "schema_url", 3, T::String))
MSG(ResourceProfiles, m("resource", nullptr, 1, &Resource), m("scopeProfiles", "scope_profiles", 2, &ScopeProfiles, kRep),
    f("schemaUrl", "schema_url", 3, T::String))
MSG(ProfilesRequest, m("resourceProfiles", "resource_profiles", 1, &ResourceProfiles, kRep),
    m("dictionary", nullptr, 2, &ProfilesDictionary))

MSG(TracePartial, f("rejectedSpans", "rejected_spans", 1, T::Int64), f("errorMessage", "error_message", 2, T::String))
MSG(TraceResponse, m("partialSuccess", "partial_success", 1, &TracePartial))
MSG(MetricPartial, f("rejectedDataPoints", "rejected_data_points", 1, T::Int64), f("errorMessage", "error_message", 2, T::String))
MSG(MetricResponse, m("partialSuccess", "partial_success", 1, &MetricPartial))
MSG(LogPartial, f("rejectedLogRecords", "rejected_log_records", 1, T::Int64), f("errorMessage", "error_message", 2, T::String))
MSG(LogResponse, m("partialSuccess", "partial_success", 1, &LogPartial))
MSG(ProfilePartial, f("rejectedProfiles", "rejected_profiles", 1, T::Int64), f("errorMessage", "error_message", 2, T::String))
MSG(ProfileResponse, m("partialSuccess", "partial_success", 1, &ProfilePartial))

const Msg& response_msg(Signal s) {
  switch (s) {
    case Signal::Traces: return TraceResponse;
    case Signal::Metrics: return MetricResponse;
    case Signal::Logs: return LogResponse;
    case Signal::Profiles: return ProfileResponse;
  }
  return TraceResponse;
}

#undef MSG
static_assert(__COUNTER__ - kMsgBase - 1 <= kMsgTypes, "raise kMsgTypes");

const Msg& request_msg(Signal s) {
  switch (s) {
    case Signal::Traces: return TraceRequest;
    case Signal::Metrics: return MetricsRequest;
    case Signal::Logs: return LogsRequest;
    case Signal::Profiles: return ProfilesRequest;
  }
  return TraceRequest;
}

uint8_t wire_of(T t) {
  switch (t) {
    case T::String:
    case T::Bytes:
    case T::Id:
    case T::Message: return pb::kLen;
    case T::Fixed32: return pb::kI32;
    case T::Fixed64:
    case T::Sfixed64:
    case T::Double: return pb::kI64;
    default: return pb::kVarint;
  }
}

const Field* by_num(const Msg& m, uint32_t num) {
  for (size_t i = 0; i < m.count; ++i)
    if (m.fields[i].num == num) return &m.fields[i];
  return nullptr;
}

const Field* by_name(const Msg& m, std::string_view name) {
  for (size_t i = 0; i < m.count; ++i)
    if (m.fields[i].camel == name || (!m.fields[i].snake.empty() && m.fields[i].snake == name)) return &m.fields[i];
  return nullptr;
}

}  // namespace otl::om
