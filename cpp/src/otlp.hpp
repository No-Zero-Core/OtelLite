#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>
#include <string_view>
#include <vector>

namespace otl {

// Profiles is the OTLP development signal: requests carry a shared dictionary, so they are never
// batched by splicing (as in Go, the batch processor does not take profiles).
enum class Signal : uint8_t { Traces = 0, Metrics = 1, Logs = 2, Profiles = 3 };
constexpr int kSignalCount = 4;
constexpr Signal kAllSignals[] = {Signal::Traces, Signal::Metrics, Signal::Logs, Signal::Profiles};

const char* signal_name(Signal s);  // "traces"
const char* signal_path(Signal s);  // "/v1/traces", "/v1development/profiles"
const char* item_name(Signal s);    // "spans", "metric_points", "log_records", "samples"
bool signal_from_path(std::string_view path, Signal& out);

// One top-level `resource_spans` / `resource_metrics` / `resource_logs` entry of an export request.
struct ResourceEntry {
  size_t offset = 0;   // where the field (tag byte) starts in the parsed buffer
  size_t size = 0;     // tag + length prefix + payload
  uint64_t items = 0;  // spans, metric data points, log records or profile samples inside it
};

struct ParsedRequest {
  std::vector<ResourceEntry> resources;
  uint64_t items = 0;
};

// Validates an Export{Trace,Metrics,Logs}ServiceRequest against the OTLP schema, all the way
// down (wire types, nested messages, trace/span id lengths), without allocating, and counts its
// items. Unknown fields are allowed, as in protobuf, as long as they are well-formed.
bool parse_request(Signal s, const uint8_t* data, size_t n, ParsedRequest& out, std::string* error);

// Splits one validated resource entry (full field bytes) into a part holding its first `take`
// items and a part holding the rest. Both parts are appended as complete resource fields.
// Requires 0 < take < items in the entry. Metrics are split at data-point granularity.
void split_resource(Signal s, const uint8_t* field, size_t field_size, uint64_t take, std::vector<uint8_t>& head,
                    std::vector<uint8_t>& tail);

// Walks only resource/scope/item levels, optionally indexing resource boundaries.
// For previously validated batches or a counting sink, never for admission.
bool count_request(Signal s, const uint8_t* data, size_t n, uint64_t& items, std::vector<ResourceEntry>* resources = nullptr);

// Calls fn for every item (span, log record, metric data point) of a validated request, in order.
void for_each_item(Signal s, const uint8_t* data, size_t n, const std::function<void(const uint8_t*, size_t)>& fn);

// Human-readable rendering of a validated request for the debug exporter: verbosity 0 is a summary
// line, 1 adds a line per item, 2 adds ids, timing, status and attributes.
std::string describe(Signal s, const uint8_t* data, size_t n, int verbosity);

// Encodes a google.rpc.Status message (used as the OTLP/HTTP error response body).
std::string encode_status(int grpc_code, std::string_view message);

}  // namespace otl
