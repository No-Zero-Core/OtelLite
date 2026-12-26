#pragma once

// OTLP/JSON (the protobuf JSON mapping with OTLP's exceptions: trace and span ids are hex strings,
// enums are integers) transcoded to and from the protobuf encoding, so the rest of the collector
// only ever handles protobuf. Behaves like the Go Collector's pdata:
// - field names in lowerCamelCase or the original snake_case; unknown fields are skipped
// - 64-bit integers as JSON numbers or decimal strings; enums as integers or their names
// - doubles as numbers or "NaN" / "Infinity" / "-Infinity"; bytes as base64
// - output uses lowerCamelCase, 64-bit integers as strings and enums as integers

#include <cstddef>
#include <cstdint>
#include <string>

#include "bytebuf.hpp"
#include "otlp.hpp"

namespace otl {

// An Export{Trace,Metrics,Logs}ServiceRequest in JSON -> protobuf. Output over max_out bytes fails.
bool json_to_proto(Signal s, const uint8_t* json, size_t n, size_t max_out, ByteBuf& out, std::string* err);
bool json_response_to_proto(Signal s, std::string_view json, ByteBuf& out);
// The protobuf encoding of an Export*ServiceRequest (a request, or a batch of them) -> JSON.
bool proto_to_json(Signal s, const uint8_t* pb, size_t n, ByteBuf& out, std::string* err);

// {"code":N,"message":"..."}: a google.rpc.Status for JSON error responses.
std::string json_status(int grpc_code, std::string_view message);

}  // namespace otl
