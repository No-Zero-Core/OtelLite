#pragma once

// gRPC over HTTP/2, as used by OTLP/gRPC: unary Export calls, one length-prefixed message each way.

#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "otlp.hpp"

namespace otl {

struct GrpcRequest {
  std::string_view path, content_type, encoding;  // encoding: the grpc-encoding header
  bool compressed = false;                        // the message's compressed flag
  const uint8_t* message = nullptr;
  size_t message_size = 0;
  std::string_view peer_ip{};
  int listener = 0;  // index of the server address the call arrived on
  const std::vector<std::pair<std::string, std::string>>* headers = nullptr;  // request metadata
};

struct GrpcResponse {
  int status = 0;        // gRPC status code
  std::string message;   // grpc-message (for errors)
  std::string payload;   // serialized response message (empty Export*ServiceResponse = full success)
  void reset() {
    status = 0;
    message.clear();
    payload.clear();
  }
};

using GrpcHandler = std::function<void(int worker, const GrpcRequest&, GrpcResponse&)>;

namespace grpc {

constexpr int kOk = 0, kCancelled = 1, kUnknown = 2, kInvalidArgument = 3, kDeadlineExceeded = 4, kNotFound = 5,
              kPermissionDenied = 7, kResourceExhausted = 8, kAborted = 10, kOutOfRange = 11, kUnimplemented = 12,
              kInternal = 13, kUnavailable = 14, kDataLoss = 15, kUnauthenticated = 16;

// "/opentelemetry.proto.collector.trace.v1.TraceService/Export" and the metrics/logs equivalents.
const char* export_path(Signal s);
bool signal_from_export_path(std::string_view path, Signal& out);

// Retryable per the OTLP spec (RESOURCE_EXHAUSTED counted as retryable: it is how servers throttle).
inline bool retryable(int status) {
  return status < 0 || status == kCancelled || status == kDeadlineExceeded || status == kResourceExhausted ||
         status == kAborted || status == kOutOfRange || status == kUnavailable || status == kDataLoss;
}

// grpc-message uses percent-encoding for bytes outside printable ASCII (and '%').
std::string percent_encode(std::string_view s);
std::string percent_decode(std::string_view s);

}  // namespace grpc
}  // namespace otl
