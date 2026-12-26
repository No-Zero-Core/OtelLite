#pragma once

#include <chrono>
#include <cstdint>
#include <string>
#include <string_view>

namespace otl {

inline int64_t mono_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch())
      .count();
}
inline int64_t wall_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::system_clock::now().time_since_epoch())
      .count();
}

struct Url {
  std::string host;
  int port = 80;
  std::string base_path;  // without trailing slash, e.g. "" or "/otlp"
  bool tls = false;       // https://
};

// Accepts "http://host[:port][/path]" and "https://host[:port][/path]".
bool parse_url(std::string_view s, Url& out, std::string* err);
// Accepts "host:port", "[v6addr]:port" and ":port" (which means all interfaces).
bool split_host_port(std::string_view s, std::string& host, int& port);

bool iequals(std::string_view a, std::string_view b);
std::string_view trim(std::string_view s);

// Returns freed heap pages the allocator is caching to the OS (macOS: malloc_zone_pressure_relief;
// glibc: malloc_trim). Buffers allocated on one thread and freed on another (batches go from workers
// to exporters) otherwise leave per-CPU caches holding the high-water mark long after a burst.
void release_free_memory();

void logf(const char* level, const char* fmt, ...) __attribute__((format(printf, 2, 3)));
// service.telemetry.logs: the least severe level logged (debug, info, warn, error) and the encoding
// (console: tab-separated, as the Go Collector's console encoder; json: one object per line).
void set_log_level(const std::string& level);
void set_log_json(bool json);

}  // namespace otl
