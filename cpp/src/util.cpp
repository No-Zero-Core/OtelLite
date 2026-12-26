#include "util.hpp"

#include <cstdarg>
#include <cstdio>
#include <ctime>
#include <algorithm>
#include <atomic>
#include <cstring>
#include <string>

#if defined(__APPLE__)
#include <malloc/malloc.h>
#elif defined(__GLIBC__)
#include <malloc.h>
#endif

namespace otl {

bool split_host_port(std::string_view s, std::string& host, int& port) {
  size_t colon;
  if (!s.empty() && s[0] == '[') {
    const size_t rb = s.find(']');
    if (rb == std::string_view::npos || rb + 1 >= s.size() || s[rb + 1] != ':') return false;
    host = std::string(s.substr(1, rb - 1));
    colon = rb + 1;
  } else {
    colon = s.rfind(':');
    if (colon == std::string_view::npos) return false;
    host = std::string(s.substr(0, colon));
  }
  const std::string_view ps = s.substr(colon + 1);
  if (ps.empty()) return false;
  int p = 0;
  for (char c : ps) {
    if (c < '0' || c > '9') return false;
    p = p * 10 + (c - '0');
    if (p > 65535) return false;
  }
  port = p;
  if (host.empty()) host = "0.0.0.0";
  return true;
}

bool parse_url(std::string_view s, Url& out, std::string* err) {
  constexpr std::string_view kHttp = "http://", kHttps = "https://";
  if (s.substr(0, kHttps.size()) == kHttps) {
    out.tls = true;
    s.remove_prefix(kHttps.size());
  } else if (s.substr(0, kHttp.size()) == kHttp) {
    out.tls = false;
    s.remove_prefix(kHttp.size());
  } else {
    if (err) *err = "endpoint must start with http:// or https://";
    return false;
  }
  const size_t slash = s.find('/');
  const std::string_view hp = s.substr(0, slash);
  std::string_view path = slash == std::string_view::npos ? std::string_view() : s.substr(slash);
  while (!path.empty() && path.back() == '/') path.remove_suffix(1);
  if (hp.empty()) {
    if (err) *err = "endpoint has no host";
    return false;
  }
  const bool bracketed = hp.front() == '[';
  const bool has_port = bracketed ? hp.find("]:") != std::string_view::npos : hp.find(':') != std::string_view::npos;
  if (has_port) {
    if (!split_host_port(hp, out.host, out.port)) {
      if (err) *err = "invalid host:port in endpoint";
      return false;
    }
  } else {
    out.host = std::string(bracketed ? hp.substr(1, hp.size() - 2) : hp);
    out.port = out.tls ? 443 : 80;
  }
  out.base_path = std::string(path);
  return true;
}

bool iequals(std::string_view a, std::string_view b) {
  if (a.size() != b.size()) return false;
  for (size_t i = 0; i < a.size(); ++i) {
    char x = a[i], y = b[i];
    if (x >= 'A' && x <= 'Z') x = static_cast<char>(x + 32);
    if (y >= 'A' && y <= 'Z') y = static_cast<char>(y + 32);
    if (x != y) return false;
  }
  return true;
}

std::string_view trim(std::string_view s) {
  while (!s.empty() && (s.front() == ' ' || s.front() == '\t')) s.remove_prefix(1);
  while (!s.empty() && (s.back() == ' ' || s.back() == '\t')) s.remove_suffix(1);
  return s;
}

void release_free_memory() {
#if defined(__APPLE__)
  malloc_zone_pressure_relief(nullptr, 0);
#elif defined(__GLIBC__)
  malloc_trim(0);
#endif
}

namespace {
std::atomic<int> g_log_level{1};  // 0 debug, 1 info, 2 warn, 3 error
std::atomic<bool> g_log_json{false};
int level_rank(const char* l) {
  if (std::strcmp(l, "debug") == 0) return 0;
  if (std::strcmp(l, "warn") == 0) return 2;
  if (std::strcmp(l, "error") == 0) return 3;
  return 1;
}
}  // namespace

void set_log_level(const std::string& level) { g_log_level = level_rank(level.c_str()); }
void set_log_json(bool json) { g_log_json = json; }

void logf(const char* level, const char* fmt, ...) {
  if (level_rank(level) < g_log_level.load(std::memory_order_relaxed)) return;
  char msg[1024];
  va_list ap;
  va_start(ap, fmt);
  vsnprintf(msg, sizeof msg, fmt, ap);
  va_end(ap);
  const auto now = std::chrono::system_clock::now();
  const std::time_t t = std::chrono::system_clock::to_time_t(now);
  const int ms = static_cast<int>(
      std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()).count() % 1000);
  std::tm tm{};
  gmtime_r(&t, &tm);
  char ts[40];
  snprintf(ts, sizeof ts, "%04d-%02d-%02dT%02d:%02d:%02d.%03dZ", tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday, tm.tm_hour,
           tm.tm_min, tm.tm_sec, ms);
  char line[1400];
  int n;
  if (g_log_json.load(std::memory_order_relaxed)) {
    std::string esc;
    for (const char* p = msg; *p; ++p) {
      if (*p == '"' || *p == '\\') esc.push_back('\\');
      if (static_cast<unsigned char>(*p) < 0x20) continue;
      esc.push_back(*p);
    }
    n = snprintf(line, sizeof line, "{\"level\":\"%s\",\"ts\":\"%s\",\"msg\":\"%s\"}\n", level, ts, esc.c_str());
  } else {
    n = snprintf(line, sizeof line, "%s\t%s\t%s\n", ts, level, msg);
  }
  fwrite(line, 1, n > 0 ? std::min(static_cast<size_t>(n), sizeof line - 1) : 0, stderr);
}

}  // namespace otl
