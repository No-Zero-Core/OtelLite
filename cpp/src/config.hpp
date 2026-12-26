#pragma once

// Parse and validate a collector component graph before starting any listeners.

#include <string>
#include <vector>

#include "collector.hpp"

namespace otl {

struct ConfigResult {
  bool ok = false;
  std::string error;
  std::vector<std::string> warnings;  // ignored settings
};

ConfigResult load_config_text(const std::string& yaml_text, CollectorConfig& out);
ConfigResult load_configs(const std::vector<std::string>& files, const std::vector<std::string>& overrides,
                          CollectorConfig& out);
ConfigResult load_config_file(const std::string& path, CollectorConfig& out);

// Go-style durations: "200ms", "5s", "1m30s", "1h", "0". Returns false if malformed.
bool parse_duration_ns(const std::string& s, int64_t& out);

}  // namespace otl
