#pragma once

// Reading component settings from YAML, strictly: every key a component does not declare is an
// error naming it (as the Go Collector refuses unknown keys), so a setting can never be silently
// ignored. Errors are thrown as cfg::Error and reported by the config loader.

#include <cstdint>
#include <initializer_list>
#include <stdexcept>
#include <string>
#include <vector>

#include "yaml.hpp"

namespace otl::cfg {

struct Error : std::runtime_error {
  using std::runtime_error::runtime_error;
};

// A typed YAML scalar: unquoted true/false, integers and floats are typed, everything else is text.
struct Scalar {
  enum Kind { Null, Str, Bool, Int, Double } kind = Null;
  std::string s;
  bool b = false;
  int64_t i = 0;
  double d = 0;
};
Scalar typed(const yaml::Node* n);

class Section {
 public:
  Section() = default;
  Section(const yaml::Node* n, std::string where);

  // Declares the keys this section may hold; throws for any other key present.
  const Section& allow(std::initializer_list<const char*> keys) const;
  bool has(const char* key) const;
  bool empty() const { return n_ == nullptr || n_->kind == yaml::Node::Null || (n_->is_map() && n_->map.empty()); }
  std::string str(const char* key, const std::string& def = "") const;
  int64_t num(const char* key, int64_t def) const;
  double dbl(const char* key, double def) const;
  bool boolean(const char* key, bool def) const;
  int64_t duration_ms(const char* key, int64_t def_ms) const;  // Go durations ("5s", "1m30s")
  int64_t duration_ns(const char* key, int64_t def_ns) const;
  std::vector<std::string> list(const char* key) const;  // a sequence of scalars (or one scalar)
  Section sub(const char* key) const;
  std::vector<Section> seq(const char* key) const;  // a sequence of mappings
  std::vector<std::pair<std::string, Section>> entries() const;  // a mapping's entries
  const yaml::Node* node(const char* key = nullptr) const;
  std::string value() const;  // this node as a scalar ("" if it is not one)
  [[noreturn]] void fail(const std::string& msg) const;
  const std::string& where() const { return where_; }

 private:
  const yaml::Node* n_ = nullptr;
  std::string where_;
};

}  // namespace otl::cfg
