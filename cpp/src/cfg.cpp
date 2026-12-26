#include "cfg.hpp"

#include <charconv>
#include <cstdlib>

#include "config.hpp"

namespace otl::cfg {

Scalar typed(const yaml::Node* n) {
  Scalar out;
  if (n == nullptr || n->kind != yaml::Node::Scalar) return out;
  out.kind = Scalar::Str;
  out.s = n->value;
  if (n->quoted) return out;
  const std::string& v = n->value;
  if (v == "true" || v == "false") {
    out.kind = Scalar::Bool;
    out.b = v == "true";
    return out;
  }
  int64_t i;
  if (auto r = std::from_chars(v.data(), v.data() + v.size(), i); r.ec == std::errc() && r.ptr == v.data() + v.size() && !v.empty()) {
    out.kind = Scalar::Int;
    out.i = i;
    return out;
  }
  char* end = nullptr;
  const double d = std::strtod(v.c_str(), &end);
  if (!v.empty() && end == v.c_str() + v.size() && v.find_first_of("0123456789") != std::string::npos) {
    out.kind = Scalar::Double;
    out.d = d;
  }
  return out;
}

Section::Section(const yaml::Node* n, std::string where) : n_(n), where_(std::move(where)) {}

std::string Section::value() const { return n_ != nullptr && n_->is_scalar() ? n_->value : ""; }

void Section::fail(const std::string& msg) const { throw Error(where_ + ": " + msg); }

const Section& Section::allow(std::initializer_list<const char*> keys) const {
  if (n_ == nullptr || n_->kind == yaml::Node::Null) return *this;
  if (!n_->is_map()) fail("expected a mapping");
  std::string bad;
  for (const auto& [k, v] : n_->map) {
    bool ok = false;
    for (const char* a : keys)
      if (k == a) ok = true;
    if (!ok) bad += (bad.empty() ? "" : ", ") + k;
  }
  if (!bad.empty()) fail("invalid keys: " + bad);
  return *this;
}

const yaml::Node* Section::node(const char* key) const {
  if (key == nullptr) return n_;
  if (n_ == nullptr || !n_->is_map()) return nullptr;
  const yaml::Node* c = n_->get(key);
  return c != nullptr && c->kind == yaml::Node::Null ? nullptr : c;
}

bool Section::has(const char* key) const { return node(key) != nullptr; }

std::string Section::str(const char* key, const std::string& def) const {
  const yaml::Node* c = node(key);
  if (c == nullptr) return def;
  if (!c->is_scalar()) fail(std::string(key) + ": expected a value");
  return c->value;
}

int64_t Section::num(const char* key, int64_t def) const {
  const yaml::Node* c = node(key);
  if (c == nullptr) return def;
  const Scalar s = typed(c);
  if (s.kind == Scalar::Int) return s.i;
  if (s.kind == Scalar::Double) return static_cast<int64_t>(s.d);
  int64_t v;
  if (auto r = std::from_chars(c->value.data(), c->value.data() + c->value.size(), v); r.ec == std::errc() && r.ptr == c->value.data() + c->value.size())
    return v;
  fail(std::string(key) + ": expected a number, got '" + c->value + "'");
}

double Section::dbl(const char* key, double def) const {
  const yaml::Node* c = node(key);
  if (c == nullptr) return def;
  char* end = nullptr;
  const double d = std::strtod(c->value.c_str(), &end);
  if (c->value.empty() || end != c->value.c_str() + c->value.size()) fail(std::string(key) + ": expected a number, got '" + c->value + "'");
  return d;
}

bool Section::boolean(const char* key, bool def) const {
  const yaml::Node* c = node(key);
  if (c == nullptr) return def;
  if (c->value == "true") return true;
  if (c->value == "false") return false;
  fail(std::string(key) + ": expected true or false");
}

int64_t Section::duration_ns(const char* key, int64_t def_ns) const {
  const yaml::Node* c = node(key);
  if (c == nullptr) return def_ns;
  int64_t ns;
  if (!parse_duration_ns(c->value, ns)) fail(std::string(key) + ": invalid duration '" + c->value + "'");
  return ns;
}

int64_t Section::duration_ms(const char* key, int64_t def_ms) const {
  return duration_ns(key, def_ms * 1000000) / 1000000;
}

std::vector<std::string> Section::list(const char* key) const {
  std::vector<std::string> out;
  const yaml::Node* c = node(key);
  if (c == nullptr) return out;
  if (c->is_scalar()) {
    out.push_back(c->value);
    return out;
  }
  if (!c->is_seq()) fail(std::string(key) + ": expected a list");
  for (const yaml::Node& x : c->seq) {
    if (!x.is_scalar()) fail(std::string(key) + ": expected a list of values");
    out.push_back(x.value);
  }
  return out;
}

Section Section::sub(const char* key) const { return Section(node(key), where_ + "::" + key); }

std::vector<Section> Section::seq(const char* key) const {
  std::vector<Section> out;
  const yaml::Node* c = node(key);
  if (c == nullptr) return out;
  if (!c->is_seq()) fail(std::string(key) + ": expected a list");
  for (size_t i = 0; i < c->seq.size(); ++i) out.emplace_back(&c->seq[i], where_ + "::" + key + "[" + std::to_string(i) + "]");
  return out;
}

std::vector<std::pair<std::string, Section>> Section::entries() const {
  std::vector<std::pair<std::string, Section>> out;
  if (n_ == nullptr || !n_->is_map()) return out;
  for (const auto& [k, v] : n_->map) out.emplace_back(k, Section(&v, where_ + "::" + k));
  return out;
}

}  // namespace otl::cfg
