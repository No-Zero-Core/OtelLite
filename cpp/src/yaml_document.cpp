// Use libyaml for syntax beyond the lightweight config reader. Emit a bounded flow
// document so the two hosts can retain their own provider and scalar resolution.
#include "yaml.hpp"

#include <algorithm>
#include <stdexcept>
#include <unordered_set>

#ifdef OTL_HAVE_LIBYAML
#include <yaml.h>
#endif

namespace otl::yaml {
#ifdef OTL_HAVE_LIBYAML
namespace {
class Document {
 public:
  Document() {
    if (!yaml_parser_initialize(&parser_)) throw std::bad_alloc();
  }
  ~Document() {
    if (loaded_) yaml_document_delete(&doc_);
    yaml_parser_delete(&parser_);
  }

  std::string read(std::string_view text) {
    yaml_parser_set_input_string(&parser_, reinterpret_cast<const unsigned char*>(text.data()), text.size());
    if (!yaml_parser_load(&parser_, &doc_)) syntax_error();
    loaded_ = true;
    if (!yaml_document_get_root_node(&doc_)) return "{}";
    yaml_document_t extra;
    if (!yaml_parser_load(&parser_, &extra)) syntax_error();
    bool multiple = yaml_document_get_root_node(&extra) != nullptr;
    yaml_document_delete(&extra);
    if (multiple) throw std::runtime_error("expected a single YAML document per file");
    emit(1);
    return std::move(out_);
  }

 private:
  using Seen = std::unordered_set<std::string>;
  [[noreturn]] void syntax_error() {
    throw std::runtime_error("line " + std::to_string(parser_.problem_mark.line + 1) + ": " +
                             (parser_.problem ? parser_.problem : "invalid YAML"));
  }
  static std::string scalar(const yaml_node_t& node) {
    if (node.type != YAML_SCALAR_NODE) throw std::runtime_error("expected scalar YAML key");
    return {reinterpret_cast<const char*>(node.data.scalar.value), node.data.scalar.length};
  }
  void quote(std::string_view value) {
    out_ += '"';
    for (char c : value) {
      if (c == '\n') out_ += "\\n";
      else if (c == '\r') out_ += "\\r";
      else if (c == '\t') out_ += "\\t";
      else if (c == '\0') throw std::runtime_error("NUL in YAML value");
      else {
        if (c == '"' || c == '\\') out_ += '\\';
        out_ += c;
      }
    }
    out_ += '"';
  }
  yaml_node_t& get(int id) {
    if (++visits_ > 200000 || out_.size() > (16u << 20)) throw std::runtime_error("expanded YAML is too large");
    return *yaml_document_get_node(&doc_, id);
  }
  void enter(int id) {
    if (stack_.size() >= 64 || !stack_.insert(id).second) throw std::runtime_error("recursive alias or excessive YAML depth");
  }
  void mapping(const yaml_node_t& node, Seen& written) {
    if (node.type != YAML_MAPPING_NODE) throw std::runtime_error("expected mapping after YAML merge key");
    int merge = 0;
    Seen local;
    for (auto p = node.data.mapping.pairs.start; p != node.data.mapping.pairs.top; ++p) {
      auto& name = get(p->key);
      auto key = scalar(name);
      if (!local.insert(key).second) throw std::runtime_error("duplicate key '" + key + "'");
      if (key == "<<" && name.data.scalar.style == YAML_PLAIN_SCALAR_STYLE) {
        merge = p->value;
        continue;
      }
      if (!written.insert(key).second) continue;
      if (written.size() > 1) out_ += ", ";
      quote(key);
      out_ += ": ";
      emit(p->value);
    }
    if (!merge) return;
    enter(merge);
    auto& src = get(merge);
    if (src.type == YAML_SEQUENCE_NODE) {
      for (auto it = src.data.sequence.items.start; it != src.data.sequence.items.top; ++it) {
        enter(*it);
        mapping(get(*it), written);
        stack_.erase(*it);
      }
    } else mapping(src, written);
    stack_.erase(merge);
  }
  void emit(int id) {
    enter(id);
    auto& node = get(id);
    if (node.type == YAML_MAPPING_NODE) {
      out_ += '{';
      Seen seen;
      mapping(node, seen);
      out_ += '}';
    } else if (node.type == YAML_SEQUENCE_NODE) {
      out_ += '[';
      for (auto item = node.data.sequence.items.start; item != node.data.sequence.items.top; ++item) {
        if (item != node.data.sequence.items.start) out_ += ", ";
        emit(*item);
      }
      out_ += ']';
    } else {
      auto v = scalar(node);
      bool plain = node.data.scalar.style == YAML_PLAIN_SCALAR_STYLE;
      if (plain && (v.empty() || v == "~" || v == "null")) out_ += "null";
      else if (plain && (v == "true" || v == "false" || v.find_first_not_of("0123456789+-.eE") == std::string::npos)) out_ += v;
      else quote(v);
    }
    stack_.erase(id);
  }

  yaml_parser_t parser_{};
  yaml_document_t doc_{};
  bool loaded_ = false;
  size_t visits_ = 0;
  std::unordered_set<int> stack_;
  std::string out_;
};
}  // namespace
#endif

bool normalize(std::string_view text, std::string& out, std::string* err) {
#ifdef OTL_HAVE_LIBYAML
  try {
    out = Document().read(text);
    return true;
  } catch (const std::exception& e) {
    if (err) *err = e.what();
    return false;
  }
#else
  if (err) *err = "build with libyaml to enable block scalars, anchors and aliases";
  return false;
#endif
}
}  // namespace otl::yaml
