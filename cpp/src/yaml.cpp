#include "yaml.hpp"

#include <cstdio>
#include <cstdlib>

namespace otl::yaml {
namespace {

struct Line {
  int number;
  int indent;
  std::string text;  // without indentation, comments or trailing spaces
};

std::string_view trim(std::string_view s) {
  while (!s.empty() && (s.front() == ' ' || s.front() == '\t')) s.remove_prefix(1);
  while (!s.empty() && (s.back() == ' ' || s.back() == '\t' || s.back() == '\r')) s.remove_suffix(1);
  return s;
}

// Removes a trailing comment: a '#' at the start or after whitespace, outside quotes.
std::string_view strip_comment(std::string_view s) {
  char quote = 0;
  for (size_t i = 0; i < s.size(); ++i) {
    const char c = s[i];
    if (quote) {
      if (c == quote) quote = 0;
      else if (c == '\\' && quote == '"') ++i;
    } else if (c == '"' || c == '\'') {
      quote = c;
    } else if (c == '#' && (i == 0 || s[i - 1] == ' ' || s[i - 1] == '\t')) {
      return s.substr(0, i);
    }
  }
  return s;
}

bool fail(std::string* err, int line, const std::string& what) {
  if (err) *err = "line " + std::to_string(line) + ": " + what;
  return false;
}

std::string unquote(std::string_view s) {
  s = trim(s);
  if (s.size() >= 2 && s.front() == '\'' && s.back() == '\'') {
    std::string out;
    for (size_t i = 1; i + 1 < s.size(); ++i) {
      out.push_back(s[i]);
      if (s[i] == '\'' && s[i + 1] == '\'') ++i;  // '' is an escaped quote
    }
    return out;
  }
  if (s.size() >= 2 && s.front() == '"' && s.back() == '"') {
    std::string out;
    for (size_t i = 1; i + 1 < s.size(); ++i) {
      if (s[i] == '\\' && i + 2 < s.size()) {
        const char e = s[++i];
        out.push_back(e == 'n' ? '\n' : e == 't' ? '\t' : e == 'r' ? '\r' : e == '0' ? '\0' : e);
      } else {
        out.push_back(s[i]);
      }
    }
    return out;
  }
  return std::string(s);
}

// Position of the ':' that separates a key from its value (outside quotes, followed by space or end).
size_t key_colon(std::string_view s) {
  char quote = 0;
  int depth = 0;
  for (size_t i = 0; i < s.size(); ++i) {
    const char c = s[i];
    if (quote) {
      if (c == quote) quote = 0;
      else if (c == 92 && quote == 34) ++i;
    } else if (c == '"' || c == '\'') {
      quote = c;
    } else if (c == '[' || c == '{') {
      ++depth;
    } else if (c == ']' || c == '}') {
      --depth;
    } else if (c == ':' && depth == 0 && (i + 1 == s.size() || s[i + 1] == ' ')) {
      return i;
    }
  }
  return std::string_view::npos;
}

// Splits a flow collection's contents at top-level commas.
std::vector<std::string_view> split_flow(std::string_view s) {
  std::vector<std::string_view> parts;
  char quote = 0;
  int depth = 0;
  size_t start = 0;
  for (size_t i = 0; i < s.size(); ++i) {
    const char c = s[i];
    if (quote) {
      if (c == quote) quote = 0;
      else if (c == 92 && quote == 34) ++i;
    } else if (c == '"' || c == '\'') {
      quote = c;
    } else if (c == '[' || c == '{') {
      ++depth;
    } else if (c == ']' || c == '}') {
      --depth;
    } else if (c == ',' && depth == 0) {
      parts.push_back(trim(s.substr(start, i - start)));
      start = i + 1;
    }
  }
  const std::string_view last = trim(s.substr(start));
  if (!last.empty()) parts.push_back(last);
  return parts;
}

bool parse_value(std::string_view v, int line, Node& out, std::string* err, bool expand = true) {
  v = trim(v);
  out.line = line;
  if (v.empty() || v == "~" || v == "null") {
    out.kind = Node::Null;
    return true;
  }
  if (v.front() == '[') {
    if (v.back() != ']') return fail(err, line, "unterminated flow sequence");
    out.kind = Node::Seq;
    for (std::string_view part : split_flow(v.substr(1, v.size() - 2))) {
      Node item;
      if (!parse_value(part, line, item, err, expand)) return false;
      out.seq.push_back(std::move(item));
    }
    return true;
  }
  if (v.front() == '{') {
    if (v.back() != '}') return fail(err, line, "unterminated flow mapping");
    out.kind = Node::Map;
    for (std::string_view part : split_flow(v.substr(1, v.size() - 2))) {
      const size_t c = key_colon(part);
      if (c == std::string_view::npos) return fail(err, line, "expected key: value in flow mapping");
      Node item;
      if (!parse_value(part.substr(c + 1), line, item, err, expand)) return false;
      auto key = unquote(part.substr(0, c));
      if (out.get(key)) return fail(err, line, "duplicate key '" + key + "'");
      out.map.emplace_back(std::move(key), std::move(item));
    }
    return true;
  }
  if (v == "|" || v == ">" || v.substr(0, 1) == "&" || v.substr(0, 1) == "*")
    return fail(err, line, "unexpected YAML indicator");
  const std::string raw = unquote(v);
  if (!expand) {
    out.kind = Node::Scalar;
    out.quoted = v.front() == 34 || v.front() == 39;
    out.value = raw;
    return true;
  }
  // A whole value that is one ${scheme:...} reference to another config source becomes the YAML it
  // resolves to.
  if (raw.size() > 3 && raw.rfind("${", 0) == 0 && raw.back() == '}' && raw.find('}') == raw.size() - 1) {
    const std::string_view ref = std::string_view(raw).substr(2, raw.size() - 3);
    const size_t colon = ref.find(':');
    const std::string_view scheme = colon == std::string_view::npos ? std::string_view() : ref.substr(0, colon);
    if (scheme == "file" || scheme == "yaml" || scheme == "http" || scheme == "https") {
      std::string text, e;
      if (!resolve_uri(scheme, ref.substr(colon + 1), text, &e)) return fail(err, line, e);
      Node parsed;
      std::string perr;
      if (parse(text, parsed, &perr) && (parsed.is_map() || parsed.is_seq())) {
        out = std::move(parsed);
        out.line = line;
        return true;
      }
      out.kind = Node::Scalar;
      out.value = std::string(trim(text));
      return true;
    }
  }
  out.kind = Node::Scalar;
  out.quoted = v.size() >= 2 && (v.front() == '"' || v.front() == '\'');
  std::string e;
  out.value = expand_env(raw);
  if (raw.find("${file:") != std::string::npos || raw.find("${http") != std::string::npos ||
      raw.find("${yaml:") != std::string::npos) {
    // Inline references to other sources: substitute their text.
    std::string res;
    for (size_t i = 0; i < out.value.size(); ++i) {
      if (out.value.compare(i, 2, "${") == 0) {
        const size_t close = out.value.find('}', i + 2);
        const std::string ref = close == std::string::npos ? "" : out.value.substr(i + 2, close - i - 2);
        const size_t colon = ref.find(':');
        if (colon != std::string::npos) {
          std::string text;
          if (!resolve_uri(std::string_view(ref).substr(0, colon), std::string_view(ref).substr(colon + 1), text, &e))
            return fail(err, line, e);
          res += std::string(trim(text));
          i = close;
          continue;
        }
      }
      res.push_back(out.value[i]);
    }
    out.value = res;
  }
  return true;
}

class Parser {
 public:
  explicit Parser(std::vector<Line> lines) : lines_(std::move(lines)) {}

  bool block(size_t& i, int indent, Node& out, std::string* err) {
    if (i >= lines_.size()) return true;
    out.line = lines_[i].number;
    const bool is_seq = lines_[i].text == "-" || lines_[i].text.rfind("- ", 0) == 0;
    out.kind = is_seq ? Node::Seq : Node::Map;
    while (i < lines_.size() && lines_[i].indent == indent) {
      const Line& l = lines_[i];
      if (is_seq) {
        if (!(l.text == "-" || l.text.rfind("- ", 0) == 0)) return fail(err, l.number, "expected '- ' sequence item");
        std::string rest(trim(std::string_view(l.text).substr(1)));
        Node item;
        if (rest.empty()) {
          ++i;
          if (i < lines_.size() && lines_[i].indent > indent && !block(i, lines_[i].indent, item, err)) return false;
        } else if (key_colon(rest) != std::string_view::npos && rest.front() != '[' && rest.front() != '{') {
          // "- key: value": a mapping whose first entry shares the dash's line.
          lines_[i].indent = indent + 2;
          lines_[i].text = rest;
          if (!block(i, indent + 2, item, err)) return false;
        } else {
          if (!parse_value(rest, l.number, item, err)) return false;
          ++i;
        }
        out.seq.push_back(std::move(item));
        continue;
      }
      const size_t c = key_colon(l.text);
      if (c == std::string_view::npos) return fail(err, l.number, "expected 'key: value'");
      std::string key = unquote(std::string_view(l.text).substr(0, c));
      const std::string_view rest = trim(std::string_view(l.text).substr(c + 1));
      for (const auto& kv : out.map)
        if (kv.first == key) return fail(err, l.number, "duplicate key '" + key + "'");
      Node value;
      const int line = l.number;
      ++i;
      if (rest.empty()) {
        value.line = line;
        // A sequence may sit at the same indentation as its key.
        if (i < lines_.size() && (lines_[i].indent > indent ||
                                  (lines_[i].indent == indent && (lines_[i].text == "-" || lines_[i].text.rfind("- ", 0) == 0)))) {
          if (!block(i, lines_[i].indent, value, err)) return false;
        }
      } else if (!parse_value(rest, line, value, err)) {
        return false;
      }
      out.map.emplace_back(std::move(key), std::move(value));
    }
    if (i < lines_.size() && lines_[i].indent > indent) return fail(err, lines_[i].number, "unexpected indentation");
    return true;
  }

 private:
  std::vector<Line> lines_;
};

}  // namespace

bool parse_literal(std::string_view flow, Node& out, std::string* err) {
  return parse_value(flow, 0, out, err, false);
}

const Node* Node::get(std::string_view key) const {
  for (const auto& kv : map)
    if (kv.first == key) return &kv.second;
  return nullptr;
}

std::string expand_env(std::string_view s) {
  std::string out;
  for (size_t i = 0; i < s.size(); ++i) {
    if (s[i] == '$' && i + 1 < s.size() && s[i + 1] == '$') {
      out.push_back('$');
      ++i;
      continue;
    }
    if (s[i] == '$' && i + 1 < s.size() && s[i + 1] == '{') {
      const size_t close = s.find('}', i + 2);
      if (close != std::string_view::npos) {
        std::string_view ref = s.substr(i + 2, close - i - 2);
        if (ref.substr(0, 4) == "env:") ref.remove_prefix(4);
        else if (ref.find(':') != std::string_view::npos && ref.find(":-") != ref.find(':')) {  // another provider
          out.append(s.substr(i, close - i + 1));
          i = close;
          continue;
        }
        std::string_view def;
        const size_t d = ref.find(":-");
        if (d != std::string_view::npos) {
          def = ref.substr(d + 2);
          ref = ref.substr(0, d);
        }
        const char* v = std::getenv(std::string(ref).c_str());
        out += (v != nullptr && *v != '\0') ? std::string(v) : std::string(def);
        i = close;
        continue;
      }
    }
    out.push_back(s[i]);
  }
  return out;
}

bool parse(std::string_view text, Node& out, std::string* err) {
  std::vector<Line> lines;
  const auto document = text;
  int number = 0;
  while (!text.empty()) {
    const size_t nl = text.find('\n');
    std::string_view raw = text.substr(0, nl);
    text = nl == std::string_view::npos ? std::string_view() : text.substr(nl + 1);
    ++number;
    int indent = 0;
    while (static_cast<size_t>(indent) < raw.size() && raw[static_cast<size_t>(indent)] == ' ') ++indent;
    if (static_cast<size_t>(indent) < raw.size() && raw[static_cast<size_t>(indent)] == '\t')
      return fail(err, number, "tabs are not allowed for indentation");
    const std::string_view body = trim(strip_comment(raw.substr(static_cast<size_t>(indent))));
    if (body.empty() || body == "---") continue;
    // A block scalar, anchor or alias can occur in a mapping or a sequence.
    auto value = body;
    if (value.starts_with("- ")) value = trim(value.substr(2));
    if (auto colon = key_colon(value); colon != std::string_view::npos) value = trim(value.substr(colon + 1));
    if ((!value.empty() && std::string_view("|>&*").find(value.front()) != std::string_view::npos) ||
        body.find(" *") != std::string_view::npos || body.find(" &") != std::string_view::npos ||
        body.find("[*") != std::string_view::npos) {
      std::string flow;
      out = Node{};
      return normalize(document, flow, err) && parse_value(flow, 1, out, err);
    }
    lines.push_back({number, indent, std::string(body)});
  }
  out = Node{};
  if (lines.empty()) {
    out.kind = Node::Map;
    return true;
  }
  if (lines.size() == 1 && (lines[0].text.front() == '{' || lines[0].text.front() == '['))
    return parse_value(lines[0].text, lines[0].number, out, err);
  Parser p(lines);
  size_t i = 0;
  if (!p.block(i, lines[0].indent, out, err)) return false;
  if (i < lines.size()) return fail(err, lines[i].number, "unexpected content (check the indentation)");
  return true;
}

namespace {
UriFetcher g_fetcher = nullptr;
}

void set_uri_fetcher(UriFetcher f) { g_fetcher = f; }

bool resolve_uri(std::string_view scheme, std::string_view value, std::string& out, std::string* err) {
  if (scheme == "env") {
    const char* v = std::getenv(std::string(value).c_str());
    out = v != nullptr ? v : "";
    return true;
  }
  if (scheme == "file") {
    std::FILE* f = std::fopen(std::string(value).c_str(), "rb");
    if (f == nullptr) {
      if (err) *err = "cannot read " + std::string(value);
      return false;
    }
    out.clear();
    char buf[8192];
    size_t n;
    while ((n = std::fread(buf, 1, sizeof buf, f)) > 0) out.append(buf, n);
    std::fclose(f);
    return true;
  }
  if (scheme == "yaml") {  // "a::b::c: value" -> nested YAML text
    size_t split = std::string_view::npos;
    for (size_t k = 0; k < value.size(); ++k) {
      if (value[k] != ':') continue;
      if (k + 1 < value.size() && value[k + 1] == ':') {
        ++k;
        continue;
      }
      split = k;
      break;
    }
    if (split == std::string_view::npos) {
      if (err) *err = "yaml: expected path::to::key: value";
      return false;
    }
    const std::string_view path = trim(value.substr(0, split));
    std::string indent;
    out.clear();
    size_t start = 0;
    while (true) {
      const size_t sep = path.find("::", start);
      out += indent + std::string(path.substr(start, sep == std::string_view::npos ? std::string_view::npos : sep - start)) + ":";
      if (sep == std::string_view::npos) break;
      out += "\n";
      indent += "  ";
      start = sep + 2;
    }
    out += " " + std::string(trim(value.substr(split + 1))) + "\n";
    return true;
  }
  if (scheme == "http" || scheme == "https") {
    std::string e;
    if (g_fetcher == nullptr || !g_fetcher(std::string(scheme) + ":" + std::string(value), out, e)) {
      if (err) *err = "fetching " + std::string(scheme) + ":" + std::string(value) + ": " + (e.empty() ? "not available" : e);
      return false;
    }
    return true;
  }
  if (err) *err = "unsupported config source '" + std::string(scheme) + "' (env, file, yaml, http, https)";
  return false;
}

void merge(Node& dst, const Node& src) {
  if (dst.is_map() && src.is_map()) {
    for (const auto& [k, v] : src.map) {
      bool found = false;
      for (auto& [dk, dv] : dst.map)
        if (dk == k) {
          merge(dv, v);
          found = true;
          break;
        }
      if (!found) dst.map.emplace_back(k, v);
    }
    return;
  }
  dst = src;
}

Node& at_path(Node& root, std::string_view path) {
  Node* cur = &root;
  size_t start = 0;
  while (true) {
    const size_t sep = path.find("::", start);
    const std::string key(path.substr(start, sep == std::string_view::npos ? std::string_view::npos : sep - start));
    if (!cur->is_map()) {
      cur->kind = Node::Map;
      cur->map.clear();
      cur->value.clear();
    }
    Node* next = nullptr;
    for (auto& [k, v] : cur->map)
      if (k == key) next = &v;
    if (next == nullptr) {
      cur->map.emplace_back(key, Node{});
      next = &cur->map.back().second;
    }
    cur = next;
    if (sep == std::string_view::npos) return *cur;
    start = sep + 2;
  }
}

bool parse_path_assignment(std::string_view s, Node& out, std::string* err) {
  // The path ends at the first '=' or at the first ':' that is not part of "::".
  size_t split = std::string_view::npos;
  for (size_t i = 0; i < s.size(); ++i) {
    if (s[i] == '=') {
      split = i;
      break;
    }
    if (s[i] == ':') {
      if (i + 1 < s.size() && s[i + 1] == ':') {
        ++i;
        continue;
      }
      split = i;
      break;
    }
  }
  if (split == std::string_view::npos || split == 0) {
    if (err) *err = "expected path::to::key=value, got '" + std::string(s) + "'";
    return false;
  }
  const std::string_view path = trim(s.substr(0, split));
  Node value;
  if (!parse_value(s.substr(split + 1), 0, value, err)) return false;
  out.kind = Node::Map;
  at_path(out, path) = std::move(value);
  return true;
}

}  // namespace otl::yaml
