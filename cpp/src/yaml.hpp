#pragma once

// A YAML subset parser, enough for OpenTelemetry Collector configuration files: block mappings
// and sequences (by indentation), flow sequences [a, b] and maps {a: b}, quoted and plain scalars,
// comments, and environment substitution in scalars (${env:NAME}, ${env:NAME:-default}, ${NAME}).

#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace otl::yaml {

struct Node {
  enum Kind { Null, Scalar, Map, Seq } kind = Null;
  std::string value;                                 // Scalar
  bool quoted = false;                               // Scalar written in quotes (always a string)
  std::vector<std::pair<std::string, Node>> map;     // Map, in file order
  std::vector<Node> seq;                             // Seq
  int line = 0;

  const Node* get(std::string_view key) const;
  bool is_map() const { return kind == Map; }
  bool is_seq() const { return kind == Seq; }
  bool is_scalar() const { return kind == Scalar; }
};

// Resolve block scalars, anchors and merge keys into an equivalent flow document.
bool normalize(std::string_view text, std::string& out, std::string* err);

// Read a flow value that has already had provider substitutions applied.
bool parse_literal(std::string_view flow, Node& out, std::string* err);

// Parses `text` into `out`. Errors name the line.
bool parse(std::string_view text, Node& out, std::string* err);

// Expands ${env:NAME}, ${env:NAME:-default} and ${NAME}; "$$" is a literal "$".
std::string expand_env(std::string_view s);

// Config providers in ${scheme:value} references, as in the Go Collector's confmap: env, file,
// yaml, http and https. A scalar that is nothing but one reference is replaced by the parsed YAML
// it resolves to (so `processors: ${file:processors.yaml}` works); references inside a longer
// string are replaced by their text. The resolver fetches http(s) URIs; it is set by the config
// loader. Errors (an unknown scheme, a missing file) fail the parse.
using UriFetcher = bool (*)(const std::string& uri, std::string& out, std::string& err);
void set_uri_fetcher(UriFetcher f);
bool resolve_uri(std::string_view scheme, std::string_view value, std::string& out, std::string* err);

// Deep merge (later configuration wins): maps merge key by key, anything else is replaced.
void merge(Node& dst, const Node& src);
// "a::b::c" -> the node at that path, created as needed (Go's --set and yaml: provider syntax).
Node& at_path(Node& root, std::string_view path);
// "a::b::c: value" or "a::b::c=value" -> a nested mapping.
bool parse_path_assignment(std::string_view s, Node& out, std::string* err);

}  // namespace otl::yaml
