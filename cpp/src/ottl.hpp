#pragma once

// OTTL (the OpenTelemetry Transformation Language), the subset the filter, transform, tail-sampling
// and routing components use:
//   conditions   attributes["http.method"] == "GET" and not IsMatch(name, "^health")
//   statements   set(attributes["env"], "prod") where resource.attributes["region"] == "eu"
// Contexts: resource, scope (instrumentation_scope), span, spanevent, metric, datapoint, log.
// Paths may carry their context ("span.name", "resource.attributes[...]") or rely on the context the
// statement runs in ("name"). Literals: strings, ints, floats, true/false, nil, lists, enums
// (SPAN_KIND_SERVER, STATUS_CODE_ERROR, SEVERITY_NUMBER_WARN, METRIC_DATA_TYPE_SUM, ...).
// Converters: IsMatch, Concat, Len, Int, Double, String, ToLowerCase, ToUpperCase, Substring,
// HasPrefix, HasSuffix, Split, IsString, IsInt, IsDouble, IsBool, IsMap, IsList, TraceID, SpanID.
// Editors: set, delete_key, delete_matching_keys, keep_keys, keep_matching_keys, replace_pattern,
// replace_all_patterns, replace_match, replace_all_matches, truncate_all, limit, merge_maps.

#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "pdata.hpp"

namespace otl::ottl {

enum class Ctx { Resource, Scope, Span, SpanEvent, Metric, DataPoint, Log, Profile };
bool ctx_from_name(std::string_view name, Ctx& out);

// What a statement or condition runs against. Higher-level contexts are always set; lower ones
// only when the evaluation is at that level.
struct Env {
  pd::Msg* resource = nullptr;
  pd::Msg* scope = nullptr;
  pd::Msg* span = nullptr;
  pd::Msg* event = nullptr;
  pd::Msg* metric = nullptr;
  pd::Msg* datapoint = nullptr;
  uint32_t metric_data = 0;
  pd::Msg* log = nullptr;
  pd::Msg* profile = nullptr;
  std::string error;  // set by a failed evaluation
};

struct Node;  // an expression

class Condition {
 public:
  Condition();
  ~Condition();
  Condition(Condition&&) noexcept;
  Condition& operator=(Condition&&) noexcept;
  // Parses a boolean expression for the given context. False (with err) on a syntax error.
  bool parse(std::string_view text, Ctx ctx, std::string& err);
  bool eval(Env& env) const;  // false (and env.error set) on a runtime error
  bool valid() const { return root_ != nullptr; }
  // Recognize exact AST shapes for wire processing. Other expressions use eval().
  bool string_equals(Ctx ctx, std::string_view field, std::string& text, std::string* key = nullptr) const;
  bool integer_below(Ctx ctx, std::string_view field, int64_t& threshold) const;

 private:
  std::unique_ptr<Node> root_;
};

class Statement {
 public:
  Statement();
  ~Statement();
  Statement(Statement&&) noexcept;
  Statement& operator=(Statement&&) noexcept;
  bool parse(std::string_view text, Ctx ctx, std::string& err);
  // Runs the editor if the where-clause (if any) holds. False (env.error set) on a runtime error.
  bool run(Env& env) const;
  bool attribute_copy(Ctx ctx, std::string& target, std::string& source) const;
  Ctx context() const { return ctx_; }

 private:
  std::string editor_;
  std::vector<std::unique_ptr<Node>> args_;
  std::unique_ptr<Node> where_;
  Ctx ctx_ = Ctx::Span;
};

// The context a statement written in the flat style ("set(span.name, ...)") runs in: the deepest
// context any of its paths names. False if no path names one.
bool infer_context(std::string_view statement, Ctx& out);

}  // namespace otl::ottl
