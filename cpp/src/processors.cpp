#include "processors.hpp"

#include <unistd.h>
#include <sys/utsname.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <map>
#include <mutex>
#include <regex>
#include <shared_mutex>
#include <thread>
#include <unordered_map>

#include "ottl.hpp"
#include "proto.hpp"
#include "util.hpp"

namespace otl {

// ---- hashing --------------------------------------------------------------------------------------------

std::string sha1_hex(std::string_view data) {
  uint32_t h[5] = {0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0};
  std::string msg(data);
  const uint64_t bits = static_cast<uint64_t>(data.size()) * 8;
  msg.push_back(static_cast<char>(0x80));
  while (msg.size() % 64 != 56) msg.push_back(0);
  for (int i = 7; i >= 0; --i) msg.push_back(static_cast<char>(bits >> (8 * i)));
  auto rol = [](uint32_t x, int n) { return (x << n) | (x >> (32 - n)); };
  for (size_t off = 0; off < msg.size(); off += 64) {
    uint32_t w[80];
    for (int i = 0; i < 16; ++i)
      w[i] = static_cast<uint32_t>(static_cast<uint8_t>(msg[off + 4 * i])) << 24 | static_cast<uint32_t>(static_cast<uint8_t>(msg[off + 4 * i + 1])) << 16 |
             static_cast<uint32_t>(static_cast<uint8_t>(msg[off + 4 * i + 2])) << 8 | static_cast<uint8_t>(msg[off + 4 * i + 3]);
    for (int i = 16; i < 80; ++i) w[i] = rol(w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16], 1);
    uint32_t a = h[0], b = h[1], c = h[2], d = h[3], e = h[4];
    for (int i = 0; i < 80; ++i) {
      uint32_t f, k;
      if (i < 20) f = (b & c) | (~b & d), k = 0x5A827999;
      else if (i < 40) f = b ^ c ^ d, k = 0x6ED9EBA1;
      else if (i < 60) f = (b & c) | (b & d) | (c & d), k = 0x8F1BBCDC;
      else f = b ^ c ^ d, k = 0xCA62C1D6;
      const uint32_t t = rol(a, 5) + f + e + k + w[i];
      e = d;
      d = c;
      c = rol(b, 30);
      b = a;
      a = t;
    }
    h[0] += a, h[1] += b, h[2] += c, h[3] += d, h[4] += e;
  }
  std::string raw;
  for (uint32_t x : h)
    for (int i = 3; i >= 0; --i) raw.push_back(static_cast<char>(x >> (8 * i)));
  return pd::hex(raw);
}

uint32_t fnv1a32(std::string_view data, uint32_t seed) {
  uint32_t h = 2166136261u;
  for (int i = 0; i < 4; ++i) {  // seed bytes first, as the Go sampler does
    h ^= (seed >> (8 * i)) & 0xFF;
    h *= 16777619u;
  }
  for (unsigned char c : data) {
    h ^= c;
    h *= 16777619u;
  }
  return h;
}

// Combine independent record operations into one traversal. Only unconditional
// string writes and predicates that do not read modified attributes qualify.
// Resource processors still run normally on the decoded wrappers.
struct RecordPlan {
  explicit RecordPlan(Signal s) : signal(s) {}
  Signal signal;
  std::vector<Processor*> resources;
  std::vector<std::pair<std::string, std::string>> writes;
  std::vector<std::string> drop_spans, drop_events;
  int64_t minimum_severity = INT64_MIN;
  std::function<bool(std::string_view)> sample;
  std::string suffix;

  void write(const std::string& key, std::string value) {
    for (auto& [k, v] : writes) {
      if (k == key) {
        v = std::move(value);
        return;
      }
    }
    writes.emplace_back(key, std::move(value));
  }

  bool remove_event(const pb::Field& event) const {
    std::string_view name;
    pb::Field f;
    for (auto* p = event.data; p < event.end && pb::next_field(p, event.end, f);)
      if (f.number == 2) name = pb::payload(f);
    return std::find(drop_events.begin(), drop_events.end(), name) != drop_events.end();
  }

  bool edit(std::string& item, bool& keep) const {
    const bool trace = signal == Signal::Traces;
    const auto* start = reinterpret_cast<const uint8_t*>(item.data());
    const auto* end = start + item.size();
    const auto* p = start;
    bool sampled = !sample || sample({});
    bool drop = false;
    int32_t severity = 0;
    pb::Field f;
    size_t removed = 0;
    while (p < end) {
      if (!pb::next_field(p, end, f)) return false;
      if (f.number == (trace ? 9u : 6u) && !writes.empty()) {
        std::string_view key;
        pb::Field val;
        if (!pb::key_value(f, key, val)) return false;
        // Updating an existing key must preserve position and duplicate-key semantics.
        for (const auto& w : writes) if (key == w.first) return false;
      } else if (f.number == (trace ? 1u : 9u) && sample) {
        sampled = sample(pb::payload(f));
      } else if (trace && f.number == 5) {
        drop = std::find(drop_spans.begin(), drop_spans.end(), pb::payload(f)) != drop_spans.end();
      } else if (!trace && f.number == 2) {
        severity = static_cast<int32_t>(f.value);
      } else if (trace && f.number == 11 && !drop_events.empty() && remove_event(f)) {
        removed += f.size();
        continue;
      }
      if (removed) std::memmove(item.data() + (f.begin - start) - removed, f.begin, f.size());
    }
    keep = sampled && !drop && severity >= minimum_severity;
    if (keep) {
      item.resize(item.size() - removed);
      item.append(suffix);
    }
    return true;
  }

  template <typename Remove>
  static void compact(std::vector<pd::Value>& fields, Remove remove) {
    size_t kept = 0;
    for (size_t i = 0; i < fields.size(); ++i) {
      if (remove(fields[i])) continue;
      if (i != kept) fields[kept] = std::move(fields[i]);
      ++kept;
    }
    fields.resize(kept);
  }

  bool operator()(const uint8_t* data, size_t size, const Metadata* meta, std::string& output, int64_t& filtered) const {
    pd::Msg req;
    if (!pd::decode_envelope(signal, data, size, req, std::min<size_t>(suffix.size(), 256))) return false;
    int64_t dropped = 0;
    bool ok = true;
    pd::for_each_resource(req, signal, [&](pd::Msg& entry, pd::Msg&) {
      compact(entry.f, [&](pd::Value& scope) {
        if (scope.num != 2 || !scope.m || !ok) return false;
        scope.m->sub(1);  // match for_each_item's default instrumentation scope
        compact(scope.m->f, [&](pd::Value& v) {
          if (v.num != 2 || !ok) return false;
          bool keep = true;
          ok = edit(v.s, keep);
          if (!keep) ++dropped;
          return !keep;
        });
        return scope.m->count(2) == 0;
      });
      return entry.count(2) != 0;
    });
    // No processor with external state runs before the fallback decision.
    if (!ok) return false;
    filtered = dropped;
    for (auto* proc : resources)
      if (!proc->process(signal, req, meta)) return true;
    if (req.count(1)) pd::encode(req, output);
    return true;
  }
};

RecordProcessor compile_records(Signal signal, const std::vector<std::unique_ptr<Processor>>& stages) {
  if (signal != Signal::Traces && signal != Signal::Logs) return {};
  RecordPlan plan(signal);
  for (const auto& stage : stages) {
    if (stage->resource_only()) plan.resources.push_back(stage.get());
    else if (!stage->compile(plan)) return {};
  }
  if (plan.resources.size() == stages.size()) return {};
  pd::Msg additions(signal == Signal::Traces ? &om::Span : &om::LogRecord);
  for (const auto& [key, value] : plan.writes)
    pd::any_set_str(pd::attrs_of(&additions).upsert(key), value);
  plan.suffix = pd::encode(additions);
  return plan;
}

namespace {

thread_local const Metadata* t_meta = nullptr;

// ---- typed values from YAML -----------------------------------------------------------------------------

void set_any_from_yaml(pd::Msg& any, const yaml::Node* n) {
  const cfg::Scalar s = cfg::typed(n);
  switch (s.kind) {
    case cfg::Scalar::Bool: pd::any_set_bool(any, s.b); return;
    case cfg::Scalar::Int: pd::any_set_int(any, s.i); return;
    case cfg::Scalar::Double: pd::any_set_double(any, s.d); return;
    default: pd::any_set_str(any, s.s); return;
  }
}

// ---- include/exclude matching (the attributes, filter and resource processors' legacy form) ----------

struct Matcher {
  bool active = false;
  bool regexp = false;
  std::vector<std::string> services, span_names, span_kinds, log_bodies, severity_texts, metric_names;
  std::vector<std::regex> services_re, span_names_re, log_bodies_re, severity_texts_re, metric_names_re;
  std::vector<std::pair<std::string, pd::Msg>> attributes, resources;
  std::vector<std::pair<std::string, std::regex>> attributes_re, resources_re;
  std::vector<std::pair<std::string, std::string>> libraries;
  int severity_min = -1;
  bool severity_match_undefined = false;

  static Matcher parse(const cfg::Section& s, const char* what) {
    Matcher m;
    if (s.empty()) return m;
    s.allow({"match_type", "services", "span_names", "span_kinds", "log_bodies", "log_severity_texts", "log_severity_number",
             "metric_names", "attributes", "resources", "libraries", "regexp", "record_attributes", "resource_attributes"});
    m.active = true;
    const std::string mt = s.str("match_type", "strict");
    if (mt != "strict" && mt != "regexp") s.fail(std::string(what) + ": match_type must be strict or regexp");
    m.regexp = mt == "regexp";
    m.services = s.list("services");
    m.span_names = s.list("span_names");
    m.span_kinds = s.list("span_kinds");
    m.log_bodies = s.list("log_bodies");
    m.severity_texts = s.list("log_severity_texts");
    m.metric_names = s.list("metric_names");
    auto compile = [&](const std::vector<std::string>& in, std::vector<std::regex>& out) {
      for (const std::string& p : in) {
        try {
          out.emplace_back(p);
        } catch (const std::regex_error&) {
          s.fail("invalid regular expression '" + p + "'");
        }
      }
    };
    if (m.regexp) {
      compile(m.services, m.services_re);
      compile(m.span_names, m.span_names_re);
      compile(m.log_bodies, m.log_bodies_re);
      compile(m.severity_texts, m.severity_texts_re);
      compile(m.metric_names, m.metric_names_re);
    }
    auto kvs = [&](const char* key, std::vector<std::pair<std::string, pd::Msg>>& out,
                   std::vector<std::pair<std::string, std::regex>>& out_re) {
      for (const cfg::Section& e : s.seq(key)) {
        e.allow({"key", "value"});
        const std::string k = e.str("key");
        if (k.empty()) e.fail("key is required");
        pd::Msg v(&om::AnyValue);
        if (e.has("value")) set_any_from_yaml(v, e.node("value"));
        if (m.regexp && e.has("value")) {
          try {
            out_re.emplace_back(k, std::regex(e.str("value")));
          } catch (const std::regex_error&) {
            e.fail("invalid regular expression");
          }
        }
        out.emplace_back(k, std::move(v));
      }
    };
    kvs("attributes", m.attributes, m.attributes_re);
    kvs("record_attributes", m.attributes, m.attributes_re);
    kvs("resources", m.resources, m.resources_re);
    kvs("resource_attributes", m.resources, m.resources_re);
    for (const cfg::Section& e : s.seq("libraries")) {
      e.allow({"name", "version"});
      m.libraries.emplace_back(e.str("name"), e.str("version"));
    }
    if (s.has("log_severity_number")) {
      const cfg::Section sn = s.sub("log_severity_number");
      sn.allow({"min", "match_undefined"});
      const std::string min = sn.str("min", "");
      int v = -1;
      for (int i = 0; i < om::kSeverity.count; ++i) {
        std::string short_name = std::string(om::kSeverity.names[i]).substr(16);  // after SEVERITY_NUMBER_
        if (min == om::kSeverity.names[i] || min == short_name || min == std::to_string(i)) v = i;
        for (char& c : short_name) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
        if (min == short_name) v = i;
      }
      if (v < 0) sn.fail("unknown severity '" + min + "'");
      m.severity_min = v;
      m.severity_match_undefined = sn.boolean("match_undefined", false);
    }
    return m;
  }

  bool text_match(const std::vector<std::string>& plain, const std::vector<std::regex>& res, std::string_view v) const {
    if (plain.empty()) return true;
    if (regexp) {
      for (const std::regex& r : res)
        if (std::regex_search(std::string(v), r)) return true;
      return false;
    }
    return std::find(plain.begin(), plain.end(), v) != plain.end();
  }

  bool attrs_match(pd::Attrs a, const std::vector<std::pair<std::string, pd::Msg>>& want,
                   const std::vector<std::pair<std::string, std::regex>>& want_re) const {
    for (size_t i = 0; i < want.size(); ++i) {
      pd::Msg* v = a ? a.find(want[i].first) : nullptr;
      if (v == nullptr) return false;
      if (pd::any_type(want[i].second) == pd::AnyType::Empty) continue;  // key only
      if (regexp) {
        bool ok = false;
        for (const auto& [k, r] : want_re)
          if (k == want[i].first && std::regex_search(pd::any_string(*v), r)) ok = true;
        if (!ok) return false;
      } else if (pd::any_string(*v) != pd::any_string(want[i].second)) {
        return false;
      }
    }
    return true;
  }

  bool matches(const pd::ItemRef& r) const {
    if (!active) return true;
    if (!services.empty()) {
      pd::Msg* svc = pd::attrs_of(r.resource).find("service.name");
      if (!text_match(services, services_re, svc != nullptr ? pd::any_string(*svc) : "")) return false;
    }
    if (r.signal == Signal::Traces && r.item != nullptr) {
      if (!text_match(span_names, span_names_re, r.item->str(5))) return false;
      if (!span_kinds.empty()) {
        const uint64_t k = r.item->u(6);
        bool ok = false;
        for (const std::string& n : span_kinds)
          if (n == om::kSpanKind.names[std::min<uint64_t>(k, 5)] || n == std::to_string(k)) ok = true;
        if (!ok) return false;
      }
    }
    if (r.signal == Signal::Logs && r.item != nullptr) {
      if (!log_bodies.empty()) {
        const pd::Msg* body = r.item->msg(5);
        if (!text_match(log_bodies, log_bodies_re, body != nullptr ? pd::any_string(*body) : "")) return false;
      }
      if (!text_match(severity_texts, severity_texts_re, r.item->str(3))) return false;
      if (severity_min >= 0) {
        const int sev = static_cast<int>(r.item->u(2));
        if (sev == 0 ? !severity_match_undefined : sev < severity_min) return false;
      }
    }
    if (r.signal == Signal::Metrics && r.metric != nullptr && !text_match(metric_names, metric_names_re, r.metric->str(1)))
      return false;
    if (!attributes.empty() && !attrs_match(pd::attrs_of(r.item), attributes, attributes_re)) return false;
    if (!resources.empty() && !attrs_match(pd::attrs_of(r.resource), resources, resources_re)) return false;
    if (!libraries.empty()) {
      bool ok = false;
      for (const auto& [name, ver] : libraries)
        if (r.scope->str(1) == name && (ver.empty() || r.scope->str(2) == ver)) ok = true;
      if (!ok) return false;
    }
    return true;
  }
};

// ---- attribute actions (attributes and resource processors) --------------------------------------------

struct Action {
  enum Kind { Insert, Update, Upsert, Delete, Hash, Extract, Convert } kind = Upsert;
  std::string key, from_attribute, from_context, converted_type;
  pd::Msg value{&om::AnyValue};
  bool has_value = false;
  std::unique_ptr<std::regex> pattern, key_pattern;
  std::vector<std::string> group_names;
};

std::vector<std::string> named_groups(const std::string& pattern) {
  std::vector<std::string> names;
  for (size_t i = pattern.find("(?P<"); i != std::string::npos; i = pattern.find("(?P<", i + 1)) {
    const size_t e = pattern.find('>', i);
    if (e != std::string::npos) names.push_back(pattern.substr(i + 4, e - i - 4));
  }
  return names;
}

std::vector<Action> parse_actions(const cfg::Section& s) {
  std::vector<Action> out;
  for (const cfg::Section& a : s.seq("actions")) {
    a.allow({"key", "action", "value", "from_attribute", "from_context", "pattern", "converted_type", "regex"});
    Action act;
    act.key = a.str("key");
    const std::string kind = a.str("action");
    static const std::pair<const char*, Action::Kind> kKinds[] = {{"insert", Action::Insert}, {"update", Action::Update},
                                                                  {"upsert", Action::Upsert}, {"delete", Action::Delete},
                                                                  {"hash", Action::Hash},     {"extract", Action::Extract},
                                                                  {"convert", Action::Convert}};
    bool found = false;
    for (const auto& [n, k] : kKinds)
      if (kind == n) act.kind = k, found = true;
    if (!found) a.fail("action must be insert, update, upsert, delete, hash, extract or convert");
    act.from_attribute = a.str("from_attribute");
    act.from_context = a.str("from_context");
    act.converted_type = a.str("converted_type");
    if (a.has("value")) {
      set_any_from_yaml(act.value, a.node("value"));
      act.has_value = true;
    }
    if (a.has("pattern")) {
      const std::string p = a.str("pattern");
      act.group_names = named_groups(p);
      std::string ecma = p;  // Go named groups (?P<name>...) -> plain groups
      for (size_t i = ecma.find("(?P<"); i != std::string::npos; i = ecma.find("(?P<")) {
        const size_t e = ecma.find('>', i);
        ecma.erase(i + 1, e - i);
      }
      try {
        if (act.kind == Action::Extract) act.pattern = std::make_unique<std::regex>(ecma);
        else act.key_pattern = std::make_unique<std::regex>(ecma);
      } catch (const std::regex_error&) {
        a.fail("invalid pattern '" + p + "'");
      }
    }
    if (act.key.empty() && !act.key_pattern) a.fail("key is required");
    const bool needs_source = act.kind == Action::Insert || act.kind == Action::Update || act.kind == Action::Upsert;
    if (needs_source && !act.has_value && act.from_attribute.empty() && act.from_context.empty())
      a.fail(kind + " needs one of value, from_attribute or from_context");
    if (act.kind == Action::Extract && !act.pattern) a.fail("extract needs a pattern");
    if (act.kind == Action::Convert && act.converted_type != "int" && act.converted_type != "double" && act.converted_type != "string")
      a.fail("convert needs converted_type int, double or string");
    out.push_back(std::move(act));
  }
  if (out.empty()) s.fail("at least one action is required");
  return out;
}

const std::string* metadata_value(const std::string& key) {
  if (t_meta == nullptr) return nullptr;
  std::string k = key;
  if (k.rfind("metadata.", 0) == 0) k = k.substr(9);
  for (char& c : k) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  for (const auto& [n, v] : *t_meta)
    if (n == k) return &v;
  return nullptr;
}

void apply_actions(const std::vector<Action>& actions, pd::Attrs attrs) {
  if (!attrs) return;
  for (const Action& a : actions) {
    auto targets = [&]() {
      std::vector<std::string> keys;
      if (a.key_pattern) {
        attrs.for_each([&](std::string_view k, pd::Msg&) {
          if (std::regex_search(std::string(k), *a.key_pattern)) keys.emplace_back(k);
        });
      } else {
        keys.push_back(a.key);
      }
      return keys;
    };
    switch (a.kind) {
      case Action::Insert:
      case Action::Update:
      case Action::Upsert: {
        pd::Msg src(&om::AnyValue);
        if (a.has_value) {
          src = a.value;
        } else if (!a.from_attribute.empty()) {
          pd::Msg* f = attrs.find(a.from_attribute);
          if (f == nullptr) break;
          src = *f;
        } else if (const std::string* mv = metadata_value(a.from_context)) {
          pd::any_set_str(src, *mv);
        } else {
          break;
        }
        if (a.kind == Action::Insert && attrs.find(a.key)) break;
        if (a.kind == Action::Update && !attrs.find(a.key)) break;
        attrs.upsert(a.key) = std::move(src);
        break;
      }
      case Action::Delete:
        for (const std::string& k : targets()) attrs.remove(k);
        break;
      case Action::Hash:
        for (const std::string& k : targets())
          if (pd::Msg* v = attrs.find(k)) pd::any_set_str(*v, sha1_hex(pd::any_string(*v)));
        break;
      case Action::Extract: {
        pd::Msg* v = attrs.find(a.key);
        if (v == nullptr || pd::any_type(*v) != pd::AnyType::Str) break;
        std::smatch m;
        const std::string text(v->str(1));
        if (!std::regex_search(text, m, *a.pattern)) break;
        for (size_t g = 0; g < a.group_names.size() && g + 1 < m.size(); ++g) pd::any_set_str(attrs.upsert(a.group_names[g]), m[g + 1].str());
        break;
      }
      case Action::Convert:
        for (const std::string& k : targets()) {
          pd::Msg* v = attrs.find(k);
          if (v == nullptr) continue;
          if (a.converted_type == "string") {
            pd::any_set_str(*v, pd::any_string(*v));
          } else if (a.converted_type == "int") {
            int64_t i;
            if (pd::any_int(*v, i)) pd::any_set_int(*v, i);
          } else {
            double d;
            if (pd::any_double(*v, d)) pd::any_set_double(*v, d);
          }
        }
        break;
    }
  }
}

class AttributesProcessor : public Processor {
 public:
  bool resource_only() const override { return resource_; }

  bool compile(RecordPlan& plan) const override {
    if (include_.active || exclude_.active) return false;
    for (const auto& a : actions_) {
      if (a.kind != Action::Upsert || !a.has_value || pd::any_type(a.value) != pd::AnyType::Str) return false;
      plan.write(a.key, std::string(a.value.str(1)));
    }
    return true;
  }

  static std::unique_ptr<Processor> make_attributes(const cfg::Section& s) {
    s.allow({"actions", "include", "exclude"});
    auto p = std::unique_ptr<AttributesProcessor>(new AttributesProcessor());
    p->actions_ = parse_actions(s);
    p->include_ = Matcher::parse(s.sub("include"), "include");
    p->exclude_ = Matcher::parse(s.sub("exclude"), "exclude");
    return p;
  }
  static std::unique_ptr<Processor> make_resource(const cfg::Section& s) {
    s.allow({"attributes"});
    auto p = std::unique_ptr<AttributesProcessor>(new AttributesProcessor());
    p->resource_ = true;
    // resource processor: `attributes:` is the list of actions
    yaml::Node wrap;
    wrap.kind = yaml::Node::Map;
    if (const yaml::Node* a = s.node("attributes")) wrap.map.emplace_back("actions", *a);
    p->wrapped_ = std::make_unique<yaml::Node>(std::move(wrap));
    p->actions_ = parse_actions(cfg::Section(p->wrapped_.get(), s.where()));
    return p;
  }

  bool process(Signal s, pd::Msg& req, const Metadata* meta) override {
    t_meta = meta;
    if (resource_) {
      pd::for_each_resource(req, s, [&](pd::Msg&, pd::Msg& res) {
        apply_actions(actions_, pd::attrs_of(&res));
        return true;
      });
    } else {
      pd::for_each_item(req, s, [&](pd::ItemRef& r) {
        if (r.item != nullptr && include_.matches(r) && !(exclude_.active && exclude_.matches(r)))
          apply_actions(actions_, pd::attrs_of(r.item));
        return true;
      });
    }
    t_meta = nullptr;
    return true;
  }

 private:
  AttributesProcessor() = default;
  bool resource_ = false;
  std::vector<Action> actions_;
  Matcher include_, exclude_;
  std::unique_ptr<yaml::Node> wrapped_;
};

// ---- filter -------------------------------------------------------------------------------------------

enum class ErrorMode { Ignore, Propagate, Silent };

ErrorMode parse_error_mode(const cfg::Section& s) {
  const std::string m = s.str("error_mode", "propagate");
  if (m == "ignore") return ErrorMode::Ignore;
  if (m == "silent") return ErrorMode::Silent;
  if (m == "propagate") return ErrorMode::Propagate;
  s.fail("error_mode must be ignore, silent or propagate");
}

std::vector<ottl::Condition> parse_conditions(const cfg::Section& s, const char* key, ottl::Ctx ctx) {
  std::vector<ottl::Condition> out;
  for (const std::string& text : s.list(key)) {
    ottl::Condition c;
    std::string err;
    if (!c.parse(text, ctx, err)) s.fail(std::string(key) + ": " + err + " in '" + text + "'");
    out.push_back(std::move(c));
  }
  return out;
}

void report(ErrorMode mode, const std::string& where, const std::string& err) {
  if (mode == ErrorMode::Silent) return;
  static std::atomic<int64_t> last{0};
  const int64_t now = mono_ns();
  int64_t l = last.load();
  if (now - l > 1000000000 && last.compare_exchange_strong(l, now)) logf("warn", "%s: %s", where.c_str(), err.c_str());
}

void fill_env(ottl::Env& env, const pd::ItemRef& r) {
  env.resource = r.resource;
  env.scope = r.scope;
  env.span = r.signal == Signal::Traces ? r.item : nullptr;
  env.log = r.signal == Signal::Logs ? r.item : nullptr;
  env.metric = r.metric;
  env.datapoint = r.signal == Signal::Metrics ? r.item : nullptr;
  env.metric_data = r.metric_data;
  env.profile = r.signal == Signal::Profiles ? r.item : nullptr;
}

class FilterProcessor : public Processor {
 public:
  bool compile(RecordPlan& plan) const override {
    const int i = plan.signal == Signal::Traces ? 0 : 2;
    if (include_[i].active || exclude_[i].active) return false;
    if (plan.signal == Signal::Traces) {
      for (const auto& c : span_) {
        auto& name = plan.drop_spans.emplace_back();
        if (!c.string_equals(ottl::Ctx::Span, "name", name) || name.empty()) return false;
      }
      for (const auto& c : event_)
        if (!c.string_equals(ottl::Ctx::SpanEvent, "name", plan.drop_events.emplace_back())) return false;
    } else {
      for (const auto& c : log_) {
        int64_t threshold;
        if (!c.integer_below(ottl::Ctx::Log, "severity_number", threshold)) return false;
        plan.minimum_severity = std::max(plan.minimum_severity, threshold);
      }
    }
    return true;
  }

  explicit FilterProcessor(const cfg::Section& s) : where_(s.where()) {
    s.allow({"error_mode", "traces", "metrics", "logs", "profiles", "spans"});
    mode_ = parse_error_mode(s);
    if (s.has("traces")) {
      const cfg::Section t = s.sub("traces");
      t.allow({"span", "spanevent"});
      span_ = parse_conditions(t, "span", ottl::Ctx::Span);
      event_ = parse_conditions(t, "spanevent", ottl::Ctx::SpanEvent);
    }
    if (s.has("metrics")) {
      const cfg::Section m = s.sub("metrics");
      m.allow({"metric", "datapoint", "include", "exclude"});
      metric_ = parse_conditions(m, "metric", ottl::Ctx::Metric);
      datapoint_ = parse_conditions(m, "datapoint", ottl::Ctx::DataPoint);
      include_[1] = Matcher::parse(m.sub("include"), "include");
      exclude_[1] = Matcher::parse(m.sub("exclude"), "exclude");
    }
    if (s.has("logs")) {
      const cfg::Section l = s.sub("logs");
      l.allow({"log_record", "include", "exclude"});
      log_ = parse_conditions(l, "log_record", ottl::Ctx::Log);
      include_[2] = Matcher::parse(l.sub("include"), "include");
      exclude_[2] = Matcher::parse(l.sub("exclude"), "exclude");
    }
    if (s.has("profiles")) {
      const cfg::Section p = s.sub("profiles");
      p.allow({"profile"});
      profile_ = parse_conditions(p, "profile", ottl::Ctx::Profile);
    }
    if (s.has("spans")) {  // legacy form
      const cfg::Section sp = s.sub("spans");
      sp.allow({"include", "exclude"});
      include_[0] = Matcher::parse(sp.sub("include"), "include");
      exclude_[0] = Matcher::parse(sp.sub("exclude"), "exclude");
    }
  }

  bool any(const std::vector<ottl::Condition>& conds, ottl::Env& env, bool& failed) {
    for (const ottl::Condition& c : conds) {
      const bool r = c.eval(env);
      if (!env.error.empty()) {
        report(mode_, where_, env.error);
        if (mode_ == ErrorMode::Propagate) failed = true;
        continue;
      }
      if (r) return true;
    }
    return false;
  }

  bool process(Signal s, pd::Msg& req, const Metadata*) override {
    bool failed = false;
    const int si = s == Signal::Traces ? 0 : s == Signal::Metrics ? 1 : s == Signal::Logs ? 2 : 3;
    pd::for_each_item(req, s, [&](pd::ItemRef& r) {
      if (si < 3 && include_[si].active && !include_[si].matches(r)) return false;
      if (si < 3 && exclude_[si].active && exclude_[si].matches(r)) return false;
      ottl::Env env;
      fill_env(env, r);
      switch (s) {
        case Signal::Traces: {
          if (r.item == nullptr) return true;
          if (!event_.empty()) {  // drop matching events, keep the span
            std::erase_if(r.item->f, [&](const pd::Value& v) {
              if (v.num != 11 || !v.m) return false;
              env.event = v.m.get();
              return any(event_, env, failed);
            });
            env.event = nullptr;
          }
          return !any(span_, env, failed);
        }
        case Signal::Metrics: {
          if (!metric_.empty()) {
            env.datapoint = nullptr;
            if (any(metric_, env, failed)) return false;
            env.datapoint = r.item;
          }
          return r.item == nullptr || !any(datapoint_, env, failed);
        }
        case Signal::Logs: return !any(log_, env, failed);
        case Signal::Profiles: return !any(profile_, env, failed);
      }
      return true;
    });
    return !failed;
  }

 private:
  std::string where_;
  ErrorMode mode_ = ErrorMode::Propagate;
  std::vector<ottl::Condition> span_, event_, metric_, datapoint_, log_, profile_;
  Matcher include_[3], exclude_[3];
};

// ---- transform ------------------------------------------------------------------------------------------

struct StatementGroup {
  ottl::Ctx ctx;
  std::vector<ottl::Condition> conditions;  // all statements run only where one of these holds
  std::vector<ottl::Statement> statements;
};

class TransformProcessor : public Processor {
 public:
  bool compile(RecordPlan& plan) const override {
    const auto ctx = plan.signal == Signal::Traces ? ottl::Ctx::Span : ottl::Ctx::Log;
    const auto& groups = groups_[static_cast<int>(plan.signal)];
    if (groups.empty()) return false;
    for (const auto& g : groups) {
      if (g.ctx != ctx || !g.conditions.empty()) return false;
      for (const auto& st : g.statements) {
        std::string dest, source;
        if (!st.attribute_copy(ctx, dest, source)) return false;
        const auto it = std::find_if(plan.writes.begin(), plan.writes.end(), [&](const auto& kv) { return kv.first == source; });
        if (it == plan.writes.end()) return false;
        plan.write(dest, it->second);
      }
    }
    return true;
  }

  explicit TransformProcessor(const cfg::Section& s) : where_(s.where()) {
    s.allow({"error_mode", "trace_statements", "metric_statements", "log_statements", "profile_statements", "flatten_data"});
    mode_ = parse_error_mode(s);
    parse_groups(s, "trace_statements", ottl::Ctx::Span, groups_[0]);
    parse_groups(s, "metric_statements", ottl::Ctx::Metric, groups_[1]);
    parse_groups(s, "log_statements", ottl::Ctx::Log, groups_[2]);
    parse_groups(s, "profile_statements", ottl::Ctx::Profile, groups_[3]);
  }

  void parse_groups(const cfg::Section& s, const char* key, ottl::Ctx default_ctx, std::vector<StatementGroup>& out) {
    const yaml::Node* n = s.node(key);
    if (n == nullptr) return;
    if (!n->is_seq()) s.fail(std::string(key) + ": expected a list");
    for (size_t i = 0; i < n->seq.size(); ++i) {
      const yaml::Node& item = n->seq[i];
      const std::string where = s.where() + "::" + key + "[" + std::to_string(i) + "]";
      std::string err;
      if (item.is_scalar()) {  // flat style: the context comes from the paths
        StatementGroup g;
        g.ctx = default_ctx;
        ottl::infer_context(item.value, g.ctx);
        ottl::Statement st;
        if (!st.parse(item.value, g.ctx, err)) throw cfg::Error(where + ": " + err + " in '" + item.value + "'");
        g.statements.push_back(std::move(st));
        out.push_back(std::move(g));
        continue;
      }
      const cfg::Section g(&item, where);
      g.allow({"context", "statements", "conditions", "error_mode"});
      StatementGroup grp;
      grp.ctx = default_ctx;
      if (g.has("context") && !ottl::ctx_from_name(g.str("context"), grp.ctx)) g.fail("unknown context '" + g.str("context") + "'");
      grp.conditions = parse_conditions(g, "conditions", grp.ctx);
      for (const std::string& text : g.list("statements")) {
        ottl::Statement st;
        if (!st.parse(text, grp.ctx, err)) g.fail(err + " in '" + text + "'");
        grp.statements.push_back(std::move(st));
      }
      out.push_back(std::move(grp));
    }
  }

  void run_group(const StatementGroup& g, ottl::Env& env, bool& failed) {
    if (!g.conditions.empty()) {
      bool any = false;
      for (const ottl::Condition& c : g.conditions) any = any || c.eval(env);
      if (!any) return;
    }
    for (const ottl::Statement& st : g.statements)
      if (!st.run(env)) {
        report(mode_, where_, env.error);
        if (mode_ == ErrorMode::Propagate) failed = true;
      }
  }

  bool process(Signal s, pd::Msg& req, const Metadata*) override {
    bool failed = false;
    const auto& groups = groups_[static_cast<int>(s)];
    for (const StatementGroup& g : groups) {
      switch (g.ctx) {
        case ottl::Ctx::Resource:
          pd::for_each_resource(req, s, [&](pd::Msg&, pd::Msg& res) {
            ottl::Env env;
            env.resource = &res;
            run_group(g, env, failed);
            return true;
          });
          break;
        case ottl::Ctx::Scope: {
          std::vector<pd::Msg*> seen;
          pd::for_each_item(req, s, [&](pd::ItemRef& r) {
            if (std::find(seen.begin(), seen.end(), r.scope) == seen.end()) {
              seen.push_back(r.scope);
              ottl::Env env;
              env.resource = r.resource;
              env.scope = r.scope;
              run_group(g, env, failed);
            }
            return true;
          });
          break;
        }
        case ottl::Ctx::Metric: {
          std::vector<pd::Msg*> seen;
          pd::for_each_item(req, s, [&](pd::ItemRef& r) {
            if (r.metric != nullptr && std::find(seen.begin(), seen.end(), r.metric) == seen.end()) {
              seen.push_back(r.metric);
              ottl::Env env;
              fill_env(env, r);
              env.datapoint = nullptr;
              run_group(g, env, failed);
            }
            return true;
          });
          break;
        }
        case ottl::Ctx::SpanEvent:
          pd::for_each_item(req, s, [&](pd::ItemRef& r) {
            ottl::Env env;
            fill_env(env, r);
            for (pd::Value& v : r.item->f)
              if (v.num == 11 && v.m) {
                env.event = v.m.get();
                run_group(g, env, failed);
              }
            return true;
          });
          break;
        default:
          pd::for_each_item(req, s, [&](pd::ItemRef& r) {
            if (r.item == nullptr) return true;
            ottl::Env env;
            fill_env(env, r);
            run_group(g, env, failed);
            return true;
          });
      }
    }
    return !failed;
  }

 private:
  std::string where_;
  ErrorMode mode_ = ErrorMode::Propagate;
  std::vector<StatementGroup> groups_[kSignalCount];
};

// ---- probabilistic sampler ----------------------------------------------------------------------------

class ProbabilisticSampler : public Processor {
 public:
  bool compile(RecordPlan& plan) const override {
    if (plan.sample || !priority_.empty() || source_ != "traceID") return false;
    plan.sample = [this](std::string_view id) { return id.empty() ? !fail_closed_ : keep(id); };
    return true;
  }

  explicit ProbabilisticSampler(const cfg::Section& s) {
    s.allow({"sampling_percentage", "hash_seed", "mode", "attribute_source", "from_attribute", "sampling_priority",
             "fail_closed", "sampling_precision"});
    pct_ = s.dbl("sampling_percentage", 0);
    if (pct_ < 0) s.fail("sampling_percentage must not be negative");
    seed_ = static_cast<uint32_t>(s.num("hash_seed", 0));
    mode_ = s.str("mode", s.has("hash_seed") ? "hash_seed" : "proportional");
    if (mode_ != "hash_seed" && mode_ != "proportional" && mode_ != "equalizing")
      s.fail("mode must be hash_seed, proportional or equalizing");
    source_ = s.str("attribute_source", "traceID");
    if (source_ != "traceID" && source_ != "record") s.fail("attribute_source must be traceID or record");
    from_attr_ = s.str("from_attribute");
    priority_ = s.str("sampling_priority");
    fail_closed_ = s.boolean("fail_closed", true);
    // OTEP 235: keep when the 56 random bits of the trace id are >= the rejection threshold.
    const double p = std::min(100.0, pct_) / 100.0;
    threshold_ = p >= 1 ? 0 : static_cast<uint64_t>((1.0 - p) * static_cast<double>(1ull << 56));
  }

  bool keep(std::string_view key) const {
    if (pct_ >= 100) return true;
    if (pct_ <= 0) return false;
    if (mode_ == "hash_seed") {
      const uint32_t h = fnv1a32(key, seed_) & 0x3FFF;  // 14 bits, as the Go sampler's precision
      return h < static_cast<uint32_t>(pct_ / 100.0 * 0x4000);
    }
    if (key.size() < 7) return !fail_closed_;
    uint64_t r = 0;
    for (size_t i = key.size() - 7; i < key.size(); ++i) r = (r << 8) | static_cast<uint8_t>(key[i]);
    return r >= threshold_;
  }

  bool process(Signal s, pd::Msg& req, const Metadata*) override {
    if (s != Signal::Traces && s != Signal::Logs) return true;
    pd::for_each_item(req, s, [&](pd::ItemRef& r) {
      if (r.item == nullptr) return true;
      pd::Attrs attrs = pd::attrs_of(r.item);
      if (!priority_.empty() && attrs) {
        if (pd::Msg* pv = attrs.find(priority_)) {
          double d = 0;
          if (pd::any_double(*pv, d)) {
            if (d <= 0) return false;
            if (s == Signal::Logs) return std::fmod(static_cast<double>(fnv1a32(pd::any_string(*pv))), 100.0) < d;
          }
        }
      }
      std::string key;
      if (s == Signal::Traces) {
        key = std::string(r.item->str(1));
      } else if (source_ == "traceID") {
        key = std::string(r.item->str(9));
      } else if (pd::Msg* v = attrs ? attrs.find(from_attr_) : nullptr) {
        key = pd::any_string(*v);
      }
      if (key.empty()) return !fail_closed_;
      return keep(key);
    });
    return true;
  }

 private:
  double pct_ = 0;
  uint32_t seed_ = 0;
  std::string mode_, source_, from_attr_, priority_;
  bool fail_closed_ = true;
  uint64_t threshold_ = 0;
};

// ---- tail sampling ------------------------------------------------------------------------------------

struct TraceSummary {
  int64_t min_start = INT64_MAX, max_end = 0;
  uint64_t spans = 0;
  std::vector<pd::Msg*> span_ptrs;  // valid while evaluating
  std::vector<std::pair<pd::Msg*, pd::Msg*>> ctx;  // (resource, scope) per span
};

struct Policy {
  std::string name, type;
  bool invert = false;
  // parameters
  int64_t threshold_ms = 0, upper_ms = 0, min_i = 0, max_i = 0;
  double min_d = 0, max_d = 0, pct = 0;
  bool use_double = false;
  std::string key, salt;
  std::vector<std::string> values;
  std::vector<std::regex> regexes;
  bool regex = false;
  bool bool_value = false;
  std::vector<int> codes;
  int64_t spans_per_second = 0;
  std::vector<ottl::Condition> span_conds, event_conds;
  std::vector<Policy> subs;  // and / drop
  // rate limiting state
  mutable int64_t window_start = 0, window_spans = 0;
};

Policy parse_policy(const cfg::Section& s, bool sub) {
  Policy p;
  s.allow({"name", "type", "latency", "numeric_attribute", "probabilistic", "status_code", "string_attribute", "rate_limiting",
           "span_count", "boolean_attribute", "trace_state", "ottl_condition", "and", "drop"});
  p.name = s.str("name");
  p.type = s.str("type");
  if (!sub && p.name.empty()) s.fail("policy name is required");
  const cfg::Section c = s.sub(p.type.c_str());
  if (p.type == "always_sample") {
  } else if (p.type == "latency") {
    c.allow({"threshold_ms", "upper_threshold_ms"});
    p.threshold_ms = c.num("threshold_ms", 0);
    p.upper_ms = c.num("upper_threshold_ms", 0);
  } else if (p.type == "numeric_attribute") {
    c.allow({"key", "min_value", "max_value", "invert_match"});
    p.key = c.str("key");
    p.min_i = c.num("min_value", INT64_MIN);
    p.max_i = c.num("max_value", INT64_MAX);
    p.invert = c.boolean("invert_match", false);
  } else if (p.type == "probabilistic") {
    c.allow({"hash_salt", "sampling_percentage"});
    p.salt = c.str("hash_salt");
    p.pct = c.dbl("sampling_percentage", 0);
  } else if (p.type == "status_code") {
    c.allow({"status_codes"});
    for (const std::string& code : c.list("status_codes")) {
      if (code == "UNSET") p.codes.push_back(0);
      else if (code == "OK") p.codes.push_back(1);
      else if (code == "ERROR") p.codes.push_back(2);
      else c.fail("unknown status code '" + code + "' (UNSET, OK, ERROR)");
    }
  } else if (p.type == "string_attribute") {
    c.allow({"key", "values", "enabled_regex_matching", "cache_max_size", "invert_match"});
    p.key = c.str("key");
    p.values = c.list("values");
    p.regex = c.boolean("enabled_regex_matching", false);
    p.invert = c.boolean("invert_match", false);
    if (p.regex)
      for (const std::string& v : p.values) p.regexes.emplace_back(v);
  } else if (p.type == "rate_limiting") {
    c.allow({"spans_per_second"});
    p.spans_per_second = c.num("spans_per_second", 0);
  } else if (p.type == "span_count") {
    c.allow({"min_spans", "max_spans"});
    p.min_i = c.num("min_spans", 0);
    p.max_i = c.num("max_spans", INT64_MAX);
  } else if (p.type == "boolean_attribute") {
    c.allow({"key", "value", "invert_match"});
    p.key = c.str("key");
    p.bool_value = c.boolean("value", true);
    p.invert = c.boolean("invert_match", false);
  } else if (p.type == "trace_state") {
    c.allow({"key", "values"});
    p.key = c.str("key");
    p.values = c.list("values");
  } else if (p.type == "ottl_condition") {
    c.allow({"error_mode", "span", "spanevent"});
    p.span_conds = parse_conditions(c, "span", ottl::Ctx::Span);
    p.event_conds = parse_conditions(c, "spanevent", ottl::Ctx::SpanEvent);
  } else if (p.type == "and" || p.type == "drop") {
    const char* key = p.type == "and" ? "and_sub_policy" : "drop_sub_policy";
    c.allow({key});
    for (const cfg::Section& sp : c.seq(key)) p.subs.push_back(parse_policy(sp, true));
    if (p.subs.empty()) c.fail(std::string(key) + " is required");
  } else {
    s.fail("unsupported policy type '" + p.type + "'");
  }
  return p;
}

bool evaluate(const Policy& p, const TraceSummary& t, std::string_view trace_id) {
  auto attr_any = [&](auto pred) {
    for (size_t i = 0; i < t.span_ptrs.size(); ++i) {
      for (pd::Msg* m : {t.span_ptrs[i], t.ctx[i].first}) {
        pd::Attrs a = pd::attrs_of(m);
        if (pd::Msg* v = a ? a.find(p.key) : nullptr)
          if (pred(*v)) return true;
      }
    }
    return false;
  };
  bool r = false;
  if (p.type == "always_sample") {
    r = true;
  } else if (p.type == "latency") {
    const int64_t ms = (t.max_end - t.min_start) / 1000000;
    r = ms >= p.threshold_ms && (p.upper_ms == 0 || ms <= p.upper_ms);
  } else if (p.type == "numeric_attribute") {
    r = attr_any([&](const pd::Msg& v) {
      int64_t i;
      return pd::any_int(v, i) && i >= p.min_i && i <= p.max_i;
    });
  } else if (p.type == "probabilistic") {
    r = (fnv1a32(trace_id, fnv1a32(p.salt)) % 10000) < static_cast<uint32_t>(p.pct * 100);
  } else if (p.type == "status_code") {
    for (pd::Msg* sp : t.span_ptrs) {
      const pd::Msg* st = sp->msg(15);
      const int code = st != nullptr ? static_cast<int>(st->u(3)) : 0;
      if (std::find(p.codes.begin(), p.codes.end(), code) != p.codes.end()) r = true;
    }
  } else if (p.type == "string_attribute") {
    r = attr_any([&](const pd::Msg& v) {
      const std::string s = pd::any_string(v);
      if (p.regex) {
        for (const std::regex& re : p.regexes)
          if (std::regex_search(s, re)) return true;
        return false;
      }
      return std::find(p.values.begin(), p.values.end(), s) != p.values.end();
    });
  } else if (p.type == "rate_limiting") {
    const int64_t now = mono_ns() / 1000000000;
    if (now != p.window_start) {
      p.window_start = now;
      p.window_spans = 0;
    }
    r = p.window_spans + static_cast<int64_t>(t.spans) <= p.spans_per_second;
    if (r) p.window_spans += static_cast<int64_t>(t.spans);
  } else if (p.type == "span_count") {
    r = static_cast<int64_t>(t.spans) >= p.min_i && static_cast<int64_t>(t.spans) <= p.max_i;
  } else if (p.type == "boolean_attribute") {
    r = attr_any([&](const pd::Msg& v) { return pd::any_type(v) == pd::AnyType::Bool && (v.u(2) != 0) == p.bool_value; });
  } else if (p.type == "trace_state") {
    for (pd::Msg* sp : t.span_ptrs) {
      const std::string ts(sp->str(3));
      for (const std::string& v : p.values)
        if (ts.find(p.key + "=" + v) != std::string::npos) r = true;
    }
  } else if (p.type == "ottl_condition") {
    for (size_t i = 0; i < t.span_ptrs.size() && !r; ++i) {
      ottl::Env env;
      env.resource = t.ctx[i].first;
      env.scope = t.ctx[i].second;
      env.span = t.span_ptrs[i];
      for (const ottl::Condition& c : p.span_conds) r = r || c.eval(env);
      for (pd::Value& v : t.span_ptrs[i]->f)
        if (v.num == 11 && v.m) {
          env.event = v.m.get();
          for (const ottl::Condition& c : p.event_conds) r = r || c.eval(env);
        }
    }
  } else if (p.type == "and") {
    r = true;
    for (const Policy& sp : p.subs) r = r && evaluate(sp, t, trace_id);
  } else if (p.type == "drop") {
    r = true;
    for (const Policy& sp : p.subs) r = r && evaluate(sp, t, trace_id);
  }
  return p.invert ? !r : r;
}

class TailSampler : public Processor {
 public:
  explicit TailSampler(const cfg::Section& s) {
    s.allow({"decision_wait", "num_traces", "expected_new_traces_per_sec", "policies", "decision_cache", "sample_on_first_match"});
    wait_ns_ = s.duration_ns("decision_wait", 30'000'000'000);
    max_traces_ = static_cast<size_t>(std::max<int64_t>(1, s.num("num_traces", 50000)));
    for (const cfg::Section& p : s.seq("policies")) policies_.push_back(parse_policy(p, false));
    if (policies_.empty()) s.fail("at least one policy is required");
    if (s.has("decision_cache")) {
      const cfg::Section dc = s.sub("decision_cache");
      dc.allow({"sampled_cache_size", "non_sampled_cache_size"});
      cache_size_ = static_cast<size_t>(dc.num("sampled_cache_size", 0) + dc.num("non_sampled_cache_size", 0));
    }
  }
  ~TailSampler() override { stop(); }

  bool holds_data() const override { return true; }
  int64_t held_bytes() const override { return held_.load(); }

  bool all_sampled(const uint8_t* data, size_t size) override {
    if (!cache_size_) return false;
    bool seen = false, hit = true;
    std::shared_lock lk(mu_);
    if (decided_.empty()) return false;
    for_each_item(Signal::Traces, data, size, [&](const uint8_t* p, size_t n) {
      if (!hit) return;
      auto it = decided_.find(trace_id(p, n));
      hit = it != decided_.end() && it->second;
      seen = true;
    });
    return hit && seen;
  }

  bool accepts_envelope() const override { return compact_; }

  void start(std::function<void(Signal, pd::Msg&&)> release, bool terminal) override {
    // These policies never inspect span contents. Preserve the exact spans,
    // trace grouping, decision window, eviction order and decision cache.
    compact_ = terminal && std::all_of(policies_.begin(), policies_.end(),
                                      [](const Policy& p) { return p.type == "always_sample"; });
    release_ = std::move(release);
    running_ = true;
    timer_ = std::thread([this] { loop(); });
  }
  void stop() override {
    {
      std::lock_guard lk(mu_);
      if (!running_) return;
      running_ = false;
    }
    cv_.notify_all();
    if (timer_.joinable()) timer_.join();
    decide(INT64_MAX);  // shutdown: decide everything still waiting
  }

  bool process(Signal s, pd::Msg& req, const Metadata*) override {
    if (s != Signal::Traces) return true;
    std::vector<pd::Msg> late;  // spans of traces already decided as sampled
    {
      std::lock_guard lk(mu_);
      for (pd::Value& rv : req.f) {
        if (rv.num != 1 || !rv.m) continue;
        for (pd::Value& sv : rv.m->f) {
          if (sv.num != 2 || !sv.m) continue;
          for (pd::Value& it : sv.m->f) {
            if (it.num != 2 || (!it.m && !compact_)) continue;
            const std::string tid(it.m ? it.m->str(1) : trace_id(reinterpret_cast<const uint8_t*>(it.s.data()), it.s.size()));
            if (auto d = decided_.find(tid); d != decided_.end()) {
              if (d->second) add_to(late, *rv.m, *sv.m, std::move(it));
              continue;
            }
            auto [entry, created] = traces_.try_emplace(tid);
            if (created) {
              entry->second.first_seen = mono_ns();
              order_.push_back(tid);
            }
            const auto bytes = static_cast<int64_t>(it.m ? it.m->f.capacity() * sizeof(pd::Value)
                                                         : it.s.capacity() + sizeof(pd::Value));
            entry->second.bytes += bytes;
            held_ += bytes;
            add_to(entry->second.parts, *rv.m, *sv.m, std::move(it));
          }
        }
      }
      while (traces_.size() > max_traces_ && !order_.empty()) {  // over capacity: decide the oldest now
        const std::string tid = order_.front();
        order_.pop_front();
        auto it = traces_.find(tid);
        if (it != traces_.end()) decide_one(it);
      }
      for (pd::Msg& m : pending_) late.push_back(std::move(m));
      pending_.clear();
    }
    for (pd::Msg& m : late) release_(Signal::Traces, std::move(m));
    return false;  // held
  }

 private:
  static std::string_view trace_id(const uint8_t* p, size_t n) {
    // Last occurrence wins, including a duplicate trace ID field.
    std::string_view id;
    pb::Field f;
    const auto* end = p + n;
    while (p < end && pb::next_field(p, end, f))
      if (f.number == 1) id = pb::payload(f);
    return id;
  }

  struct Held {
    int64_t first_seen = 0;
    int64_t bytes = 0;  // estimated field storage, released with this trace
    std::vector<pd::Msg> parts;  // one request per (resource, scope) the trace's spans came with
  };

  static void add_to(std::vector<pd::Msg>& parts, const pd::Msg& rentry, const pd::Msg& sentry, pd::Value&& span) {
    // Reuse the part with the same resource and scope (by content), else start a new one.
    const std::string rkey = rentry.msg(1) != nullptr ? pd::encode(*rentry.msg(1)) : "";
    const std::string skey = sentry.msg(1) != nullptr ? pd::encode(*sentry.msg(1)) : "";
    for (pd::Msg& p : parts) {
      pd::Msg* r = p.msg(1);
      pd::Msg* sc = r != nullptr ? r->msg(2) : nullptr;
      if (r != nullptr && sc != nullptr && (r->msg(1) ? pd::encode(*r->msg(1)) : "") == rkey &&
          (sc->msg(1) ? pd::encode(*sc->msg(1)) : "") == skey) {
        sc->f.push_back(std::move(span));
        return;
      }
    }
    pd::Msg req(&om::TraceRequest);
    pd::Msg& r = req.add_msg(1);
    if (const pd::Msg* res = rentry.msg(1)) r.sub(1) = *res;
    if (const pd::Value* url = rentry.get(3)) r.add(3, pb::kLen).s = url->s;
    pd::Msg& sc = r.add_msg(2);
    if (const pd::Msg* scope = sentry.msg(1)) sc.sub(1) = *scope;
    if (const pd::Value* url = sentry.get(3)) sc.add(3, pb::kLen).s = url->s;
    sc.f.push_back(std::move(span));
    parts.push_back(std::move(req));
  }

  void loop() {
    std::unique_lock lk(mu_);
    while (running_) {
      cv_.wait_for(lk, std::chrono::milliseconds(std::max<int64_t>(10, std::min<int64_t>(wait_ns_ / 4000000, 1000))));
      if (!running_) break;
      const int64_t now = mono_ns();
      std::vector<pd::Msg> out;
      while (!order_.empty()) {
        auto it = traces_.find(order_.front());
        if (it == traces_.end()) {
          order_.pop_front();
          continue;
        }
        if (now - it->second.first_seen < wait_ns_) break;
        order_.pop_front();
        collect(it, out);
      }
      lk.unlock();
      for (pd::Msg& m : out) release_(Signal::Traces, std::move(m));
      lk.lock();
    }
  }

  void decide(int64_t) {
    std::vector<pd::Msg> out;
    {
      std::lock_guard lk(mu_);
      for (auto it = traces_.begin(); it != traces_.end();) {
        auto next = std::next(it);
        collect(it, out);
        it = next;
      }
      order_.clear();
    }
    if (release_)
      for (pd::Msg& m : out) release_(Signal::Traces, std::move(m));
  }

  void decide_one(std::unordered_map<std::string, Held>::iterator it) {
    std::vector<pd::Msg> out;
    collect(it, out);
    pending_.insert(pending_.end(), std::make_move_iterator(out.begin()), std::make_move_iterator(out.end()));
  }

  // Decides one trace (under the lock), moving the sampled parts to `out`.
  void collect(std::unordered_map<std::string, Held>::iterator it, std::vector<pd::Msg>& out) {
    TraceSummary sum;
    for (pd::Msg& part : it->second.parts) {
      pd::Msg* r = part.msg(1);
      pd::Msg* sc = r->msg(2);
      for (pd::Value& v : sc->f)
        if (v.num == 2 && v.m) {
          sum.spans++;
          sum.min_start = std::min<int64_t>(sum.min_start, static_cast<int64_t>(v.m->u(7)));
          sum.max_end = std::max<int64_t>(sum.max_end, static_cast<int64_t>(v.m->u(8)));
          sum.span_ptrs.push_back(v.m.get());
          sum.ctx.emplace_back(&r->sub(1), &sc->sub(1));
        }
    }
    bool sampled = false, dropped = false;
    for (const Policy& p : policies_) {
      const bool r = evaluate(p, sum, it->first);
      if (p.type == "drop" && r) dropped = true;
      else if (p.type != "drop" && r) sampled = true;
    }
    sampled = sampled && !dropped;
    held_ -= it->second.bytes;
    if (sampled)
      for (pd::Msg& part : it->second.parts) out.push_back(std::move(part));
    if (cache_size_ > 0) {
      decided_[it->first] = sampled;
      decided_order_.push_back(it->first);
      while (decided_order_.size() > cache_size_) {
        decided_.erase(decided_order_.front());
        decided_order_.pop_front();
      }
    }
    traces_.erase(it);
  }

  int64_t wait_ns_;
  size_t max_traces_;
  size_t cache_size_ = 0;
  std::vector<Policy> policies_;
  std::function<void(Signal, pd::Msg&&)> release_;
  bool compact_ = false;
  std::shared_mutex mu_;
  std::condition_variable_any cv_;
  bool running_ = false;
  std::thread timer_;
  std::unordered_map<std::string, Held> traces_;
  std::deque<std::string> order_;
  struct IdHash {
    using is_transparent = void;
    size_t operator()(std::string_view id) const noexcept { return std::hash<std::string_view>{}(id); }
  };
  std::unordered_map<std::string, bool, IdHash, std::equal_to<>> decided_;
  std::deque<std::string> decided_order_;
  std::vector<pd::Msg> pending_;
  std::atomic<int64_t> held_{0};
};

// ---- resource detection -------------------------------------------------------------------------------

class ResourceDetection : public Processor {
 public:
  bool resource_only() const override { return true; }

  explicit ResourceDetection(const cfg::Section& s) {
    s.allow({"detectors", "override", "timeout", "system", "env", "attributes"});
    override_ = s.boolean("override", true);
    std::vector<std::string> detectors = s.list("detectors");
    if (detectors.empty()) detectors.push_back("env");
    for (const std::string& d : detectors) {
      if (d == "env") {
        if (const char* v = std::getenv("OTEL_RESOURCE_ATTRIBUTES")) {
          std::string all = v;
          size_t start = 0;
          while (start <= all.size()) {
            const size_t comma = all.find(',', start);
            const std::string kv = all.substr(start, comma == std::string::npos ? std::string::npos : comma - start);
            const size_t eq = kv.find('=');
            if (eq != std::string::npos) add(std::string(trim(kv.substr(0, eq))), std::string(trim(kv.substr(eq + 1))));
            if (comma == std::string::npos) break;
            start = comma + 1;
          }
        }
        if (const char* svc = std::getenv("OTEL_SERVICE_NAME")) add("service.name", svc);
      } else if (d == "system") {
        const cfg::Section sys = s.sub("system");
        sys.allow({"hostname_sources", "resource_attributes"});
        bool enabled[5] = {true, false, true, false, false};  // host.name, host.id, os.type, os.description, host.arch
        const char* names[5] = {"host.name", "host.id", "os.type", "os.description", "host.arch"};
        const cfg::Section ra = sys.sub("resource_attributes");
        for (int i = 0; i < 5; ++i)
          if (ra.has(names[i])) {
            const cfg::Section e = ra.sub(names[i]);
            e.allow({"enabled"});
            enabled[i] = e.boolean("enabled", enabled[i]);
          }
        utsname u{};
        uname(&u);
        char host[256] = {};
        gethostname(host, sizeof host - 1);
        std::string os = u.sysname;
        for (char& c : os) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
        std::string arch = u.machine;
        if (arch == "x86_64") arch = "amd64";
        else if (arch == "aarch64") arch = "arm64";
        const std::string values[5] = {host, host, os, std::string(u.sysname) + " " + u.release, arch};
        for (int i = 0; i < 5; ++i)
          if (enabled[i]) add(names[i], values[i]);
      } else {
        s.fail("detector '" + d + "' is not supported (env, system)");
      }
    }
  }

  void add(const std::string& k, const std::string& v) {
    for (auto& [ek, ev] : attrs_)
      if (ek == k) return;  // the first detector wins, as in Go
    attrs_.emplace_back(k, v);
  }

  bool process(Signal s, pd::Msg& req, const Metadata*) override {
    pd::for_each_resource(req, s, [&](pd::Msg&, pd::Msg& res) {
      pd::Attrs a = pd::attrs_of(&res);
      for (const auto& [k, v] : attrs_)
        if (override_ || a.find(k) == nullptr) pd::any_set_str(a.upsert(k), v);
      return true;
    });
    return true;
  }

 private:
  bool override_ = true;
  std::vector<std::pair<std::string, std::string>> attrs_;
};

}  // namespace

bool is_data_processor(const std::string& t) {
  return t == "attributes" || t == "resource" || t == "filter" || t == "transform" || t == "probabilistic_sampler" ||
         t == "tail_sampling" || t == "resourcedetection" || t == "k8sattributes";
}

std::unique_ptr<Processor> make_processor(const std::string& t, const cfg::Section& s, Signal signal) {
  if (t == "attributes") return AttributesProcessor::make_attributes(s);
  if (t == "resource") return AttributesProcessor::make_resource(s);
  if (t == "filter") return std::make_unique<FilterProcessor>(s);
  if (t == "transform") return std::make_unique<TransformProcessor>(s);
  if (t == "probabilistic_sampler") {
    if (signal != Signal::Traces && signal != Signal::Logs) s.fail("probabilistic_sampler supports traces and logs");
    return std::make_unique<ProbabilisticSampler>(s);
  }
  if (t == "tail_sampling") {
    if (signal != Signal::Traces) s.fail("tail_sampling supports traces only");
    return std::make_unique<TailSampler>(s);
  }
  if (t == "k8sattributes") return make_k8s_processor(s);
  if (t == "resourcedetection") return std::make_unique<ResourceDetection>(s);
  s.fail("unknown processor type " + t);
}

}  // namespace otl
