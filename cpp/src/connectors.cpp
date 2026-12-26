// Connectors: forward, routing and count. A connector is an exporter in the pipelines that list it
// under exporters and a receiver in the pipelines that list it under receivers.

#include <algorithm>
#include <map>
#include <regex>

#include "components.hpp"
#include "ottl.hpp"
#include "pdata.hpp"
#include "proto.hpp"
#include "util.hpp"

namespace otl {

namespace {

const std::string* meta_get(const Metadata* m, std::string name) {
  if (m == nullptr) return nullptr;
  for (char& c : name) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  for (const auto& [k, v] : *m)
    if (k == name) return &v;
  return nullptr;
}

class Forward : public Connector {
 public:
  explicit Forward(const cfg::Section& s) { s.allow({}); }
  void consume(Signal s, const uint8_t* d, size_t n, const Metadata*, const Emit& emit) override {
    emit(s, std::string_view(reinterpret_cast<const char*>(d), n), nullptr);
  }
};

// ---- routing -------------------------------------------------------------------------------------------

class Routing : public Connector {
 public:
  explicit Routing(const cfg::Section& s) {
    s.allow({"table", "default_pipelines", "error_mode", "match_once"});
    defaults_ = s.list("default_pipelines");
    match_once_ = s.boolean("match_once", false);
    for (const cfg::Section& r : s.seq("table")) {
      r.allow({"statement", "condition", "pipelines", "context"});
      Route route;
      route.pipelines = r.list("pipelines");
      if (route.pipelines.empty()) r.fail("pipelines is required");
      std::string ctx = r.str("context", "resource");
      std::string text = r.str("condition");
      if (text.empty()) {  // statement form: route() where <condition>
        const std::string st = r.str("statement");
        const size_t w = st.find(" where ");
        if (st.rfind("route()", 0) != 0 || w == std::string::npos) r.fail("expected a condition or a 'route() where ...' statement");
        text = st.substr(w + 7);
      }
      if (ctx == "request") {
        static const std::regex re(R"re(^\s*request\["([^"]+)"\]\s*(==|!=)\s*"([^"]*)"\s*$)re");
        std::smatch m;
        if (!std::regex_match(text, m, re)) r.fail("request conditions look like request[\"header\"] == \"value\"");
        route.header = m[1].str();
        route.negate = m[2].str() == "!=";
        route.value = m[3].str();
        route.request = true;
      } else {
        if (!ottl::ctx_from_name(ctx, route.ctx)) r.fail("unknown context '" + ctx + "'");
        std::string err;
        if (!route.cond.parse(text, route.ctx, err)) r.fail(err + " in '" + text + "'");
      }
      routes_.push_back(std::move(route));
    }
    if (routes_.empty()) s.fail("table is required");
    const auto& r = routes_.front();
    if (routes_.size() == 1 && r.pipelines.size() == 1 &&
        (r.ctx == ottl::Ctx::Span || r.ctx == ottl::Ctx::Log))
      attribute_route_ = r.cond.string_equals(r.ctx, "attributes", expected_, &key_);
  }

  void consume(Signal s, const uint8_t* d, size_t n, const Metadata* meta, const Emit& emit) override {
    // Request context: the whole request goes by client metadata.
    bool all_request = true;
    for (const Route& r : routes_) all_request = all_request && r.request;
    if (all_request) {
      std::vector<std::string> targets;
      for (const Route& r : routes_) {
        const std::string* v = meta_get(meta, r.header);
        const bool hit = r.negate ? (v == nullptr || *v != r.value) : (v != nullptr && *v == r.value);
        if (hit) {
          targets.insert(targets.end(), r.pipelines.begin(), r.pipelines.end());
          if (match_once_) break;
        }
      }
      if (targets.empty()) targets = defaults_;
      if (!targets.empty()) emit(s, std::string_view(reinterpret_cast<const char*>(d), n), &targets);
      return;
    }
    if (attribute_route_ && all_match(s, d, n)) {
      emit(s, std::string_view(reinterpret_cast<const char*>(d), n), &routes_.front().pipelines);
      return;
    }
    pd::Msg req;
    if (!pd::decode_validated(s, d, n, req)) return;
    // Match each item independently. A matching span must not hide its unmatched siblings
    // from the default route, and overlapping rules must not duplicate a span at a destination.
    std::map<std::string, std::vector<bool>> selections;
    for (const Route& r : routes_)
      for (const auto& name : r.pipelines) selections.try_emplace(name);
    for (const auto& name : defaults_) selections.try_emplace(name);
    pd::for_each_item(req, s, [&](pd::ItemRef& ref) {
      for (auto& entry : selections) entry.second.push_back(false);
      ottl::Env env;
      env.resource = ref.resource;
      env.scope = ref.scope;
      env.span = s == Signal::Traces ? ref.item : nullptr;
      env.log = s == Signal::Logs ? ref.item : nullptr;
      env.profile = s == Signal::Profiles ? ref.item : nullptr;
      env.metric = ref.metric;
      env.datapoint = s == Signal::Metrics ? ref.item : nullptr;
      bool matched = false;
      for (const Route& r : routes_) {
        if (r.request) {
          const std::string* v = meta_get(meta, r.header);
          if ((v && *v == r.value) == r.negate) continue;
        } else if (!r.cond.eval(env)) {
          continue;
        }
        for (const auto& name : r.pipelines) selections.at(name).back() = true;
        matched = true;
        if (match_once_) break;
      }
      if (!matched)
        for (const auto& name : defaults_) selections.at(name).back() = true;
      return true;
    });
    for (const auto& [name, mask] : selections) {
      if (std::find(mask.begin(), mask.end(), true) == mask.end()) continue;
      std::vector<std::string> targets{name};
      if (std::find(mask.begin(), mask.end(), false) == mask.end()) {
        // The entire validated request goes to this destination without any edits.
        emit(s, std::string_view(reinterpret_cast<const char*>(d), n), &targets);
        continue;
      }
      pd::Msg copy = req;  // includes the profiles dictionary and unknown top-level fields
      size_t index = 0;
      pd::for_each_item(copy, s, [&](pd::ItemRef&) { return mask.at(index++); });
      emit(s, pd::encode(copy), &targets);
    }
  }

 private:
  // A single equality route can borrow the validated input when every item
  // matches. A partial match or an unusual encoding needs the normal masks.
  bool all_match(Signal s, const uint8_t* data, size_t size) const {
    const bool spans = routes_.front().ctx == ottl::Ctx::Span;
    if (s != (spans ? Signal::Traces : Signal::Logs)) return false;
    bool seen = false, ok = true;
    for_each_item(s, data, size, [&](const uint8_t* p, size_t n) {
      if (!ok) return;
      const auto* end = p + n;
      bool match = false;
      pb::Field field, value, scalar;
      while (p < end && pb::next_field(p, end, field)) {
        if (field.number != (spans ? 9u : 6u)) continue;
        std::string_view key;
        if (!pb::key_value(field, key, value)) { ok = false; return; }
        if (key != key_) continue;
        auto* q = value.data;
        match = pb::next_field(q, value.end, scalar) && q == value.end && scalar.number == 1 &&
                scalar.wire_type == pb::kLen && pb::payload(scalar) == expected_;
      }
      seen = true;
      ok = match;  // the last occurrence of the attribute wins
    });
    return seen && ok;
  }

  bool attribute_route_ = false;
  std::string key_, expected_;
  struct Route {
    std::vector<std::string> pipelines;
    bool request = false, negate = false;
    std::string header, value;
    ottl::Ctx ctx = ottl::Ctx::Resource;
    ottl::Condition cond;
  };
  bool match_once_ = false;
  std::vector<Route> routes_;
  std::vector<std::string> defaults_;
};

// ---- count ---------------------------------------------------------------------------------------------

class Count : public Connector {
 public:
  explicit Count(const cfg::Section& s) {
    s.allow({"spans", "spanevents", "metrics", "datapoints", "logs", "profiles"});
    parse(s, "spans", ottl::Ctx::Span, "trace.span.count", "The number of spans observed.", spans_);
    parse(s, "spanevents", ottl::Ctx::SpanEvent, "trace.span.event.count", "The number of span events observed.", events_);
    parse(s, "metrics", ottl::Ctx::Metric, "metric.count", "The number of metrics observed.", metrics_);
    parse(s, "datapoints", ottl::Ctx::DataPoint, "metric.datapoint.count", "The number of data points observed.", datapoints_);
    parse(s, "profiles", ottl::Ctx::Profile, "profile.count", "The number of profiles observed.", profiles_);
    parse(s, "logs", ottl::Ctx::Log, "log.record.count", "The number of log records observed.", logs_);
  }
  Signal output(Signal) const override { return Signal::Metrics; }

  void consume(Signal s, const uint8_t* d, size_t n, const Metadata*, const Emit& emit) override {
    pd::Msg out(&om::MetricsRequest);
    const uint64_t now = static_cast<uint64_t>(wall_ns());
    if ((s == Signal::Traces && plain(spans_) && plain(events_)) || (s == Signal::Logs && plain(logs_))) {
      count_plain(s, d, n, out, now);
      if (out.count(1)) emit(Signal::Metrics, pd::encode(out), nullptr);
      return;
    }
    pd::Msg req;
    if (!pd::decode_validated(s, d, n, req)) return;
    for (pd::Value& rv : req.f) {
      if (rv.num != 1 || !rv.m) continue;
      // counts per metric definition and attribute set, for this resource
      Counts counts;
      auto bump = [&](const std::vector<Def>& defs, size_t base, ottl::Env& env, pd::Msg* item_attrs_owner) {
        for (size_t i = 0; i < defs.size(); ++i) {
          const Def& def = defs[i];
          bool match = def.conds.empty();
          for (const ottl::Condition& c : def.conds) match = match || c.eval(env);
          if (!match) continue;
          pd::Msg attrs(&om::NumberDP);
          std::string key;
          pd::Attrs src = pd::attrs_of(item_attrs_owner);
          bool missing = false;
          for (const auto& [k, dflt] : def.attributes) {
            pd::Msg* v = src ? src.find(k) : nullptr;
            pd::Msg* rv2 = v == nullptr ? pd::attrs_of(env.resource).find(k) : nullptr;
            if (v == nullptr) v = rv2;
            if (v == nullptr && dflt.empty()) {
              missing = true;
              break;
            }
            pd::Attrs out_attrs{&attrs, 7};
            if (v != nullptr) out_attrs.upsert(k) = *v;
            else pd::any_set_str(out_attrs.upsert(k), dflt);
            key += k + "=" + (v != nullptr ? pd::any_string(*v) : dflt) + ";";
          }
          if (missing) continue;
          auto& slot = counts[{base + i, key}];
          slot.first++;
          if (slot.first == 1) slot.second = std::move(attrs);
        }
      };
      pd::Msg one(&om::request_msg(s));
      one.add_msg(1) = std::move(*rv.m);
      std::vector<pd::Msg*> seen_metrics;
      pd::for_each_item(one, s, [&](pd::ItemRef& r) {
        ottl::Env env;
        env.resource = r.resource;
        env.scope = r.scope;
        if (s == Signal::Traces) {
          env.span = r.item;
          bump(spans_, 0, env, r.item);
          for (pd::Value& e : r.item->f)
            if (e.num == 11 && e.m) {
              env.event = e.m.get();
              bump(events_, 1000, env, e.m.get());
            }
        } else if (s == Signal::Logs) {
          env.log = r.item;
          bump(logs_, 4000, env, r.item);
        } else if (s == Signal::Profiles) {
          env.profile = r.item;
          bump(profiles_, 5000, env, nullptr);
        } else if (s == Signal::Metrics) {
          env.metric = r.metric;
          if (r.metric != nullptr && std::find(seen_metrics.begin(), seen_metrics.end(), r.metric) == seen_metrics.end()) {
            seen_metrics.push_back(r.metric);
            bump(metrics_, 2000, env, nullptr);
          }
          if (r.item != nullptr) {
            env.datapoint = r.item;
            bump(datapoints_, 3000, env, r.item);
          }
        }
        return true;
      });
      auto* entry = one.msg(1);
      append(out, entry ? entry->msg(1) : nullptr, counts, now);
    }
    if (out.count(1) > 0) emit(Signal::Metrics, pd::encode(out), nullptr);
  }

 private:
  struct Def {
    std::string name, description;
    std::vector<ottl::Condition> conds;
    std::vector<std::pair<std::string, std::string>> attributes;  // key, default_value
  };
  using Counts = std::map<std::pair<size_t, std::string>, std::pair<int64_t, pd::Msg>>;

  static bool plain(const std::vector<Def>& defs) {
    return std::all_of(defs.begin(), defs.end(), [](const Def& d) { return d.conds.empty() && d.attributes.empty(); });
  }

  // For unconditional counts, only the resource and the number of entries matter.
  // Walk validated wire fields without building a tree for every span or log.
  void count_plain(Signal s, const uint8_t* data, size_t n, pd::Msg& out, uint64_t now) const {
    pb::Field resource, field;
    for (const uint8_t* p = data; p < data + n && pb::next_field(p, data + n, resource);) {
      if (resource.number != 1 || resource.wire_type != pb::kLen) continue;
      pd::Msg res;
      for (const uint8_t* q = resource.data; q < resource.end && pb::next_field(q, resource.end, field);)
        if (field.number == 1 && !pd::decode(om::Resource, field.data, field.payload_size(), res)) return;
      int64_t items = 0, events = 0;
      for_each_item(s, resource.begin, resource.size(), [&](const uint8_t* item, size_t size) {
        ++items;
        if (s != Signal::Traces || events_.empty()) return;
        const uint8_t* end = item + size;
        pb::Field f;
        while (item < end && pb::next_field(item, end, f))
          if (f.number == 11 && f.wire_type == pb::kLen) ++events;
      });
      Counts counts;
      auto add = [&](const std::vector<Def>& defs, size_t base, int64_t count) {
        if (count)
          for (size_t i = 0; i < defs.size(); ++i) counts[{base + i, {}}].first = count;
      };
      if (s == Signal::Logs) add(logs_, 4000, items);
      else {
        add(spans_, 0, items);
        add(events_, 1000, events);
      }
      append(out, res.type ? &res : nullptr, counts, now);
    }
  }

  void append(pd::Msg& out, pd::Msg* res, Counts& counts, uint64_t now) const {
    if (counts.empty()) return;
    pd::Msg& rm = out.add_msg(1);
    if (res) rm.sub(1) = std::move(*res);
    pd::Msg& sm = rm.add_msg(2);
    sm.sub(1).set_str(1, "github.com/open-telemetry/opentelemetry-collector-contrib/connector/countconnector");
    std::map<size_t, pd::Msg*> metric_of;
    for (auto& [k, v] : counts) {
      const size_t which = k.first;
      const Def& def = which < 1000 ? spans_[which] : which < 2000 ? events_[which - 1000] : which < 3000 ? metrics_[which - 2000]
                       : which < 4000 ? datapoints_[which - 3000] : which < 5000 ? logs_[which - 4000] : profiles_[which - 5000];
      pd::Msg*& m = metric_of[which];
      if (m == nullptr) {
        m = &sm.add_msg(2);
        m->set_str(1, def.name);
        m->set_str(2, def.description);
        m->set_str(3, "1");
        pd::Msg& sum = m->sub(7);
        sum.set_u(2, 1);  // delta
        sum.set_u(3, 1);  // monotonic
      }
      pd::Msg& dp = m->sub(7).add_msg(1);
      dp = std::move(v.second);
      dp.type = &om::NumberDP;
      dp.set_u(3, now);
      dp.remove(6);
      dp.add(6, pb::kI64).v = static_cast<uint64_t>(v.first);
    }
  }

  static void parse(const cfg::Section& s, const char* key, ottl::Ctx ctx, const char* def_name, const char* def_desc,
                    std::vector<Def>& out) {
    if (!s.has(key)) {
      out.push_back(Def{def_name, def_desc, {}, {}});
      return;
    }
    for (auto& [name, d] : s.sub(key).entries()) {
      d.allow({"description", "conditions", "attributes"});
      Def def;
      def.name = name;
      def.description = d.str("description", def_desc);
      for (const std::string& c : d.list("conditions")) {
        ottl::Condition cond;
        std::string err;
        if (!cond.parse(c, ctx, err)) d.fail(err + " in '" + c + "'");
        def.conds.push_back(std::move(cond));
      }
      for (const cfg::Section& a : d.seq("attributes")) {
        a.allow({"key", "default_value"});
        def.attributes.emplace_back(a.str("key"), a.str("default_value"));
      }
      if (out.size() == 1000) d.fail("at most 1000 metric definitions per context");
      out.push_back(std::move(def));
    }
  }
  std::vector<Def> spans_, events_, metrics_, datapoints_, logs_, profiles_;
};

}  // namespace

bool is_connector(const std::string& t) { return t == "forward" || t == "routing" || t == "count"; }

std::unique_ptr<Connector> make_connector(const std::string& t, const cfg::Section& s) {
  if (t == "forward") return std::make_unique<Forward>(s);
  if (t == "routing") return std::make_unique<Routing>(s);
  if (t == "count") return std::make_unique<Count>(s);
  s.fail("unknown connector " + t);
}

}  // namespace otl
