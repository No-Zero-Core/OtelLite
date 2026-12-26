#include "ottl.hpp"

#include <algorithm>
#include <cctype>
#include <cstring>
#include <charconv>
#include <cmath>
#include <map>
#include <regex>

#include "proto.hpp"

namespace otl::ottl {

bool ctx_from_name(std::string_view n, Ctx& out) {
  if (n == "resource") out = Ctx::Resource;
  else if (n == "scope" || n == "instrumentation_scope") out = Ctx::Scope;
  else if (n == "span") out = Ctx::Span;
  else if (n == "spanevent") out = Ctx::SpanEvent;
  else if (n == "metric") out = Ctx::Metric;
  else if (n == "datapoint") out = Ctx::DataPoint;
  else if (n == "log") out = Ctx::Log;
  else if (n == "profile") out = Ctx::Profile;
  else return false;
  return true;
}

// ---- values -------------------------------------------------------------------------------------------

struct Val {
  enum K { Nil, Bool, Int, Double, Str, Bytes, List, Map } k = Nil;
  bool b = false;
  int64_t i = 0;
  double d = 0;
  std::string s;
  std::vector<Val> list;
  pd::Attrs map;  // Map: a live attribute map (non-owning)
  static Val boolean(bool v) {
    Val x;
    x.k = Bool;
    x.b = v;
    return x;
  }
  static Val integer(int64_t v) {
    Val x;
    x.k = Int;
    x.i = v;
    return x;
  }
  static Val dbl(double v) {
    Val x;
    x.k = Double;
    x.d = v;
    return x;
  }
  static Val str(std::string v) {
    Val x;
    x.k = Str;
    x.s = std::move(v);
    return x;
  }
};

namespace {

Val from_any(pd::Msg* a) {
  if (a == nullptr) return {};
  switch (pd::any_type(*a)) {
    case pd::AnyType::Empty: return {};
    case pd::AnyType::Str: return Val::str(std::string(a->str(1)));
    case pd::AnyType::Bool: return Val::boolean(a->u(2) != 0);
    case pd::AnyType::Int: return Val::integer(static_cast<int64_t>(a->u(3)));
    case pd::AnyType::Double: return Val::dbl(a->dbl(4));
    case pd::AnyType::Bytes: {
      Val v;
      v.k = Val::Bytes;
      v.s = std::string(a->str(7));
      return v;
    }
    case pd::AnyType::Map: {
      Val v;
      v.k = Val::Map;
      v.map = pd::Attrs{&a->sub(6), 1};
      return v;
    }
    case pd::AnyType::Array: {
      Val v;
      v.k = Val::List;
      if (pd::Msg* arr = a->msg(5))
        for (pd::Value& e : arr->f)
          if (e.num == 1 && e.m) v.list.push_back(from_any(e.m.get()));
      return v;
    }
  }
  return {};
}

void to_any(const Val& v, pd::Msg& a) {
  switch (v.k) {
    case Val::Nil: a.f.clear(); return;
    case Val::Bool: pd::any_set_bool(a, v.b); return;
    case Val::Int: pd::any_set_int(a, v.i); return;
    case Val::Double: pd::any_set_double(a, v.d); return;
    case Val::Str: pd::any_set_str(a, v.s); return;
    case Val::Bytes: pd::any_set_bytes(a, v.s); return;
    case Val::List: {
      a.f.clear();
      pd::Msg& arr = a.add_msg(5);
      for (const Val& e : v.list) to_any(e, arr.add_msg(1));
      return;
    }
    case Val::Map: {
      a.f.clear();
      pd::Msg& kvl = a.add_msg(6);
      if (v.map)
        v.map.for_each([&](std::string_view k, pd::Msg& val) {
          pd::Msg& kv = kvl.add_msg(1);
          kv.set_str(1, k);
          kv.sub(2) = val;
        });
      return;
    }
  }
}

std::string to_text(const Val& v) {
  switch (v.k) {
    case Val::Nil: return "";
    case Val::Bool: return v.b ? "true" : "false";
    case Val::Int: return std::to_string(v.i);
    case Val::Double: {
      char b[32];
      const auto r = std::to_chars(b, b + sizeof b, v.d);
      return std::string(b, static_cast<size_t>(r.ptr - b));
    }
    case Val::Str:
    case Val::Bytes: return v.s;
    case Val::List: {
      std::string out = "[";
      for (size_t i = 0; i < v.list.size(); ++i) out += (i ? "," : "") + to_text(v.list[i]);
      return out + "]";
    }
    case Val::Map: {
      pd::Msg tmp(&om::AnyValue);
      to_any(v, tmp);
      return pd::any_string(tmp);
    }
  }
  return "";
}

bool equal(const Val& a, const Val& b) {
  if (a.k == Val::Nil || b.k == Val::Nil) return a.k == b.k;
  if ((a.k == Val::Int || a.k == Val::Double) && (b.k == Val::Int || b.k == Val::Double)) {
    const double x = a.k == Val::Int ? static_cast<double>(a.i) : a.d, y = b.k == Val::Int ? static_cast<double>(b.i) : b.d;
    if (a.k == Val::Int && b.k == Val::Int) return a.i == b.i;
    return x == y;
  }
  if (a.k != b.k) return false;
  switch (a.k) {
    case Val::Bool: return a.b == b.b;
    case Val::Str:
    case Val::Bytes: return a.s == b.s;
    case Val::List:
      if (a.list.size() != b.list.size()) return false;
      for (size_t i = 0; i < a.list.size(); ++i)
        if (!equal(a.list[i], b.list[i])) return false;
      return true;
    case Val::Map: return to_text(a) == to_text(b);
    default: return false;
  }
}

// -1, 0, 1; or 2 when the values cannot be ordered (OTTL: such comparisons are false).
int order(const Val& a, const Val& b) {
  if ((a.k == Val::Int || a.k == Val::Double) && (b.k == Val::Int || b.k == Val::Double)) {
    if (a.k == Val::Int && b.k == Val::Int) return a.i < b.i ? -1 : a.i > b.i ? 1 : 0;
    const double x = a.k == Val::Int ? static_cast<double>(a.i) : a.d, y = b.k == Val::Int ? static_cast<double>(b.i) : b.d;
    return x < y ? -1 : x > y ? 1 : 0;
  }
  if (a.k == Val::Str && b.k == Val::Str) return a.s < b.s ? -1 : a.s > b.s ? 1 : 0;
  if (a.k == Val::Bool && b.k == Val::Bool) return a.b == b.b ? 0 : (a.b ? 1 : -1);
  return 2;
}

bool truthy(const Val& v) { return v.k == Val::Bool && v.b; }

const std::map<std::string, int64_t>& enums() {
  static const std::map<std::string, int64_t> m = [] {
    std::map<std::string, int64_t> e;
    const char* kinds[] = {"SPAN_KIND_UNSPECIFIED", "SPAN_KIND_INTERNAL", "SPAN_KIND_SERVER",
                           "SPAN_KIND_CLIENT", "SPAN_KIND_PRODUCER", "SPAN_KIND_CONSUMER"};
    for (int i = 0; i < 6; ++i) e[kinds[i]] = i;
    e["STATUS_CODE_UNSET"] = 0;
    e["STATUS_CODE_OK"] = 1;
    e["STATUS_CODE_ERROR"] = 2;
    e["AGGREGATION_TEMPORALITY_UNSPECIFIED"] = 0;
    e["AGGREGATION_TEMPORALITY_DELTA"] = 1;
    e["AGGREGATION_TEMPORALITY_CUMULATIVE"] = 2;
    const char* types[] = {"METRIC_DATA_TYPE_NONE", "METRIC_DATA_TYPE_GAUGE", "METRIC_DATA_TYPE_SUM", "METRIC_DATA_TYPE_HISTOGRAM",
                           "METRIC_DATA_TYPE_EXPONENTIAL_HISTOGRAM", "METRIC_DATA_TYPE_SUMMARY"};
    for (int i = 0; i < 6; ++i) e[types[i]] = i;
    for (int i = 0; i < om::kSeverity.count; ++i) e[om::kSeverity.names[i]] = i;
    return e;
  }();
  return m;
}

int metric_type(uint32_t data_field) {
  switch (data_field) {
    case 5: return 1;
    case 7: return 2;
    case 9: return 3;
    case 10: return 4;
    case 11: return 5;
    default: return 0;
  }
}

}  // namespace

// ---- expression nodes ---------------------------------------------------------------------------------

struct Node {
  enum Kind { Literal, Path, Call, ListLit, Not, And, Or, Cmp } kind = Literal;
  Val lit;
  // Path
  Ctx ctx = Ctx::Span;
  std::string field;               // "name", "attributes", "status.code", "trace_id.string", ...
  std::vector<std::string> keys;   // attributes["a"]["b"]
  // Call / list / operators
  std::string fn;
  std::vector<std::unique_ptr<Node>> kids;
  std::string op;
  mutable std::unique_ptr<std::regex> re;  // cached for IsMatch with a literal pattern
};

namespace {

pd::Msg* ctx_msg(const Env& e, Ctx c) {
  switch (c) {
    case Ctx::Resource: return e.resource;
    case Ctx::Scope: return e.scope;
    case Ctx::Span: return e.span;
    case Ctx::SpanEvent: return e.event;
    case Ctx::Metric: return e.metric;
    case Ctx::DataPoint: return e.datapoint;
    case Ctx::Log: return e.log;
    case Ctx::Profile: return e.profile;
  }
  return nullptr;
}

// Field numbers per message type for the scalar paths.
struct FieldRef {
  uint32_t num = 0;
  om::T type = om::T::String;
};

bool scalar_field(Ctx c, const pd::Msg* m, std::string_view name, FieldRef& out) {
  const om::Msg* t = m != nullptr ? m->type : nullptr;
  if (c == Ctx::DataPoint && (name == "value_int" || name == "value_double")) {
    out = {name == "value_int" ? 6u : 4u, name == "value_int" ? om::T::Sfixed64 : om::T::Double};
    return t == &om::NumberDP || t == &om::Exemplar;
  }
  if (t == nullptr) return false;
  if (name == "status.code" || name == "status.message") return false;  // handled separately
  const om::Field* f = om::by_name(*t, name);
  if (f == nullptr || f->type == om::T::Message || (f->flags & om::kRep)) return false;
  out = {f->num, f->type};
  return true;
}

Val read_scalar(const pd::Msg& m, const FieldRef& f) {
  const pd::Value* v = m.get(f.num);
  switch (f.type) {
    case om::T::String: return Val::str(std::string(m.str(f.num)));
    case om::T::Bytes:
    case om::T::Id: {
      Val x;
      x.k = Val::Bytes;
      x.s = std::string(m.str(f.num));
      return x;
    }
    case om::T::Bool: return Val::boolean(m.u(f.num) != 0);
    case om::T::Double: return v == nullptr ? Val::dbl(0) : Val::dbl(m.dbl(f.num));
    case om::T::Sint32: {
      const uint32_t z = static_cast<uint32_t>(m.u(f.num));
      return Val::integer(static_cast<int32_t>((z >> 1) ^ (0u - (z & 1))));
    }
    case om::T::Int32:
    case om::T::Enum: return Val::integer(static_cast<int32_t>(m.u(f.num)));
    default: return Val::integer(static_cast<int64_t>(m.u(f.num)));
  }
}

void write_scalar(pd::Msg& m, const FieldRef& f, const Val& v) {
  switch (f.type) {
    case om::T::String: m.set_str(f.num, to_text(v)); return;
    case om::T::Bytes:
    case om::T::Id: m.set_str(f.num, v.s); return;
    case om::T::Double: m.set_double(f.num, v.k == Val::Int ? static_cast<double>(v.i) : v.d); return;
    case om::T::Bool: m.set_u(f.num, truthy(v) ? 1 : 0); return;
    case om::T::Sint32: {
      const int32_t x = static_cast<int32_t>(v.k == Val::Double ? static_cast<int64_t>(v.d) : v.i);
      m.set_u(f.num, (static_cast<uint32_t>(x) << 1) ^ static_cast<uint32_t>(x >> 31));
      return;
    }
    default: m.set_u(f.num, static_cast<uint64_t>(v.k == Val::Double ? static_cast<int64_t>(v.d) : v.i)); return;
  }
}

std::string id_hex(std::string_view b) { return pd::hex(b); }

}  // namespace

// Reads a path. Attribute maps come back as live Map values.
static Val get_path(const Node& n, Env& env) {
  pd::Msg* m = ctx_msg(env, n.ctx);
  if (m == nullptr) return {};
  const std::string& f = n.field;
  if (f == "attributes" || f == "body" || f == "metadata") {
    pd::Msg* any = nullptr;
    pd::Attrs attrs;
    if (f == "body") {
      any = &m->sub(5);
    } else {
      attrs = f == "metadata" ? pd::Attrs{m, 12} : pd::attrs_of(m);
      if (!attrs) return {};
      if (n.keys.empty()) {
        Val v;
        v.k = Val::Map;
        v.map = attrs;
        return v;
      }
      any = attrs.find(n.keys[0]);
    }
    size_t start = f == "body" ? 0 : 1;
    for (size_t i = start; i < n.keys.size() && any != nullptr; ++i) {
      if (pd::any_type(*any) != pd::AnyType::Map) return {};
      any = pd::Attrs{&any->sub(6), 1}.find(n.keys[i]);
    }
    return from_any(any);
  }
  if (f == "status.code") return Val::integer(m->msg(15) != nullptr ? static_cast<int32_t>(m->msg(15)->u(3)) : 0);
  if (f == "status.message") return Val::str(m->msg(15) != nullptr ? std::string(m->msg(15)->str(2)) : "");
  if (f == "trace_id.string" || f == "span_id.string" || f == "parent_span_id.string") {
    const std::string base = f.substr(0, f.size() - 7);
    FieldRef fr;
    if (!scalar_field(n.ctx, m, base, fr)) return {};
    return Val::str(id_hex(m->str(fr.num)));
  }
  if (n.ctx == Ctx::Metric && f == "type") return Val::integer(metric_type(pd::metric_data_field(*m)));
  if (n.ctx == Ctx::Metric && (f == "aggregation_temporality" || f == "is_monotonic")) {
    const uint32_t d = pd::metric_data_field(*m);
    const pd::Msg* data = d != 0 ? m->msg(d) : nullptr;
    if (data == nullptr) return f == "is_monotonic" ? Val::boolean(false) : Val::integer(0);
    return f == "is_monotonic" ? Val::boolean(data->u(3) != 0) : Val::integer(static_cast<int64_t>(data->u(2)));
  }
  if (n.ctx == Ctx::DataPoint && (f == "value_int" || f == "value_double")) {
    if (m->type == &om::NumberDP) {
      if (f == "value_int") return m->has(6) ? Val::integer(static_cast<int64_t>(m->u(6))) : Val{};
      return m->has(4) ? Val::dbl(m->dbl(4)) : Val{};
    }
    return {};
  }
  FieldRef fr;
  if (!scalar_field(n.ctx, m, f, fr)) return {};
  return read_scalar(*m, fr);
}

static bool set_path(const Node& n, Env& env, const Val& v) {
  pd::Msg* m = ctx_msg(env, n.ctx);
  if (m == nullptr) return false;
  const std::string& f = n.field;
  if (f == "attributes" || f == "body" || f == "metadata") {
    if (f == "body" && n.keys.empty()) {
      to_any(v, m->sub(5));
      return true;
    }
    if (n.keys.empty()) {  // replace the whole map
      if (v.k != Val::Map) return false;
      pd::Attrs dst = f == "metadata" ? pd::Attrs{m, 12} : pd::attrs_of(m);
      if (!dst) return false;
      pd::Msg copy(&om::AnyValue);
      to_any(v, copy);  // snapshot first: the source may be this very map
      m->remove(dst.num);
      if (pd::Msg* kvl = copy.msg(6))
        for (pd::Value& e : kvl->f)
          if (e.num == 1 && e.m) {
            pd::Msg& kv = m->add_msg(dst.num);
            kv = *e.m;
          }
      return true;
    }
    pd::Attrs attrs = f == "body" ? pd::Attrs{} : (f == "metadata" ? pd::Attrs{m, 12} : pd::attrs_of(m));
    pd::Msg* any = nullptr;
    size_t i = 0;
    if (f == "body") {
      pd::Msg& body = m->sub(5);
      if (pd::any_type(body) != pd::AnyType::Map) {
        body.f.clear();
        body.add_msg(6);
      }
      attrs = pd::Attrs{&body.sub(6), 1};
    }
    if (!attrs) return false;
    for (; i + 1 < n.keys.size(); ++i) {  // nested maps, created as needed
      pd::Msg* next = attrs.find(n.keys[i]);
      if (next == nullptr || pd::any_type(*next) != pd::AnyType::Map) {
        next = &attrs.upsert(n.keys[i]);
        next->add_msg(6);
      }
      attrs = pd::Attrs{&next->sub(6), 1};
    }
    if (v.k == Val::Nil) {
      attrs.remove(n.keys[i]);
      return true;
    }
    Val copy = v;
    pd::Msg tmp(&om::AnyValue);
    to_any(copy, tmp);
    any = &attrs.upsert(n.keys[i]);
    *any = tmp;
    return true;
  }
  if (f == "status.code" || f == "status.message") {
    pd::Msg& st = m->sub(15);
    if (f == "status.code") st.set_u(3, static_cast<uint64_t>(v.k == Val::Int ? v.i : 0));
    else st.set_str(2, to_text(v));
    return true;
  }
  if (f == "trace_id.string" || f == "span_id.string" || f == "parent_span_id.string") {
    FieldRef fr;
    if (!scalar_field(n.ctx, m, f.substr(0, f.size() - 7), fr)) return false;
    std::string bytes;
    const std::string& h = v.s;
    for (size_t i = 0; i + 1 < h.size(); i += 2) bytes.push_back(static_cast<char>(std::stoi(h.substr(i, 2), nullptr, 16)));
    m->set_str(fr.num, bytes);
    return true;
  }
  if (n.ctx == Ctx::DataPoint && (f == "value_int" || f == "value_double")) {
    if (m->type != &om::NumberDP) return false;
    m->remove(4);
    m->remove(6);
    if (f == "value_int") m->add(6, pb::kI64).v = static_cast<uint64_t>(v.k == Val::Double ? static_cast<int64_t>(v.d) : v.i);
    else m->set_double(4, v.k == Val::Int ? static_cast<double>(v.i) : v.d);
    return true;
  }
  FieldRef fr;
  if (!scalar_field(n.ctx, m, f, fr)) return false;
  write_scalar(*m, fr, v);
  return true;
}

// ---- parser ---------------------------------------------------------------------------------------------

namespace {

struct Tok {
  enum K { End, Ident, Str, Num, Op, LParen, RParen, LBrack, RBrack, Comma, Dot } k = End;
  std::string text;
};

class Lexer {
 public:
  explicit Lexer(std::string_view s) : s_(s) {}
  bool next(Tok& t, std::string& err) {
    while (i_ < s_.size() && std::isspace(static_cast<unsigned char>(s_[i_]))) ++i_;
    t = Tok{};
    if (i_ >= s_.size()) return true;
    const char c = s_[i_];
    if (c == '"' || c == '\'') {
      const char q = c;
      ++i_;
      while (i_ < s_.size() && s_[i_] != q) {
        if (s_[i_] == '\\' && i_ + 1 < s_.size()) {
          ++i_;
          const char e = s_[i_];
          t.text.push_back(e == 'n' ? '\n' : e == 't' ? '\t' : e);
        } else {
          t.text.push_back(s_[i_]);
        }
        ++i_;
      }
      if (i_ >= s_.size()) {
        err = "unterminated string";
        return false;
      }
      ++i_;
      t.k = Tok::Str;
      return true;
    }
    if (std::isdigit(static_cast<unsigned char>(c)) || (c == '-' && i_ + 1 < s_.size() && std::isdigit(static_cast<unsigned char>(s_[i_ + 1])))) {
      size_t j = i_ + 1;
      while (j < s_.size() && (std::isalnum(static_cast<unsigned char>(s_[j])) || s_[j] == '.' || s_[j] == 'x')) ++j;
      t.k = Tok::Num;
      t.text = std::string(s_.substr(i_, j - i_));
      i_ = j;
      return true;
    }
    if (std::isalpha(static_cast<unsigned char>(c)) || c == '_') {
      size_t j = i_;
      while (j < s_.size() && (std::isalnum(static_cast<unsigned char>(s_[j])) || s_[j] == '_')) ++j;
      t.k = Tok::Ident;
      t.text = std::string(s_.substr(i_, j - i_));
      i_ = j;
      return true;
    }
    static const char* ops[] = {"==", "!=", "<=", ">=", "<", ">", "="};
    for (const char* op : ops) {
      const size_t n = std::strlen(op);
      if (s_.substr(i_, n) == op) {
        t.k = Tok::Op;
        t.text = op;
        i_ += n;
        return true;
      }
    }
    ++i_;
    switch (c) {
      case '(': t.k = Tok::LParen; return true;
      case ')': t.k = Tok::RParen; return true;
      case '[': t.k = Tok::LBrack; return true;
      case ']': t.k = Tok::RBrack; return true;
      case ',': t.k = Tok::Comma; return true;
      case '.': t.k = Tok::Dot; return true;
      default: err = std::string("unexpected character '") + c + "'"; return false;
    }
  }

 private:
  std::string_view s_;
  size_t i_ = 0;
};

class Parser {
 public:
  Parser(std::string_view s, Ctx ctx) : lex_(s), ctx_(ctx) {}
  bool start(std::string& err) { return advance(err); }
  const Tok& peek() const { return tok_; }
  bool advance(std::string& err) { return lex_.next(tok_, err); }

  std::unique_ptr<Node> condition(std::string& err) { return or_expr(err); }

  std::unique_ptr<Node> or_expr(std::string& err) {
    auto l = and_expr(err);
    while (l && tok_.k == Tok::Ident && tok_.text == "or") {
      if (!advance(err)) return nullptr;
      auto r = and_expr(err);
      if (!r) return nullptr;
      auto n = std::make_unique<Node>();
      n->kind = Node::Or;
      n->kids.push_back(std::move(l));
      n->kids.push_back(std::move(r));
      l = std::move(n);
    }
    return l;
  }
  std::unique_ptr<Node> and_expr(std::string& err) {
    auto l = not_expr(err);
    while (l && tok_.k == Tok::Ident && tok_.text == "and") {
      if (!advance(err)) return nullptr;
      auto r = not_expr(err);
      if (!r) return nullptr;
      auto n = std::make_unique<Node>();
      n->kind = Node::And;
      n->kids.push_back(std::move(l));
      n->kids.push_back(std::move(r));
      l = std::move(n);
    }
    return l;
  }
  std::unique_ptr<Node> not_expr(std::string& err) {
    if (tok_.k == Tok::Ident && tok_.text == "not") {
      if (!advance(err)) return nullptr;
      auto inner = not_expr(err);
      if (!inner) return nullptr;
      auto n = std::make_unique<Node>();
      n->kind = Node::Not;
      n->kids.push_back(std::move(inner));
      return n;
    }
    auto l = value(err);
    if (!l) return nullptr;
    if (tok_.k == Tok::Op && tok_.text != "=") {
      auto n = std::make_unique<Node>();
      n->kind = Node::Cmp;
      n->op = tok_.text;
      if (!advance(err)) return nullptr;
      auto r = value(err);
      if (!r) return nullptr;
      n->kids.push_back(std::move(l));
      n->kids.push_back(std::move(r));
      return n;
    }
    return l;
  }

  std::unique_ptr<Node> value(std::string& err) {
    auto n = std::make_unique<Node>();
    switch (tok_.k) {
      case Tok::Str:
        n->lit = Val::str(tok_.text);
        return advance(err) ? std::move(n) : nullptr;
      case Tok::Num: {
        const std::string& t = tok_.text;
        if (t.find('.') != std::string::npos || t.find('e') != std::string::npos) {
          n->lit = Val::dbl(std::strtod(t.c_str(), nullptr));
        } else {
          int64_t v = 0;
          const int base = t.rfind("0x", 0) == 0 ? 16 : 10;
          std::from_chars(t.data() + (base == 16 ? 2 : 0), t.data() + t.size(), v, base);
          n->lit = Val::integer(v);
        }
        return advance(err) ? std::move(n) : nullptr;
      }
      case Tok::LParen: {
        if (!advance(err)) return nullptr;
        auto inner = condition(err);
        if (!inner) return nullptr;
        if (tok_.k != Tok::RParen) {
          err = "expected ')'";
          return nullptr;
        }
        return advance(err) ? std::move(inner) : nullptr;
      }
      case Tok::LBrack: {
        n->kind = Node::ListLit;
        if (!advance(err)) return nullptr;
        while (tok_.k != Tok::RBrack) {
          auto e = value(err);
          if (!e) return nullptr;
          n->kids.push_back(std::move(e));
          if (tok_.k == Tok::Comma && !advance(err)) return nullptr;
          if (tok_.k == Tok::End) {
            err = "unterminated list";
            return nullptr;
          }
        }
        return advance(err) ? std::move(n) : nullptr;
      }
      case Tok::Ident: {
        const std::string id = tok_.text;
        if (!advance(err)) return nullptr;
        if (id == "true" || id == "false") {
          n->lit = Val::boolean(id == "true");
          return n;
        }
        if (id == "nil") return n;
        if (tok_.k == Tok::LParen) return call(id, err);
        if (auto it = enums().find(id); it != enums().end()) {
          n->lit = Val::integer(it->second);
          return n;
        }
        return path(id, err);
      }
      default:
        err = tok_.k == Tok::End ? "unexpected end of expression" : "unexpected '" + tok_.text + "'";
        return nullptr;
    }
  }

  std::unique_ptr<Node> call(const std::string& name, std::string& err) {
    auto n = std::make_unique<Node>();
    n->kind = Node::Call;
    n->fn = name;
    if (!advance(err)) return nullptr;  // past '('
    while (tok_.k != Tok::RParen) {
      // named arguments ("pattern = ...") are accepted positionally
      if (tok_.k == Tok::Ident) {
        Lexer save = lex_;
        Tok saved = tok_;
        Tok t2;
        std::string e2;
        if (lex_.next(t2, e2) && t2.k == Tok::Op && t2.text == "=") {
          if (!advance(err)) return nullptr;
        } else {
          lex_ = save;
          tok_ = saved;
        }
      }
      auto a = condition(err);
      if (!a) return nullptr;
      n->kids.push_back(std::move(a));
      if (tok_.k == Tok::Comma) {
        if (!advance(err)) return nullptr;
      } else if (tok_.k != Tok::RParen) {
        err = "expected ',' or ')' in call to " + name;
        return nullptr;
      }
    }
    return advance(err) ? std::move(n) : nullptr;
  }

  std::unique_ptr<Node> path(const std::string& first, std::string& err) {
    std::vector<std::string> parts{first};
    while (tok_.k == Tok::Dot) {
      if (!advance(err)) return nullptr;
      if (tok_.k != Tok::Ident) {
        err = "expected a name after '.'";
        return nullptr;
      }
      parts.push_back(tok_.text);
      if (!advance(err)) return nullptr;
    }
    auto n = std::make_unique<Node>();
    n->kind = Node::Path;
    n->ctx = ctx_;
    size_t i = 0;
    Ctx c;
    if (parts.size() > 1 && ctx_from_name(parts[0], c)) {
      n->ctx = c;
      i = 1;
    }
    std::string field;
    for (; i < parts.size(); ++i) field += (field.empty() ? "" : ".") + parts[i];
    n->field = field;
    while (tok_.k == Tok::LBrack) {
      if (!advance(err)) return nullptr;
      if (tok_.k != Tok::Str) {
        err = "expected a string key in []";
        return nullptr;
      }
      n->keys.push_back(tok_.text);
      if (!advance(err)) return nullptr;
      if (tok_.k != Tok::RBrack) {
        err = "expected ']'";
        return nullptr;
      }
      if (!advance(err)) return nullptr;
    }
    if (field.empty()) {
      err = "empty path";
      return nullptr;
    }
    return n;
  }

  Lexer lex_;
  Tok tok_;
  Ctx ctx_;
};

}  // namespace

// ---- evaluation ---------------------------------------------------------------------------------------

static Val eval(const Node& n, Env& env);

// A compiled pattern: cached on the node when the pattern is a literal, compiled into tmp otherwise.
static const std::regex* regex_of(const Node& pattern_node, const Val& pattern, std::regex& tmp, Env& env) {
  try {
    if (pattern_node.kind == Node::Literal) {
      if (!pattern_node.re) pattern_node.re = std::make_unique<std::regex>(pattern.s, std::regex::ECMAScript);
      return pattern_node.re.get();
    }
    tmp = std::regex(pattern.s, std::regex::ECMAScript);
    return &tmp;
  } catch (const std::regex_error&) {
    env.error = "invalid regular expression '" + pattern.s + "'";
    return nullptr;
  }
}

static bool glob_match(std::string_view pat, std::string_view s) {
  size_t p = 0, i = 0, star = std::string_view::npos, mark = 0;
  while (i < s.size()) {
    if (p < pat.size() && (pat[p] == '?' || pat[p] == s[i])) {
      ++p;
      ++i;
    } else if (p < pat.size() && pat[p] == '*') {
      star = p++;
      mark = i;
    } else if (star != std::string_view::npos) {
      p = star + 1;
      i = ++mark;
    } else {
      return false;
    }
  }
  while (p < pat.size() && pat[p] == '*') ++p;
  return p == pat.size();
}

static Val call_converter(const Node& n, Env& env) {
  std::vector<Val> a;
  for (const auto& k : n.kids) a.push_back(eval(*k, env));
  auto need = [&](size_t c) {
    if (a.size() < c) {
      env.error = n.fn + " needs " + std::to_string(c) + " arguments";
      return false;
    }
    return true;
  };
  const std::string& f = n.fn;
  if (f == "IsMatch") {
    if (!need(2)) return {};
    if (a[0].k == Val::Nil) return Val::boolean(false);
    std::regex tmp;
    const std::regex* re = regex_of(*n.kids[1], a[1], tmp, env);
    if (re == nullptr) return {};
    return Val::boolean(std::regex_search(to_text(a[0]), *re));
  }
  if (f == "Concat") {
    if (!need(2)) return {};
    std::string out;
    for (size_t i = 0; i < a[0].list.size(); ++i) out += (i ? a[1].s : "") + to_text(a[0].list[i]);
    return Val::str(out);
  }
  if (f == "Len") {
    if (!need(1)) return {};
    if (a[0].k == Val::List) return Val::integer(static_cast<int64_t>(a[0].list.size()));
    if (a[0].k == Val::Map) return Val::integer(static_cast<int64_t>(a[0].map ? a[0].map.size() : 0));
    return Val::integer(static_cast<int64_t>(to_text(a[0]).size()));
  }
  if (f == "Int") {
    if (!need(1)) return {};
    if (a[0].k == Val::Int) return a[0];
    if (a[0].k == Val::Double) return Val::integer(static_cast<int64_t>(a[0].d));
    if (a[0].k == Val::Bool) return Val::integer(a[0].b);
    int64_t v;
    const std::string t = to_text(a[0]);
    const auto r = std::from_chars(t.data(), t.data() + t.size(), v);
    return r.ec == std::errc() && r.ptr == t.data() + t.size() ? Val::integer(v) : Val{};
  }
  if (f == "Double") {
    if (!need(1)) return {};
    if (a[0].k == Val::Double) return a[0];
    if (a[0].k == Val::Int) return Val::dbl(static_cast<double>(a[0].i));
    const std::string t = to_text(a[0]);
    char* end = nullptr;
    const double d = std::strtod(t.c_str(), &end);
    return !t.empty() && end == t.c_str() + t.size() ? Val::dbl(d) : Val{};
  }
  if (f == "String") return need(1) ? (a[0].k == Val::Nil ? Val{} : Val::str(to_text(a[0]))) : Val{};
  if (f == "ToLowerCase" || f == "ToUpperCase") {
    if (!need(1)) return {};
    std::string s = to_text(a[0]);
    for (char& c : s) c = static_cast<char>(f == "ToLowerCase" ? std::tolower(static_cast<unsigned char>(c)) : std::toupper(static_cast<unsigned char>(c)));
    return Val::str(s);
  }
  if (f == "Substring") {
    if (!need(3)) return {};
    const std::string s = to_text(a[0]);
    if (a[1].i < 0 || a[2].i < 0 || static_cast<size_t>(a[1].i + a[2].i) > s.size()) {
      env.error = "Substring out of range";
      return {};
    }
    return Val::str(s.substr(static_cast<size_t>(a[1].i), static_cast<size_t>(a[2].i)));
  }
  if (f == "HasPrefix" || f == "HasSuffix") {
    if (!need(2)) return {};
    const std::string s = to_text(a[0]), p = to_text(a[1]);
    const bool ok = f == "HasPrefix" ? s.rfind(p, 0) == 0 : (s.size() >= p.size() && s.compare(s.size() - p.size(), p.size(), p) == 0);
    return Val::boolean(ok);
  }
  if (f == "Split") {
    if (!need(2)) return {};
    Val out;
    out.k = Val::List;
    const std::string s = to_text(a[0]), sep = to_text(a[1]);
    size_t start = 0;
    while (!sep.empty()) {
      const size_t k = s.find(sep, start);
      out.list.push_back(Val::str(s.substr(start, k == std::string::npos ? std::string::npos : k - start)));
      if (k == std::string::npos) break;
      start = k + sep.size();
    }
    return out;
  }
  if (f == "IsString") return Val::boolean(need(1) && a[0].k == Val::Str);
  if (f == "IsInt") return Val::boolean(need(1) && a[0].k == Val::Int);
  if (f == "IsDouble") return Val::boolean(need(1) && a[0].k == Val::Double);
  if (f == "IsBool") return Val::boolean(need(1) && a[0].k == Val::Bool);
  if (f == "IsMap") return Val::boolean(need(1) && a[0].k == Val::Map);
  if (f == "IsList") return Val::boolean(need(1) && a[0].k == Val::List);
  if (f == "TraceID" || f == "SpanID") {
    if (!need(1)) return {};
    Val v;
    v.k = Val::Bytes;
    if (a[0].k == Val::Bytes) v.s = a[0].s;
    else {
      const std::string h = to_text(a[0]);
      for (size_t i = 0; i + 1 < h.size(); i += 2) v.s.push_back(static_cast<char>(std::stoi(h.substr(i, 2), nullptr, 16)));
    }
    return v;
  }
  env.error = "unknown function " + f;
  return {};
}

static Val eval(const Node& n, Env& env) {
  switch (n.kind) {
    case Node::Literal: return n.lit;
    case Node::Path: return get_path(n, env);
    case Node::ListLit: {
      Val v;
      v.k = Val::List;
      for (const auto& k : n.kids) v.list.push_back(eval(*k, env));
      return v;
    }
    case Node::Call: return call_converter(n, env);
    case Node::Not: return Val::boolean(!truthy(eval(*n.kids[0], env)));
    case Node::And: return Val::boolean(truthy(eval(*n.kids[0], env)) && truthy(eval(*n.kids[1], env)));
    case Node::Or: return Val::boolean(truthy(eval(*n.kids[0], env)) || truthy(eval(*n.kids[1], env)));
    case Node::Cmp: {
      const Val a = eval(*n.kids[0], env), b = eval(*n.kids[1], env);
      if (n.op == "==") return Val::boolean(equal(a, b));
      if (n.op == "!=") return Val::boolean(!equal(a, b));
      const int o = order(a, b);
      if (o == 2) return Val::boolean(false);
      if (n.op == "<") return Val::boolean(o < 0);
      if (n.op == "<=") return Val::boolean(o <= 0);
      if (n.op == ">") return Val::boolean(o > 0);
      return Val::boolean(o >= 0);
    }
  }
  return {};
}

// ---- public API --------------------------------------------------------------------------------------

Condition::Condition() = default;
Condition::~Condition() = default;
Condition::Condition(Condition&&) noexcept = default;
Condition& Condition::operator=(Condition&&) noexcept = default;

bool Condition::parse(std::string_view text, Ctx ctx, std::string& err) {
  Parser p(text, ctx);
  if (!p.start(err)) return false;
  root_ = p.condition(err);
  if (!root_) return false;
  if (p.peek().k != Tok::End) {
    err = "unexpected '" + p.peek().text + "' after the condition";
    root_.reset();
    return false;
  }
  return true;
}

bool Condition::eval(Env& env) const {
  env.error.clear();
  const bool r = truthy(ottl::eval(*root_, env));
  return env.error.empty() ? r : false;
}

bool Condition::string_equals(Ctx ctx, std::string_view field, std::string& text, std::string* key) const {
  if (!root_ || root_->kind != Node::Cmp || root_->op != "==") return false;
  const auto& path = *root_->kids[0];
  const auto& rhs = *root_->kids[1];
  if (path.kind != Node::Path || path.ctx != ctx || path.field != field || path.keys.size() != (key ? 1u : 0u) ||
      rhs.kind != Node::Literal || rhs.lit.k != Val::Str) return false;
  if (key) *key = path.keys.front();
  text = rhs.lit.s;
  return true;
}

bool Condition::integer_below(Ctx ctx, std::string_view field, int64_t& threshold) const {
  if (!root_ || root_->kind != Node::Cmp || root_->op != "<") return false;
  const auto& path = *root_->kids[0];
  const auto& rhs = *root_->kids[1];
  if (path.kind != Node::Path || path.ctx != ctx || path.field != field || !path.keys.empty() ||
      rhs.kind != Node::Literal || rhs.lit.k != Val::Int) return false;
  threshold = rhs.lit.i;
  return true;
}

bool Statement::attribute_copy(Ctx ctx, std::string& target, std::string& source) const {
  if (where_ || editor_ != "set" || args_.size() != 2) return false;
  for (const auto& arg : args_)
    if (arg->kind != Node::Path || arg->ctx != ctx || arg->field != "attributes" || arg->keys.size() != 1) return false;
  target = args_[0]->keys.front();
  source = args_[1]->keys.front();
  return true;
}

Statement::Statement() = default;
Statement::~Statement() = default;
Statement::Statement(Statement&&) noexcept = default;
Statement& Statement::operator=(Statement&&) noexcept = default;

bool Statement::parse(std::string_view text, Ctx ctx, std::string& err) {
  static const char* kEditors[] = {"set", "delete_key", "delete_matching_keys", "keep_keys", "keep_matching_keys",
                                   "replace_pattern", "replace_all_patterns", "replace_match", "replace_all_matches",
                                   "truncate_all", "limit", "merge_maps"};
  ctx_ = ctx;
  Parser p(text, ctx);
  if (!p.start(err)) return false;
  if (p.peek().k != Tok::Ident) {
    err = "a statement starts with an editor function";
    return false;
  }
  editor_ = p.peek().text;
  if (std::find_if(std::begin(kEditors), std::end(kEditors), [&](const char* e) { return editor_ == e; }) == std::end(kEditors)) {
    err = "unknown editor " + editor_;
    return false;
  }
  if (!p.advance(err)) return false;
  if (p.peek().k != Tok::LParen) {
    err = "expected '(' after " + editor_;
    return false;
  }
  auto call = p.call(editor_, err);
  if (!call) return false;
  args_ = std::move(call->kids);
  if (p.peek().k == Tok::Ident && p.peek().text == "where") {
    if (!p.advance(err)) return false;
    where_ = p.condition(err);
    if (!where_) return false;
  }
  if (p.peek().k != Tok::End) {
    err = "unexpected '" + p.peek().text + "' after the statement";
    return false;
  }
  const size_t want = editor_ == "set" || editor_ == "delete_key" || editor_ == "delete_matching_keys" ||
                              editor_ == "keep_keys" || editor_ == "keep_matching_keys" || editor_ == "truncate_all"
                          ? 2
                          : editor_ == "limit" || editor_ == "merge_maps" || editor_ == "replace_pattern" ||
                                    editor_ == "replace_match" || editor_ == "replace_all_matches"
                                ? 3
                                : 4;
  if (args_.size() < want && !(editor_ == "limit" && args_.size() == 2)) {
    err = editor_ + " needs " + std::to_string(want) + " arguments";
    return false;
  }
  if ((editor_ == "set" || editor_ == "replace_pattern" || editor_ == "replace_match") && args_[0]->kind != Node::Path) {
    err = editor_ + ": the first argument must be a path";
    return false;
  }
  return true;
}

bool Statement::run(Env& env) const {
  env.error.clear();
  if (where_ && !truthy(ottl::eval(*where_, env))) return env.error.empty();
  if (!env.error.empty()) return false;
  const std::string& e = editor_;
  auto map_arg = [&](size_t i) -> pd::Attrs {
    const Val v = ottl::eval(*args_[i], env);
    return v.k == Val::Map ? v.map : pd::Attrs{};
  };
  if (e == "set") {
    const Val v = ottl::eval(*args_[1], env);
    if (!env.error.empty()) return false;
    if (v.k == Val::Nil) return true;  // OTTL: setting nil is a no-op
    set_path(*args_[0], env, v);
    return true;
  }
  if (e == "delete_key") {
    if (pd::Attrs m = map_arg(0)) m.remove(to_text(ottl::eval(*args_[1], env)));
    return env.error.empty();
  }
  if (e == "delete_matching_keys" || e == "keep_matching_keys") {
    pd::Attrs m = map_arg(0);
    if (!m) return true;
    const Val pat = ottl::eval(*args_[1], env);
    std::regex tmp;
    const std::regex* re = regex_of(*args_[1], pat, tmp, env);
    if (re == nullptr) return false;
    const bool keep = e == "keep_matching_keys";
    m.remove_if([&](std::string_view k, const pd::Msg&) { return std::regex_search(std::string(k), *re) != keep; });
    return true;
  }
  if (e == "keep_keys") {
    pd::Attrs m = map_arg(0);
    const Val keys = ottl::eval(*args_[1], env);
    if (!m) return true;
    m.remove_if([&](std::string_view k, const pd::Msg&) {
      for (const Val& x : keys.list)
        if (x.s == k) return false;
      return true;
    });
    return true;
  }
  if (e == "truncate_all") {
    pd::Attrs m = map_arg(0);
    const Val lim = ottl::eval(*args_[1], env);
    if (!m || lim.k != Val::Int || lim.i < 0) return lim.k == Val::Int;
    m.for_each([&](std::string_view, pd::Msg& v) {
      if (pd::any_type(v) == pd::AnyType::Str && v.str(1).size() > static_cast<size_t>(lim.i))
        pd::any_set_str(v, v.str(1).substr(0, static_cast<size_t>(lim.i)));
    });
    return true;
  }
  if (e == "limit") {
    pd::Attrs m = map_arg(0);
    const Val lim = ottl::eval(*args_[1], env);
    const Val prio = args_.size() > 2 ? ottl::eval(*args_[2], env) : Val{};
    if (!m || lim.k != Val::Int) return true;
    size_t kept = 0;
    std::vector<std::string> keep;
    for (const Val& p : prio.list)
      if (m.find(p.s) != nullptr && kept < static_cast<size_t>(lim.i)) {
        keep.push_back(p.s);
        ++kept;
      }
    m.for_each([&](std::string_view k, pd::Msg&) {
      if (kept < static_cast<size_t>(lim.i) && std::find(keep.begin(), keep.end(), k) == keep.end()) {
        keep.emplace_back(k);
        ++kept;
      }
    });
    m.remove_if([&](std::string_view k, const pd::Msg&) { return std::find(keep.begin(), keep.end(), k) == keep.end(); });
    return true;
  }
  if (e == "merge_maps") {
    pd::Attrs dst = map_arg(0);
    const Val src = ottl::eval(*args_[1], env);
    const std::string strategy = to_text(ottl::eval(*args_[2], env));
    if (!dst || src.k != Val::Map || !src.map) return true;
    std::vector<std::pair<std::string, pd::Msg>> items;
    src.map.for_each([&](std::string_view k, pd::Msg& v) { items.emplace_back(std::string(k), v); });
    for (auto& [k, v] : items) {
      const bool exists = dst.find(k) != nullptr;
      if ((strategy == "insert" && exists) || (strategy == "update" && !exists)) continue;
      dst.upsert(k) = v;
    }
    return true;
  }
  if (e == "replace_pattern" || e == "replace_match") {
    const Val target = ottl::eval(*args_[0], env);
    if (target.k != Val::Str) return true;
    const Val pat = ottl::eval(*args_[1], env), rep = ottl::eval(*args_[2], env);
    std::string out;
    if (e == "replace_match") {
      if (!glob_match(pat.s, target.s)) return true;
      out = rep.s;
    } else {
      std::regex tmp;
      const std::regex* re = regex_of(*args_[1], pat, tmp, env);
      if (re == nullptr) return false;
      out = std::regex_replace(target.s, *re, rep.s);
    }
    set_path(*args_[0], env, Val::str(out));
    return true;
  }
  if (e == "replace_all_patterns" || e == "replace_all_matches") {
    pd::Attrs m = map_arg(0);
    if (!m) return true;
    const bool keys_mode = e == "replace_all_patterns" && to_text(ottl::eval(*args_[1], env)) == "key";
    const size_t pi = e == "replace_all_patterns" ? 2 : 1;
    const Val pat = ottl::eval(*args_[pi], env), rep = ottl::eval(*args_[pi + 1], env);
    std::regex re;
    if (e == "replace_all_patterns") {
      try {
        re = std::regex(pat.s);
      } catch (...) {
        env.error = "invalid regular expression '" + pat.s + "'";
        return false;
      }
    }
    if (keys_mode) {
      std::vector<std::pair<std::string, pd::Msg>> items;
      m.for_each([&](std::string_view k, pd::Msg& v) { items.emplace_back(std::regex_replace(std::string(k), re, rep.s), v); });
      m.owner->remove(m.num);
      for (auto& [k, v] : items) m.upsert(k) = v;
      return true;
    }
    m.for_each([&](std::string_view, pd::Msg& v) {
      if (pd::any_type(v) != pd::AnyType::Str) return;
      const std::string s(v.str(1));
      if (e == "replace_all_matches") {
        if (glob_match(pat.s, s)) pd::any_set_str(v, rep.s);
      } else {
        pd::any_set_str(v, std::regex_replace(s, re, rep.s));
      }
    });
    return true;
  }
  env.error = "unknown editor " + e;
  return false;
}

bool infer_context(std::string_view s, Ctx& out) {
  static const std::pair<const char*, Ctx> kOrder[] = {{"datapoint.", Ctx::DataPoint}, {"spanevent.", Ctx::SpanEvent},
                                                       {"log.", Ctx::Log},             {"span.", Ctx::Span},
                                                       {"metric.", Ctx::Metric},       {"profile.", Ctx::Profile},
                                                       {"scope.", Ctx::Scope},         {"instrumentation_scope.", Ctx::Scope},
                                                       {"resource.", Ctx::Resource}};
  for (const auto& [prefix, c] : kOrder) {
    for (size_t pos = s.find(prefix); pos != std::string_view::npos; pos = s.find(prefix, pos + 1)) {
      const bool word_start = pos == 0 || !(std::isalnum(static_cast<unsigned char>(s[pos - 1])) || s[pos - 1] == '_' || s[pos - 1] == '.');
      if (word_start) {
        out = c;
        return true;
      }
    }
  }
  return false;
}

}  // namespace otl::ottl
