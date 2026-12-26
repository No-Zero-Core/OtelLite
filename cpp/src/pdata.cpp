#include "pdata.hpp"

#include <charconv>
#include <cmath>
#include <cstring>

#include "proto.hpp"

namespace otl::pd {

Msg::Msg(const Msg& o) : type(o.type) {
  f.reserve(o.f.size());
  for (const Value& v : o.f) {
    Value c;
    c.num = v.num;
    c.wire = v.wire;
    c.key_offset = v.key_offset;
    c.key_size = v.key_size;
    c.v = v.v;
    c.s = v.s;
    if (v.m) c.m = std::make_unique<Msg>(*v.m);
    f.push_back(std::move(c));
  }
}

Msg& Msg::operator=(const Msg& o) {
  if (this != &o) {
    Msg tmp(o);
    *this = std::move(tmp);
  }
  return *this;
}

Value* Msg::get(uint32_t num) {
  for (size_t i = f.size(); i-- > 0;)
    if (f[i].num == num) return &f[i];
  return nullptr;
}
const Value* Msg::get(uint32_t num) const { return const_cast<Msg*>(this)->get(num); }
Msg* Msg::msg(uint32_t num) {
  Value* v = get(num);
  return v != nullptr ? v->m.get() : nullptr;
}
const Msg* Msg::msg(uint32_t num) const { return const_cast<Msg*>(this)->msg(num); }

Msg& Msg::sub(uint32_t num) {
  if (Msg* m = msg(num)) return *m;
  return add_msg(num);
}

size_t Msg::count(uint32_t num) const {
  size_t n = 0;
  for (const Value& v : f) n += v.num == num;
  return n;
}

void Msg::remove(uint32_t num) {
  size_t w = 0;
  for (size_t i = 0; i < f.size(); ++i)
    if (f[i].num != num) {
      if (w != i) f[w] = std::move(f[i]);
      ++w;
    }
  f.resize(w);
}

Value& Msg::add(uint32_t num, uint8_t wire) {
  Value& v = f.emplace_back();
  v.num = num;
  v.wire = wire;
  return v;
}

Msg& Msg::add_msg(uint32_t num) {
  const om::Field* fd = type != nullptr ? om::by_num(*type, num) : nullptr;
  Value& v = add(num, pb::kLen);
  v.m = std::make_unique<Msg>(fd != nullptr ? fd->msg : nullptr);
  return *v.m;
}

std::string_view Msg::str(uint32_t num) const {
  const Value* v = get(num);
  return v != nullptr && v->wire == pb::kLen && !v->m ? std::string_view(v->s) : std::string_view();
}

uint64_t Msg::u(uint32_t num) const {
  const Value* v = get(num);
  return v != nullptr && v->wire != pb::kLen ? v->v : 0;
}

double Msg::dbl(uint32_t num) const {
  const uint64_t b = u(num);
  double d;
  std::memcpy(&d, &b, 8);
  return d;
}

void Msg::set_str(uint32_t num, std::string_view s) {
  remove(num);
  add(num, pb::kLen).s = std::string(s);
}

void Msg::set_u(uint32_t num, uint64_t v) {
  const om::Field* fd = type != nullptr ? om::by_num(*type, num) : nullptr;
  const uint8_t wire = fd != nullptr ? om::wire_of(fd->type) : pb::kVarint;
  remove(num);
  add(num, wire).v = v;
}

void Msg::set_double(uint32_t num, double d) {
  uint64_t b;
  std::memcpy(&b, &d, 8);
  remove(num);
  add(num, pb::kI64).v = b;
}

// ---- decode / encode --------------------------------------------------------------------------------

namespace {

// Index a canonical key/value pair. Alternate field order, duplicate fields and
// extensions retain the general decoder's normal protobuf semantics.
bool defer_attribute(const pb::Field& fld, Value& v) {
  std::string_view key;
  pb::Field val;
  if (!pb::key_value(fld, key, val) || key.size() > UINT16_MAX) return false;
  v.key_offset = static_cast<uint8_t>(key.data() - reinterpret_cast<const char*>(fld.data));
  v.key_size = static_cast<uint16_t>(key.size());
  v.s.assign(reinterpret_cast<const char*>(fld.data), fld.payload_size());
  return true;
}

bool decode_into(const om::Msg* type, const uint8_t* p, const uint8_t* end, Msg& out, int depth, std::string* err,
                 bool lazy, const size_t* record_extra = nullptr) {
  if (depth > om::kMaxDepth) {
    if (err) *err = "nesting too deep";
    return false;
  }
  out.type = type;
  if (type == &om::Span || type == &om::LogRecord)
    out.f.reserve(std::min<size_t>(24, static_cast<size_t>(end - p) / 12));
  else if (type == &om::KeyValue) out.f.reserve(2);
  pb::Field fld;
  while (p < end) {
    if (!pb::next_field(p, end, fld)) {
      if (err) *err = "malformed protobuf";
      return false;
    }
    Value& v = out.add(fld.number, fld.wire_type);
    const om::Field* fd = type != nullptr ? om::by_num(*type, fld.number) : nullptr;
    switch (fld.wire_type) {
      case pb::kVarint: v.v = fld.value; break;
      case pb::kI64: {
        uint64_t x = 0;
        for (int i = 7; i >= 0; --i) x = (x << 8) | fld.data[i];
        v.v = x;
        break;
      }
      case pb::kI32: {
        uint32_t x = 0;
        for (int i = 3; i >= 0; --i) x = (x << 8) | fld.data[i];
        v.v = x;
        break;
      }
      case pb::kLen:
        if (fd != nullptr && fd->type == om::T::Message) {
          if (record_extra && (fd->msg == &om::Span || fd->msg == &om::LogRecord)) {
            v.s.reserve(fld.payload_size() + *record_extra);
            v.s.assign(pb::payload(fld));
            break;
          }
          if (lazy && fd->msg == &om::KeyValue && (type == &om::Span || type == &om::LogRecord) && defer_attribute(fld, v)) break;
          v.m = std::make_unique<Msg>(fd->msg);
          if (!decode_into(fd->msg, fld.data, fld.end, *v.m, depth + 1, err, lazy, record_extra)) return false;
        } else {
          v.s.assign(reinterpret_cast<const char*>(fld.data), fld.payload_size());
        }
        break;
    }
  }
  return true;
}

void put_varint(std::string& out, uint64_t v) {
  while (v >= 0x80) {
    out.push_back(static_cast<char>(v | 0x80));
    v >>= 7;
  }
  out.push_back(static_cast<char>(v));
}

size_t varint_len(uint64_t v) {
  size_t n = 1;
  while (v >= 0x80) {
    v >>= 7;
    ++n;
  }
  return n;
}

// Sizes first (one pass, memoised per message during the encode), then one write pass.
size_t msg_size(const Msg& m, std::vector<size_t>& sizes);

size_t value_size(const Value& v, std::vector<size_t>& sizes) {
  const size_t tag = varint_len((static_cast<uint64_t>(v.num) << 3) | v.wire);
  switch (v.wire) {
    case pb::kVarint: return tag + varint_len(v.v);
    case pb::kI64: return tag + 8;
    case pb::kI32: return tag + 4;
    default: {
      const size_t len = v.m ? msg_size(*v.m, sizes) : v.s.size();
      return tag + varint_len(len) + len;
    }
  }
}

size_t msg_size(const Msg& m, std::vector<size_t>& sizes) {
  const size_t slot = sizes.size();
  sizes.push_back(0);
  size_t n = 0;
  for (const Value& v : m.f) n += value_size(v, sizes);
  sizes[slot] = n;
  return n;
}

void write_msg(const Msg& m, const std::vector<size_t>& sizes, size_t& next, std::string& out);

void write_value(const Value& v, const std::vector<size_t>& sizes, size_t& next, std::string& out) {
  put_varint(out, (static_cast<uint64_t>(v.num) << 3) | v.wire);
  switch (v.wire) {
    case pb::kVarint: put_varint(out, v.v); break;
    case pb::kI64:
      for (int i = 0; i < 8; ++i) out.push_back(static_cast<char>(v.v >> (8 * i)));
      break;
    case pb::kI32:
      for (int i = 0; i < 4; ++i) out.push_back(static_cast<char>(v.v >> (8 * i)));
      break;
    default:
      if (v.m) {
        put_varint(out, sizes[next]);
        write_msg(*v.m, sizes, next, out);
      } else {
        put_varint(out, v.s.size());
        out += v.s;
      }
  }
}

void write_msg(const Msg& m, const std::vector<size_t>& sizes, size_t& next, std::string& out) {
  ++next;  // this message's own size slot
  for (const Value& v : m.f) write_value(v, sizes, next, out);
}

}  // namespace

bool decode(const om::Msg& type, const uint8_t* p, size_t n, Msg& out, std::string* err) {
  out = Msg(&type);
  return decode_into(&type, p, p + n, out, 0, err, false);
}

bool decode_validated(Signal s, const uint8_t* p, size_t n, Msg& out, std::string* err) {
  const auto& type = om::request_msg(s);
  out = Msg(&type);
  return decode_into(&type, p, p + n, out, 0, err, true);
}

bool decode_envelope(Signal s, const uint8_t* p, size_t n, Msg& out, size_t extra) {
  const auto& type = om::request_msg(s);
  out = Msg(&type);
  return decode_into(&type, p, p + n, out, 0, nullptr, false, &extra);
}

void encode(const Msg& m, std::string& out) {
  std::vector<size_t> sizes;
  const size_t total = msg_size(m, sizes);
  out.clear();
  out.reserve(total);
  size_t next = 0;
  write_msg(m, sizes, next, out);
}

std::string encode(const Msg& m) {
  std::string out;
  encode(m, out);
  return out;
}

// ---- AnyValue -----------------------------------------------------------------------------------------

AnyType any_type(const Msg& a) {
  const Value* v = nullptr;
  for (const Value& x : a.f)
    if (x.num >= 1 && x.num <= 7) v = &x;  // a oneof: the last member wins
  if (v == nullptr) return AnyType::Empty;
  switch (v->num) {
    case 1: return AnyType::Str;
    case 2: return AnyType::Bool;
    case 3: return AnyType::Int;
    case 4: return AnyType::Double;
    case 5: return AnyType::Array;
    case 6: return AnyType::Map;
    default: return AnyType::Bytes;
  }
}

namespace {
void json_str(std::string& out, std::string_view s) {
  out.push_back('"');
  for (char c : s) {
    if (c == '"' || c == '\\') out.push_back('\\');
    if (static_cast<unsigned char>(c) < 0x20) {
      char b[8];
      std::snprintf(b, sizeof b, "\\u%04x", static_cast<unsigned char>(c));
      out += b;
      continue;
    }
    out.push_back(c);
  }
  out.push_back('"');
}

std::string fmt_double(double d) {
  char b[32];
  const auto r = std::to_chars(b, b + sizeof b, d);
  return std::string(b, static_cast<size_t>(r.ptr - b));
}

void any_json(const Msg& a, std::string& out) {
  switch (any_type(a)) {
    case AnyType::Empty: out += "null"; return;
    case AnyType::Str: json_str(out, a.str(1)); return;
    case AnyType::Bool: out += a.u(2) ? "true" : "false"; return;
    case AnyType::Int: out += std::to_string(static_cast<int64_t>(a.u(3))); return;
    case AnyType::Double: out += fmt_double(a.dbl(4)); return;
    case AnyType::Bytes: json_str(out, a.str(7)); return;
    case AnyType::Array: {
      out.push_back('[');
      bool first = true;
      if (const Msg* arr = a.msg(5))
        for (const Value& v : arr->f)
          if (v.num == 1 && v.m) {
            if (!first) out.push_back(',');
            first = false;
            any_json(*v.m, out);
          }
      out.push_back(']');
      return;
    }
    case AnyType::Map: {
      out.push_back('{');
      bool first = true;
      if (const Msg* kv = a.msg(6))
        for (const Value& v : kv->f)
          if (v.num == 1 && v.m) {
            if (!first) out.push_back(',');
            first = false;
            json_str(out, v.m->str(1));
            out.push_back(':');
            if (const Msg* val = v.m->msg(2)) any_json(*val, out);
            else out += "null";
          }
      out.push_back('}');
      return;
    }
  }
}
}  // namespace

std::string any_string(const Msg& a) {
  switch (any_type(a)) {
    case AnyType::Empty: return "";
    case AnyType::Str: return std::string(a.str(1));
    case AnyType::Bytes: return std::string(a.str(7));
    case AnyType::Bool: return a.u(2) ? "true" : "false";
    case AnyType::Int: return std::to_string(static_cast<int64_t>(a.u(3)));
    case AnyType::Double: return fmt_double(a.dbl(4));
    default: {
      std::string out;
      any_json(a, out);
      return out;
    }
  }
}

bool any_int(const Msg& a, int64_t& out) {
  switch (any_type(a)) {
    case AnyType::Int: out = static_cast<int64_t>(a.u(3)); return true;
    case AnyType::Double: out = static_cast<int64_t>(a.dbl(4)); return true;
    case AnyType::Bool: out = a.u(2) ? 1 : 0; return true;
    case AnyType::Str: {
      const std::string_view s = a.str(1);
      const auto r = std::from_chars(s.data(), s.data() + s.size(), out);
      return r.ec == std::errc() && r.ptr == s.data() + s.size();
    }
    default: return false;
  }
}

bool any_double(const Msg& a, double& out) {
  switch (any_type(a)) {
    case AnyType::Int: out = static_cast<double>(static_cast<int64_t>(a.u(3))); return true;
    case AnyType::Double: out = a.dbl(4); return true;
    case AnyType::Str: {
      const std::string s(a.str(1));
      char* end = nullptr;
      out = std::strtod(s.c_str(), &end);
      return !s.empty() && end == s.c_str() + s.size();
    }
    default: return false;
  }
}

void any_set_str(Msg& a, std::string_view s) {
  a.f.clear();
  a.add(1, pb::kLen).s = std::string(s);
}
void any_set_int(Msg& a, int64_t v) {
  a.f.clear();
  a.add(3, pb::kVarint).v = static_cast<uint64_t>(v);
}
void any_set_double(Msg& a, double d) {
  a.f.clear();
  a.set_double(4, d);
}
void any_set_bool(Msg& a, bool b) {
  a.f.clear();
  a.add(2, pb::kVarint).v = b ? 1 : 0;
}
void any_set_bytes(Msg& a, std::string_view b) {
  a.f.clear();
  a.add(7, pb::kLen).s = std::string(b);
}

bool any_equal(const Msg& a, const Msg& b) { return any_type(a) == any_type(b) && encode(a) == encode(b); }

// ---- attributes -------------------------------------------------------------------------------------

uint32_t attrs_field(const om::Msg* t) {
  using namespace om;
  if (t == &Span || t == &HistogramDP || t == &Resource) return t == &Resource ? 1 : 9;
  if (t == &LogRecord) return 6;
  if (t == &NumberDP || t == &SummaryDP || t == &Exemplar) return 7;
  if (t == &ExpHistogramDP) return 1;
  if (t == &Scope || t == &Event) return 3;
  if (t == &Link) return 4;
  return 0;
}

static Msg* attribute(Value& v) {
  if (v.key_offset) {
    auto kv = std::make_unique<Msg>();
    if (!decode(om::KeyValue, reinterpret_cast<const uint8_t*>(v.s.data()), v.s.size(), *kv)) return nullptr;
    v.m = std::move(kv);
    v.s.clear();
    v.key_offset = 0;
  }
  return v.m.get();
}

Msg* Attrs::find(std::string_view key) const {
  for (auto it = owner->f.rbegin(); it != owner->f.rend(); ++it) {
    if (it->num != num) continue;
    if (it->key_offset && std::string_view(it->s).substr(it->key_offset, it->key_size) != key) continue;
    if (auto* kv = attribute(*it); kv && kv->str(1) == key) return &kv->sub(2);
  }
  return nullptr;
}

Msg& Attrs::upsert(std::string_view key) {
  if (Msg* a = find(key)) {
    a->f.clear();
    return *a;
  }
  Msg& kv = owner->add_msg(num);
  if (kv.type == nullptr) kv.type = &om::KeyValue;
  kv.set_str(1, key);
  return kv.sub(2);
}

bool Attrs::remove(std::string_view key) {
  return remove_if([&](std::string_view k, const Msg&) { return k == key; }) > 0;
}

size_t Attrs::size() const { return owner->count(num); }

void Attrs::for_each(const std::function<void(std::string_view, Msg&)>& fn) const {
  for (Value& v : owner->f)
    if (v.num == num)
      if (auto* kv = attribute(v)) fn(kv->str(1), kv->sub(2));
}

size_t Attrs::remove_if(const std::function<bool(std::string_view, const Msg&)>& pred) {
  size_t removed = 0, w = 0;
  static const Msg kEmpty(&om::AnyValue);
  for (size_t i = 0; i < owner->f.size(); ++i) {
    Value& v = owner->f[i];
    auto* kv = v.num == num ? attribute(v) : nullptr;
    const bool drop = kv && pred(kv->str(1), kv->msg(2) != nullptr ? *kv->msg(2) : kEmpty);
    if (drop) {
      ++removed;
      continue;
    }
    if (w != i) owner->f[w] = std::move(owner->f[i]);
    ++w;
  }
  owner->f.resize(w);
  return removed;
}

// ---- walking ------------------------------------------------------------------------------------------

uint32_t metric_data_field(const Msg& metric) {
  uint32_t found = 0;
  for (const Value& v : metric.f)
    if (v.num == 5 || v.num == 7 || v.num == 9 || v.num == 10 || v.num == 11) found = v.num;
  return found;
}

namespace {
// Removes the entries of `num` in `m` for which keep() is false.
template <typename Keep>
void filter_field(Msg& m, uint32_t num, Keep keep) {
  size_t w = 0;
  for (size_t i = 0; i < m.f.size(); ++i) {
    if (m.f[i].num == num && m.f[i].m && !keep(*m.f[i].m)) continue;
    if (w != i) m.f[w] = std::move(m.f[i]);
    ++w;
  }
  m.f.resize(w);
}
}  // namespace

uint64_t for_each_item(Msg& req, Signal s, const std::function<bool(ItemRef&)>& fn) {
  uint64_t kept = 0;
  ItemRef ref;
  ref.signal = s;
  filter_field(req, 1, [&](Msg& rentry) {
    ref.resource_entry = &rentry;
    ref.resource = &rentry.sub(1);
    filter_field(rentry, 2, [&](Msg& sentry) {
      ref.scope_entry = &sentry;
      ref.scope = &sentry.sub(1);
      filter_field(sentry, 2, [&](Msg& item) {
        if (s != Signal::Metrics) {
          ref.metric = nullptr;
          ref.item = &item;
          const bool keep = fn(ref);
          kept += keep;
          return keep;
        }
        ref.metric = &item;
        ref.metric_data = metric_data_field(item);
        if (ref.metric_data == 0) {  // a metric without data: offered once, with no data point
          ref.item = nullptr;
          return fn(ref);
        }
        Msg& data = item.sub(ref.metric_data);
        filter_field(data, 1, [&](Msg& dp) {
          ref.item = &dp;
          const bool keep = fn(ref);
          kept += keep;
          return keep;
        });
        return data.count(1) > 0;  // a metric whose data points were all dropped goes too
      });
      return sentry.count(2) > 0;
    });
    return rentry.count(2) > 0;
  });
  return kept;
}

void for_each_resource(Msg& req, Signal s, const std::function<bool(Msg&, Msg&)>& fn) {
  (void)s;
  filter_field(req, 1, [&](Msg& entry) { return fn(entry, entry.sub(1)); });
}

uint64_t count_items(const Msg& req, Signal s) {
  uint64_t n = 0;
  for (const Value& r : req.f) {
    if (r.num != 1 || !r.m) continue;
    for (const Value& sc : r.m->f) {
      if (sc.num != 2 || !sc.m) continue;
      for (const Value& it : sc.m->f) {
        if (it.num != 2) continue;
        if (!it.m) {  // decode_envelope leaves validated spans and records serialized
          if (s == Signal::Traces || s == Signal::Logs) ++n;
          continue;
        }
        if (s == Signal::Metrics) {
          const uint32_t d = metric_data_field(*it.m);
          if (const Msg* data = d != 0 ? it.m->msg(d) : nullptr) n += data->count(1);
        } else if (s == Signal::Profiles) {
          n += it.m->count(2);
        } else {
          ++n;
        }
      }
    }
  }
  return n;
}

std::string hex(std::string_view b) {
  static const char* k = "0123456789abcdef";
  std::string out;
  out.reserve(b.size() * 2);
  for (unsigned char c : b) {
    out.push_back(k[c >> 4]);
    out.push_back(k[c & 15]);
  }
  return out;
}

}  // namespace otl::pd
