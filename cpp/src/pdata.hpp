#pragma once

// An editable, decoded OTLP request: a tree of protobuf messages typed by the schema. The hot path
// never uses it; it backs the processors that change data (attributes, filter, transform, sampling,
// ...), which decode a request, edit it and encode it again. Unknown fields are kept as raw bytes
// and survive the round trip.

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "otlp.hpp"
#include "otlp_schema.hpp"

namespace otl::pd {

struct Msg;

struct Value {
  uint32_t num = 0;
  uint8_t wire = 0;          // protobuf wire type
  // For a deferred KeyValue, s owns the complete wire payload, including the key.
  uint8_t key_offset = 0;    // zero for eagerly decoded fields
  uint16_t key_size = 0;
  uint64_t v = 0;            // varint, fixed32 or fixed64 payload
  std::string s;             // LEN payload: string, bytes, packed scalars, unknown message
  std::unique_ptr<Msg> m;    // LEN payload decoded as a known message type
};

struct Msg {
  const om::Msg* type = nullptr;
  std::vector<Value> f;

  Msg() = default;
  explicit Msg(const om::Msg* t) : type(t) {}
  Msg(const Msg& o);
  Msg& operator=(const Msg& o);
  Msg(Msg&&) = default;
  Msg& operator=(Msg&&) = default;

  Value* get(uint32_t num);  // last occurrence (protobuf: the last one wins)
  const Value* get(uint32_t num) const;
  Msg* msg(uint32_t num);  // last occurrence's message, or null
  const Msg* msg(uint32_t num) const;
  Msg& sub(uint32_t num);  // the message at num, created if absent
  size_t count(uint32_t num) const;
  void remove(uint32_t num);
  Value& add(uint32_t num, uint8_t wire);
  Msg& add_msg(uint32_t num);  // appends a new sub-message of the schema's type

  std::string_view str(uint32_t num) const;  // string/bytes field, or ""
  uint64_t u(uint32_t num) const;            // varint/fixed field, or 0
  bool has(uint32_t num) const { return get(num) != nullptr; }
  void set_str(uint32_t num, std::string_view s);
  void set_u(uint32_t num, uint64_t v);  // wire type from the schema
  void set_double(uint32_t num, double d);
  double dbl(uint32_t num) const;
};

bool decode(const om::Msg& type, const uint8_t* p, size_t n, Msg& out, std::string* err = nullptr);
// Only after parse_request. Attribute values are decoded on first use. The tree
// owns all deferred bytes, including when a sampler outlives the input buffer.
bool decode_validated(Signal s, const uint8_t* p, size_t n, Msg& out, std::string* err = nullptr);
// Decode the resource and scope wrappers but keep validated spans/logs as
// owned wire payloads with room for the caller's pre-encoded additions.
bool decode_envelope(Signal s, const uint8_t* p, size_t n, Msg& out, size_t extra);
void encode(const Msg& m, std::string& out);
std::string encode(const Msg& m);

// ---- AnyValue -------------------------------------------------------------------------------------

enum class AnyType { Empty, Str, Bool, Int, Double, Array, Map, Bytes };
AnyType any_type(const Msg& any);
std::string any_string(const Msg& any);  // the value as text (numbers, bools; JSON for maps/arrays)
bool any_int(const Msg& any, int64_t& out);
bool any_double(const Msg& any, double& out);
void any_set_str(Msg& any, std::string_view s);
void any_set_int(Msg& any, int64_t v);
void any_set_double(Msg& any, double d);
void any_set_bool(Msg& any, bool b);
void any_set_bytes(Msg& any, std::string_view b);
bool any_equal(const Msg& a, const Msg& b);

// ---- attributes: a repeated KeyValue field of some message ----------------------------------------

struct Attrs {
  Msg* owner = nullptr;
  uint32_t num = 0;
  explicit operator bool() const { return owner != nullptr; }
  Msg* find(std::string_view key) const;  // the AnyValue, or null
  Msg& upsert(std::string_view key);       // the AnyValue (cleared if it existed)
  bool remove(std::string_view key);
  size_t size() const;
  void for_each(const std::function<void(std::string_view key, Msg& value)>& fn) const;
  // Removes every attribute the predicate selects; returns how many.
  size_t remove_if(const std::function<bool(std::string_view key, const Msg& value)>& pred);
};

// The attributes field number of a message type (0 if it has none).
uint32_t attrs_field(const om::Msg* type);
inline Attrs attrs_of(Msg* m) { return m != nullptr && attrs_field(m->type) != 0 ? Attrs{m, attrs_field(m->type)} : Attrs{}; }

// ---- walking a request ----------------------------------------------------------------------------

// One item of a request with its surroundings. For metrics, `item` is a data point and `metric` its
// metric; for traces it is a span, for logs a log record, for profiles a profile.
struct ItemRef {
  Signal signal = Signal::Traces;
  Msg* resource_entry = nullptr;  // Resource{Spans,Metrics,Logs,Profiles}
  Msg* resource = nullptr;        // Resource (created if absent)
  Msg* scope_entry = nullptr;     // Scope{Spans,...}
  Msg* scope = nullptr;           // InstrumentationScope (created if absent)
  Msg* metric = nullptr;
  uint32_t metric_data = 0;  // 5 gauge, 7 sum, 9 histogram, 10 exponential histogram, 11 summary
  Msg* item = nullptr;
};

// The data field of a metric (5, 7, 9, 10 or 11; 0 if none) and its message.
uint32_t metric_data_field(const Msg& metric);

// Calls fn for every item; returning false drops that item. Afterwards scopes, metrics and
// resources left empty are removed (as the Go processors do). Returns items kept.
uint64_t for_each_item(Msg& request, Signal s, const std::function<bool(ItemRef&)>& fn);
// Same at resource level: returning false drops the whole resource entry.
void for_each_resource(Msg& request, Signal s, const std::function<bool(Msg& entry, Msg& resource)>& fn);
uint64_t count_items(const Msg& request, Signal s);

// Hex rendering of id bytes ("" for empty).
std::string hex(std::string_view bytes);

}  // namespace otl::pd
