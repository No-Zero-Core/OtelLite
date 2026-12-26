#include "hpack.hpp"

#include <array>

#include "hpack_tables.hpp"

namespace otl::hpack {
namespace {

// Binary decoding tree for the canonical Huffman code, built once.
struct HuffTree {
  struct Node {
    int16_t child[2] = {-1, -1};
    int16_t sym = -1;
  };
  std::vector<Node> nodes;
  HuffTree() {
    nodes.reserve(520);
    nodes.emplace_back();
    for (int sym = 0; sym < 257; ++sym) {
      const uint32_t code = kHuffmanCodes[sym];
      const int len = kHuffmanLengths[sym];
      int n = 0;
      for (int i = len - 1; i >= 0; --i) {
        const int bit = (code >> i) & 1;
        if (nodes[static_cast<size_t>(n)].child[bit] < 0) {
          nodes[static_cast<size_t>(n)].child[bit] = static_cast<int16_t>(nodes.size());
          nodes.emplace_back();
        }
        n = nodes[static_cast<size_t>(n)].child[bit];
      }
      nodes[static_cast<size_t>(n)].sym = static_cast<int16_t>(sym);
    }
  }
};

const HuffTree& tree() {
  static const HuffTree t;
  return t;
}

}  // namespace

bool decode_int(const uint8_t*& p, const uint8_t* end, int prefix_bits, uint64_t& out) {
  if (p >= end) return false;
  const uint64_t max_prefix = (1u << prefix_bits) - 1;
  uint64_t v = *p++ & max_prefix;
  if (v < max_prefix) {
    out = v;
    return true;
  }
  for (int shift = 0; shift <= 56; shift += 7) {
    if (p >= end) return false;
    const uint8_t b = *p++;
    v += static_cast<uint64_t>(b & 0x7F) << shift;
    if ((b & 0x80) == 0) {
      out = v;
      return true;
    }
  }
  return false;  // longer than any sane integer
}

bool huffman_decode(const uint8_t* p, size_t n, std::string& out) {
  const HuffTree& t = tree();
  int node = 0;
  int depth = 0;       // bits consumed since the last emitted symbol
  bool all_ones = true;  // whether those bits are all 1s (the only legal padding)
  for (size_t i = 0; i < n; ++i) {
    for (int b = 7; b >= 0; --b) {
      const int bit = (p[i] >> b) & 1;
      node = t.nodes[static_cast<size_t>(node)].child[bit];
      if (node < 0) return false;
      ++depth;
      all_ones = all_ones && bit == 1;
      const int sym = t.nodes[static_cast<size_t>(node)].sym;
      if (sym >= 0) {
        if (sym == 256) return false;  // EOS must not appear in the data
        out.push_back(static_cast<char>(sym));
        node = 0;
        depth = 0;
        all_ones = true;
      }
    }
  }
  return depth <= 7 && all_ones;  // padding: at most 7 bits, a prefix of EOS
}

bool decode_string(const uint8_t*& p, const uint8_t* end, std::string& out) {
  if (p >= end) return false;
  const bool huffman = (*p & 0x80) != 0;
  uint64_t len;
  if (!decode_int(p, end, 7, len)) return false;
  if (len > static_cast<uint64_t>(end - p)) return false;
  out.clear();
  const bool ok = huffman ? huffman_decode(p, len, out) : (out.assign(reinterpret_cast<const char*>(p), len), true);
  p += len;
  return ok;
}

bool Decoder::lookup(uint64_t index, Header& h) const {
  if (index == 0) return false;
  if (index <= 61) {
    h.name = kStaticTable[index].name;
    h.value = kStaticTable[index].value;
    return true;
  }
  const uint64_t d = index - 62;
  if (d >= dyn_.size()) return false;
  h = dyn_[d];
  return true;
}

void Decoder::evict(size_t target) {
  while (size_ > target && !dyn_.empty()) {
    size_ -= dyn_.back().name.size() + dyn_.back().value.size() + 32;
    dyn_.pop_back();
  }
}

void Decoder::insert(std::string name, std::string value) {
  const size_t sz = name.size() + value.size() + 32;
  if (sz > max_) {  // larger than the whole table: empties it, is not added
    evict(0);
    return;
  }
  evict(max_ - sz);
  size_ += sz;
  dyn_.push_front(Header{std::move(name), std::move(value)});
}

bool Decoder::decode(const uint8_t* p, size_t n, std::vector<Header>& out) {
  const uint8_t* end = p + n;
  bool header_seen = false;
  while (p < end) {
    const uint8_t b = *p;
    Header h;
    uint64_t index;
    if (b & 0x80) {  // indexed header field
      if (!decode_int(p, end, 7, index) || !lookup(index, h)) return false;
      out.push_back(std::move(h));
    } else if ((b & 0xC0) == 0x40) {  // literal with incremental indexing
      if (!decode_int(p, end, 6, index)) return false;
      if (index == 0) {
        if (!decode_string(p, end, h.name)) return false;
      } else if (!lookup(index, h)) {
        return false;
      }
      if (!decode_string(p, end, h.value)) return false;
      insert(h.name, h.value);
      out.push_back(std::move(h));
    } else if ((b & 0xE0) == 0x20) {  // dynamic table size update: only before the first field
      if (header_seen || !decode_int(p, end, 5, index) || index > limit_) return false;
      max_ = static_cast<size_t>(index);
      evict(max_);
      continue;
    } else {  // literal without indexing (0000) or never indexed (0001)
      if (!decode_int(p, end, 4, index)) return false;
      if (index == 0) {
        if (!decode_string(p, end, h.name)) return false;
      } else if (!lookup(index, h)) {
        return false;
      }
      if (!decode_string(p, end, h.value)) return false;
      out.push_back(std::move(h));
    }
    header_seen = true;
  }
  return true;
}

void encode_int(std::string& out, uint64_t v, int prefix_bits, uint8_t flags) {
  const uint64_t max_prefix = (1u << prefix_bits) - 1;
  if (v < max_prefix) {
    out.push_back(static_cast<char>(flags | v));
    return;
  }
  out.push_back(static_cast<char>(flags | max_prefix));
  v -= max_prefix;
  while (v >= 0x80) {
    out.push_back(static_cast<char>((v & 0x7F) | 0x80));
    v >>= 7;
  }
  out.push_back(static_cast<char>(v));
}

void encode_string(std::string& out, std::string_view s) {
  encode_int(out, s.size(), 7, 0x00);
  out.append(s);
}

void encode_indexed(std::string& out, uint64_t index) { encode_int(out, index, 7, 0x80); }

void encode_literal(std::string& out, uint64_t name_index, std::string_view value) {
  encode_int(out, name_index, 4, 0x00);
  encode_string(out, value);
}

void encode_literal(std::string& out, std::string_view name, std::string_view value) {
  out.push_back(0x00);
  encode_string(out, name);
  encode_string(out, value);
}

}  // namespace otl::hpack
