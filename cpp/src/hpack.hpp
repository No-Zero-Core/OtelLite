#pragma once

// HPACK (RFC 7541): HTTP/2 header compression. Full decoder (static + dynamic table, Huffman);
// the encoder side only emits literals and static-table references, which every decoder accepts.

#include <cstddef>
#include <cstdint>
#include <deque>
#include <string>
#include <string_view>
#include <vector>

namespace otl::hpack {

struct Header {
  std::string name;
  std::string value;
};

bool decode_int(const uint8_t*& p, const uint8_t* end, int prefix_bits, uint64_t& out);
bool decode_string(const uint8_t*& p, const uint8_t* end, std::string& out);
bool huffman_decode(const uint8_t* p, size_t n, std::string& out);

void encode_int(std::string& out, uint64_t v, int prefix_bits, uint8_t first_byte_flags);
void encode_string(std::string& out, std::string_view s);  // raw (not Huffman) string literal
// Indexed header field (a static-table entry with name and value).
void encode_indexed(std::string& out, uint64_t index);
// Literal without indexing, name taken from the static table.
void encode_literal(std::string& out, uint64_t name_index, std::string_view value);
// Literal without indexing, new name.
void encode_literal(std::string& out, std::string_view name, std::string_view value);

// Static-table indices used by the encoders.
constexpr uint64_t kAuthority = 1, kMethodPost = 3, kPath = 4, kSchemeHttp = 6, kSchemeHttps = 7, kStatus200 = 8,
                   kContentType = 31, kUserAgent = 58;

class Decoder {
 public:
  explicit Decoder(size_t max_table_size = 4096) : max_(max_table_size), limit_(max_table_size) {}
  // Decodes one complete header block. False on a compression error (a connection error in HTTP/2).
  bool decode(const uint8_t* p, size_t n, std::vector<Header>& out);
  size_t table_size() const { return size_; }

 private:
  bool lookup(uint64_t index, Header& h) const;
  void insert(std::string name, std::string value);
  void evict(size_t target);

  std::deque<Header> dyn_;  // front = most recent
  size_t size_ = 0;         // RFC size: sum of name + value + 32 per entry
  size_t max_;              // current maximum (changed by size updates)
  size_t limit_;            // the most we allow (our SETTINGS_HEADER_TABLE_SIZE)
};

}  // namespace otl::hpack
