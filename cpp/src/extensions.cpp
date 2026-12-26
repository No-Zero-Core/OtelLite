// Authenticator extensions (basicauth, bearertokenauth, headers_setter) and the persistent queue.

#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <sstream>

#include "components.hpp"
#include "util.hpp"

namespace otl {

namespace {

std::string base64(std::string_view in) {
  static const char* a = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  std::string out;
  size_t i = 0;
  for (; i + 3 <= in.size(); i += 3) {
    const uint32_t v = static_cast<uint8_t>(in[i]) << 16 | static_cast<uint8_t>(in[i + 1]) << 8 | static_cast<uint8_t>(in[i + 2]);
    out += {a[v >> 18], a[(v >> 12) & 63], a[(v >> 6) & 63], a[v & 63]};
  }
  if (i < in.size()) {
    uint32_t v = static_cast<uint8_t>(in[i]) << 16;
    if (i + 1 < in.size()) v |= static_cast<uint8_t>(in[i + 1]) << 8;
    out += {a[v >> 18], a[(v >> 12) & 63], i + 1 < in.size() ? a[(v >> 6) & 63] : '=', '='};
  }
  return out;
}

std::string unbase64(std::string_view in) {
  std::string out;
  uint32_t acc = 0;
  int bits = 0;
  for (char c : in) {
    int v;
    if (c >= 'A' && c <= 'Z') v = c - 'A';
    else if (c >= 'a' && c <= 'z') v = c - 'a' + 26;
    else if (c >= '0' && c <= '9') v = c - '0' + 52;
    else if (c == '+' || c == '-') v = 62;
    else if (c == '/' || c == '_') v = 63;
    else continue;
    acc = (acc << 6) | static_cast<uint32_t>(v);
    bits += 6;
    if (bits >= 8) {
      bits -= 8;
      out.push_back(static_cast<char>((acc >> bits) & 0xFF));
    }
  }
  return out;
}

std::string read_file(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  if (!in) throw cfg::Error("cannot read " + path);
  std::stringstream ss;
  ss << in.rdbuf();
  return ss.str();
}

const std::string* find_header(const Metadata& h, std::string_view name) {
  for (const auto& [k, v] : h)
    if (iequals(k, name)) return &v;
  return nullptr;
}

bool constant_time_equal(std::string_view a, std::string_view b) {
  if (a.size() != b.size()) return false;
  unsigned char d = 0;
  for (size_t i = 0; i < a.size(); ++i) d |= static_cast<unsigned char>(a[i] ^ b[i]);
  return d == 0;
}

// ---- basicauth ----------------------------------------------------------------------------------------

class BasicAuth : public Authenticator {
 public:
  explicit BasicAuth(const cfg::Section& s) {
    s.allow({"htpasswd", "client_auth"});
    if (s.has("htpasswd")) {
      const cfg::Section h = s.sub("htpasswd");
      h.allow({"file", "inline"});
      std::string text = h.str("inline");
      if (h.has("file")) text += "\n" + read_file(h.str("file"));
      std::istringstream lines(text);
      std::string line;
      while (std::getline(lines, line)) {
        line = std::string(trim(line));
        if (line.empty() || line[0] == '#') continue;
        const size_t colon = line.find(':');
        if (colon == std::string::npos) s.fail("htpasswd: expected user:password lines");
        const std::string hash = line.substr(colon + 1);
        if (hash.rfind("$2", 0) == 0 || hash.rfind("$apr1$", 0) == 0)
          s.fail("htpasswd: bcrypt and MD5 (apr1) hashes are not supported; use {SHA} or plain entries");
        users_.emplace_back(line.substr(0, colon), hash);
      }
      server_ = true;
    }
    if (s.has("client_auth")) {
      const cfg::Section c = s.sub("client_auth");
      c.allow({"username", "password"});
      header_ = "Basic " + base64(c.str("username") + ":" + c.str("password"));
      client_ = true;
    }
    if (!server_ && !client_) s.fail("either htpasswd or client_auth must be set");
  }
  bool server() const override { return server_; }
  bool client() const override { return client_; }

  bool authenticate(const Metadata& h, std::string& why) const override {
    const std::string* auth = find_header(h, "authorization");
    if (auth == nullptr || auth->size() < 6 || !iequals(std::string_view(*auth).substr(0, 6), "basic ")) {
      why = "missing or malformed Authorization header";
      return false;
    }
    const std::string decoded = unbase64(std::string_view(*auth).substr(6));
    const size_t colon = decoded.find(':');
    if (colon == std::string::npos) {
      why = "malformed basic credentials";
      return false;
    }
    const std::string user = decoded.substr(0, colon), pass = decoded.substr(colon + 1);
    for (const auto& [u, hash] : users_) {
      if (u != user) continue;
      std::string expected = hash, given = pass;
      if (hash.rfind("{SHA}", 0) == 0) {  // base64 of the SHA-1 digest
        expected = hash.substr(5);
        std::string digest;
        const std::string hex = sha1_hex(pass);
        for (size_t i = 0; i < hex.size(); i += 2) digest.push_back(static_cast<char>(std::stoi(hex.substr(i, 2), nullptr, 16)));
        given = base64(digest);
      } else if (hash.rfind("{PLAIN}", 0) == 0) {
        expected = hash.substr(7);
      }
      if (constant_time_equal(expected, given)) return true;
    }
    why = "invalid credentials";
    return false;
  }

  void headers(const Metadata*, Metadata& out) const override { out.emplace_back("authorization", header_); }

 private:
  std::vector<std::pair<std::string, std::string>> users_;
  std::string header_;
  bool server_ = false, client_ = false;
};

// ---- bearertokenauth ----------------------------------------------------------------------------------

class BearerTokenAuth : public Authenticator {
 public:
  explicit BearerTokenAuth(const cfg::Section& s) {
    s.allow({"scheme", "token", "filename", "header", "tokens"});
    scheme_ = s.str("scheme", "Bearer");
    header_ = s.str("header", "Authorization");
    if (s.has("token")) tokens_.push_back(s.str("token"));
    for (const std::string& t : s.list("tokens")) tokens_.push_back(t);
    if (s.has("filename")) {
      std::string t = read_file(s.str("filename"));
      tokens_.push_back(std::string(trim(t.substr(0, t.find('\n')))));
    }
    if (tokens_.empty()) s.fail("one of token, tokens or filename is required");
  }
  bool server() const override { return true; }
  bool client() const override { return true; }

  bool authenticate(const Metadata& h, std::string& why) const override {
    const std::string* v = find_header(h, header_);
    const std::string prefix = scheme_.empty() ? "" : scheme_ + " ";
    if (v == nullptr || v->compare(0, prefix.size(), prefix) != 0) {
      why = "missing or malformed " + header_ + " header";
      return false;
    }
    const std::string_view token = std::string_view(*v).substr(prefix.size());
    for (const std::string& t : tokens_)
      if (constant_time_equal(t, token)) return true;
    why = "invalid token";
    return false;
  }

  void headers(const Metadata*, Metadata& out) const override {
    std::string name = header_;
    for (char& c : name) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    out.emplace_back(name, scheme_.empty() ? tokens_.front() : scheme_ + " " + tokens_.front());
  }

 private:
  std::string scheme_, header_;
  std::vector<std::string> tokens_;
};

// ---- headers_setter: export headers from the client's request metadata ------------------------------

class HeadersSetter : public Authenticator {
 public:
  explicit HeadersSetter(const cfg::Section& s) {
    s.allow({"headers"});
    for (const cfg::Section& h : s.seq("headers")) {
      h.allow({"key", "value", "from_context", "from_attribute", "default_value", "action"});
      Rule r;
      r.key = h.str("key");
      r.value = h.str("value");
      r.from_context = h.str("from_context");
      r.def = h.str("default_value");
      r.action = h.str("action", "upsert");
      if (r.key.empty()) h.fail("key is required");
      if (r.action != "insert" && r.action != "update" && r.action != "upsert" && r.action != "delete")
        h.fail("action must be insert, update, upsert or delete");
      if (r.action != "delete" && r.value.empty() && r.from_context.empty()) h.fail("value or from_context is required");
      for (char& c : r.from_context) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
      rules_.push_back(std::move(r));
    }
    if (rules_.empty()) s.fail("headers is required");
  }
  bool client() const override { return true; }

  void headers(const Metadata* meta, Metadata& out) const override {
    for (const Rule& r : rules_) {
      std::string name = r.key;
      for (char& c : name) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
      auto existing = std::find_if(out.begin(), out.end(), [&](const auto& kv) { return kv.first == name; });
      if (r.action == "delete") {
        if (existing != out.end()) out.erase(existing);
        continue;
      }
      std::string v = r.value;
      if (!r.from_context.empty()) {
        const std::string* m = meta != nullptr ? find_header(*meta, r.from_context) : nullptr;
        if (m == nullptr && r.def.empty()) continue;
        v = m != nullptr ? *m : r.def;
      }
      if (existing != out.end()) {
        if (r.action != "insert") existing->second = v;
      } else if (r.action != "update") {
        out.emplace_back(name, v);
      }
    }
  }

 private:
  struct Rule {
    std::string key, value, from_context, def, action;
  };
  std::vector<Rule> rules_;
};

}  // namespace

bool is_authenticator(const std::string& t) { return t == "basicauth" || t == "bearertokenauth" || t == "headers_setter"; }

std::unique_ptr<Authenticator> make_authenticator(const std::string& t, const cfg::Section& s) {
  if (t == "basicauth") return std::make_unique<BasicAuth>(s);
  if (t == "bearertokenauth") return std::make_unique<BearerTokenAuth>(s);
  if (t == "headers_setter") return std::make_unique<HeadersSetter>(s);
  s.fail("unknown authenticator " + t);
}

// ---- disk queue -----------------------------------------------------------------------------------------

namespace {
constexpr uint32_t kMagic = 0x4F544C51;  // "OTLQ"
bool mkdirs(const std::string& dir) {
  std::string cur;
  for (size_t i = 0; i <= dir.size(); ++i) {
    if (i == dir.size() || dir[i] == '/') {
      if (!cur.empty() && ::mkdir(cur.c_str(), 0700) != 0 && errno != EEXIST) return false;
    }
    if (i < dir.size()) cur.push_back(dir[i]);
  }
  return true;
}
}  // namespace

bool DiskQueue::open(const std::string& dir, bool fsync, std::string& err) {
  dir_ = dir;
  fsync_ = fsync;
  if (!mkdirs(dir)) {
    err = "cannot create " + dir + ": " + std::strerror(errno);
    return false;
  }
  DIR* d = ::opendir(dir.c_str());
  if (d == nullptr) {
    err = "cannot open " + dir + ": " + std::strerror(errno);
    return false;
  }
  uint64_t max = 0;
  while (dirent* e = ::readdir(d)) {
    const std::string n = e->d_name;
    if (n.size() < 6 || n.substr(n.size() - 5) != ".otlq") continue;
    const uint64_t seq = std::strtoull(n.c_str(), nullptr, 10);
    if (seq == 0) continue;
    recovered_.push_back(seq);
    max = std::max(max, seq);
  }
  ::closedir(d);
  std::sort(recovered_.begin(), recovered_.end());
  next_ = max + 1;
  return true;
}

bool DiskQueue::push(Signal s, uint64_t items, const uint8_t* data, size_t n, uint64_t& seq, std::string& err) {
  seq = next_.fetch_add(1);
  char name[32];
  std::snprintf(name, sizeof name, "%020llu", static_cast<unsigned long long>(seq));
  const std::string tmp = dir_ + "/" + name + ".tmp", path = dir_ + "/" + name + ".otlq";
  const int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
  if (fd < 0) {
    err = "queue write " + tmp + ": " + std::strerror(errno);
    return false;
  }
  uint8_t head[24];
  auto put = [&](size_t at, uint64_t v, int bytes) {
    for (int i = 0; i < bytes; ++i) head[at + static_cast<size_t>(i)] = static_cast<uint8_t>(v >> (8 * i));
  };
  put(0, kMagic, 4);
  put(4, static_cast<uint64_t>(s), 4);
  put(8, items, 8);
  put(16, n, 8);
  bool ok = ::write(fd, head, sizeof head) == static_cast<ssize_t>(sizeof head);
  size_t off = 0;
  while (ok && off < n) {
    const ssize_t w = ::write(fd, data + off, n - off);
    if (w <= 0) ok = false;
    else off += static_cast<size_t>(w);
  }
  if (ok && fsync_) ok = ::fsync(fd) == 0;
  ::close(fd);
  if (!ok || ::rename(tmp.c_str(), path.c_str()) != 0) {
    err = "queue write " + path + ": " + std::strerror(errno);
    ::unlink(tmp.c_str());
    return false;
  }
  return true;
}

bool DiskQueue::load(uint64_t seq, Item& out) {
  char name[32];
  std::snprintf(name, sizeof name, "%020llu", static_cast<unsigned long long>(seq));
  std::ifstream in(dir_ + "/" + name + ".otlq", std::ios::binary);
  if (!in) return false;
  uint8_t head[24];
  if (!in.read(reinterpret_cast<char*>(head), sizeof head)) return false;
  auto get = [&](size_t at, int bytes) {
    uint64_t v = 0;
    for (int i = bytes - 1; i >= 0; --i) v = (v << 8) | head[at + static_cast<size_t>(i)];
    return v;
  };
  if (get(0, 4) != kMagic || get(4, 4) >= kSignalCount) return false;
  out.seq = seq;
  out.signal = static_cast<Signal>(get(4, 4));
  out.items = get(8, 8);
  const uint64_t n = get(16, 8);
  in.seekg(0, std::ios::end);
  if (!in || n != static_cast<uint64_t>(in.tellg()) - sizeof head) return false;
  in.seekg(sizeof head);
  out.body.resize(n);
  return n == 0 || static_cast<bool>(in.read(reinterpret_cast<char*>(out.body.data()), static_cast<std::streamsize>(n)));
}

void DiskQueue::remove(uint64_t seq) {
  char name[32];
  std::snprintf(name, sizeof name, "%020llu", static_cast<unsigned long long>(seq));
  ::unlink((dir_ + "/" + name + ".otlq").c_str());
}

}  // namespace otl
