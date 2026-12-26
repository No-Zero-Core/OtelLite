// Small C ABI for the .NET component host. Components own their settings. The host keeps the
// callback and its context alive until stop has joined every producer/timer thread. All request
// buffers and routing lists are borrowed only for the duration of a call.
#include "components.hpp"
#include "pdata.hpp"

#include <algorithm>
#include <cstdio>
#include <sstream>

namespace {
using namespace otl;
using Output = int (*)(void*, int, const uint8_t*, size_t, const char*, const char*);

// Keep the managed host in charge of pipeline scheduling, including asynchronous releases.
// This stage shares the editable request, never mutable data between calls.
class ProcessorChain final : public Processor {
 public:
  ProcessorChain(const yaml::Node& settings, Signal signal, RecordProcessor& records) {
    if (!settings.is_seq() || settings.seq.empty()) throw cfg::Error("expected a processor sequence");
    for (const auto& node : settings.seq) {
      if (node.map.size() != 1) throw cfg::Error("expected one named processor");
      const auto& [id, config] = node.map.front();
      auto proc = make_processor(id.substr(0, id.find('/')), cfg::Section(&config, "processors::" + id), signal);
      if (proc->holds_data()) throw cfg::Error(id + " needs a separate release callback");
      stages_.push_back(std::move(proc));
    }
    records = compile_records(signal, stages_);
  }
  bool process(Signal s, pd::Msg& req, const Metadata* meta) override {
    for (auto& proc : stages_)
      if (!proc->process(s, req, meta) || req.count(1) == 0) return false;
    return true;
  }

 private:
  std::vector<std::unique_ptr<Processor>> stages_;
};

struct Component {
  std::unique_ptr<Producer> source;
  std::unique_ptr<Processor> processor;
  RecordProcessor records;
  std::unique_ptr<Connector> connector;
  std::unique_ptr<ExportSink> sink;
  std::unique_ptr<Authenticator> auth;
  Output output;
  void* context;

  bool emit(Signal s, std::string_view body, const char* names = nullptr, const char* headers = nullptr) const {
    return output(context, static_cast<int>(s), reinterpret_cast<const uint8_t*>(body.data()), body.size(), names, headers) != 0;
  }
};

void message(char* dst, int capacity, const char* text) {
  if (capacity > 0) std::snprintf(dst, static_cast<size_t>(capacity), "%s", text);
}

Metadata headers(const char* lines) {
  if (!lines || !*lines) return {};
  Metadata h;
  std::istringstream input(lines);
  std::string line;
  while (std::getline(input, line)) {
    auto colon = line.find(':');
    if (colon != std::string::npos) h.emplace_back(line.substr(0, colon), line.substr(colon + 1));
  }
  return h;
}
}  // namespace

extern "C" {
// The caller consumes this text synchronously and frees it through the same library.
const char* otlc_yaml(const char* text, char* error, int capacity) noexcept {
  std::string normalized, err;
  if (!yaml::normalize(text, normalized, &err)) {
    message(error, capacity, err.c_str());
    return nullptr;
  }
  auto* result = new (std::nothrow) char[normalized.size() + 1];
  if (!result) message(error, capacity, "could not allocate YAML document");
  else std::copy_n(normalized.c_str(), normalized.size() + 1, result);
  return result;
}
void otlc_free_yaml(const char* text) noexcept { delete[] text; }

Component* otlc_create(const char* group, const char* name, const char* settings, int signal,
                       Output output, void* context, char* error, int capacity) noexcept {
  try {
    auto c = std::make_unique<Component>();
    c->output = output;
    c->context = context;
    yaml::Node root;
    std::string err;
    if (!yaml::parse_literal(settings, root, &err)) throw cfg::Error(err);
    const std::string id(name), type = id.substr(0, id.find('/')), kind(group);
    if (kind == "processor_chain") {
      c->processor = std::make_unique<ProcessorChain>(root, static_cast<Signal>(signal), c->records);
      return c.release();
    }
    cfg::Section section(&root, kind + "::" + id);
    if (kind == "processors") c->processor = make_processor(type, section, static_cast<Signal>(signal));
    else if (kind == "receivers") c->source = make_producer(type, section);
    else if (kind == "exporters") c->sink = make_export_sink(type, section);
    else if (kind == "connectors") c->connector = make_connector(type, section);
    else if (kind == "extensions") c->auth = make_authenticator(type, section);
    else section.fail("unknown component group");
    return c.release();
  } catch (const std::exception& x) {
    message(error, capacity, x.what());
    return nullptr;
  }
}

int otlc_start(Component* c, char* error, int capacity) noexcept {
  try {
    std::string err;
    if (c->processor && c->processor->holds_data())
      c->processor->start([c](Signal s, pd::Msg&& m) { c->emit(s, pd::encode(m)); }, true);
    if (c->source) {
      if (!c->source->start([c](Signal s, std::string&& body, std::string& why) {
            if (c->emit(s, body)) return true;
            why = "downstream refused request";
            return false;
          }, err)) throw cfg::Error(err);
      return c->source->port();
    }
    if (c->sink) {
      if (!c->sink->start(err)) throw cfg::Error(err);
      return c->sink->port();
    }
    if (c->auth) return (c->auth->server() ? 1 : 0) | (c->auth->client() ? 2 : 0);
    return 0;
  } catch (const std::exception& x) {
    message(error, capacity, x.what());
    return -1;
  }
}

// 0 accepted, 1 filtered, 2 held for later, -1 permanent error, -2 retryable error.
int otlc_push(Component* c, int signal, const uint8_t* body, size_t n, const char* lines, char* error, int capacity,
              int64_t* filtered) noexcept {
  *filtered = 0;
  try {
    auto s = static_cast<Signal>(signal);
    Metadata h = headers(lines);
    std::string err;
    if (c->processor) {
      if (s == Signal::Traces && c->processor->all_sampled(body, n))
        return c->output(c->context, signal, body, n, nullptr, nullptr) ? 0 : -1;
      if (c->records) {
        std::string encoded;
        if (c->records(body, n, &h, encoded, *filtered)) {
          if (encoded.empty()) return 1;
          return c->emit(s, encoded, nullptr, lines) ? 0 : -1;
        }
      }
      pd::Msg request;
      if (c->processor->accepts_envelope()) {
        if (!pd::decode_envelope(s, body, n, request, 0)) throw cfg::Error("invalid OTLP envelope");
      } else if (!pd::decode_validated(s, body, n, request, &err)) throw cfg::Error(err);
      const auto before = pd::count_items(request, s);
      bool keep = c->processor->process(s, request, &h);
      if (c->processor->holds_data()) return 2;
      const auto after = keep ? pd::count_items(request, s) : 0;
      if (before > after) *filtered = static_cast<int64_t>(before - after);
      if (!keep || request.count(1) == 0) return 1;
      std::string encoded = pd::encode(request);
      request = {};  // release the tree before a downstream stage can block
      return c->emit(s, encoded, nullptr, lines) ? 0 : -1;
    }
    if (c->connector) {
      bool ok = true;
      c->connector->consume(s, body, n, &h, [&](Signal out, std::string_view data, const std::vector<std::string>* only) {
        std::string names;
        if (only) for (const auto& name : *only) names += name + "\n";
        if (!c->emit(out, data, only ? names.c_str() : nullptr, lines)) ok = false;
      });
      if (!ok) throw cfg::Error("connector output refused");
      return 0;
    }
    if (c->auth) {
      if (signal == 0) {
        if (!c->auth->authenticate(h, err)) throw cfg::Error(err);
      } else {
        Metadata out;
        c->auth->headers(&h, out);
        std::string values;
        for (const auto& [k,v] : out) values += k + ":" + v + "\n";
        if (values.size() >= static_cast<size_t>(capacity)) throw cfg::Error("headers too long");
        message(error, capacity, values.c_str());
      }
      return 0;
    }
    bool retry = false;
    if (c->sink && c->sink->send(s, body, n, &h, err, retry)) return 0;
    message(error, capacity, err.c_str());
    return retry ? -2 : -1;
  } catch (const std::exception& x) {
    message(error, capacity, x.what());
    return -1;
  }
}

void otlc_destroy(Component* c) noexcept {
  if (c->source) c->source->stop();
  if (c->processor) c->processor->stop();
  if (c->sink) c->sink->stop();
  delete c;
}
}
