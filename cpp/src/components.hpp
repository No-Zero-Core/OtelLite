#pragma once

// Components around the core OTLP path: authenticators (extensions), exporters that are not OTLP,
// receivers that produce data themselves, connectors, and the disk-backed export queue.

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

#include "cfg.hpp"
#include "otlp.hpp"
#include "processors.hpp"

namespace otl {

// ---- authenticator extensions: basicauth, bearertokenauth, headers_setter ---------------------------

class Authenticator {
 public:
  virtual ~Authenticator() = default;
  virtual bool server() const { return false; }
  virtual bool client() const { return false; }
  // Server side: checks a request's headers (lower-cased names). False: 401 / UNAUTHENTICATED.
  virtual bool authenticate(const Metadata& headers, std::string& why) const {
    why = "not a server authenticator";
    (void)headers;
    return false;
  }
  // Client side: headers for one export request; `meta` is the batch's client metadata, if any.
  virtual void headers(const Metadata* meta, Metadata& out) const {
    (void)meta;
    (void)out;
  }
};
bool is_authenticator(const std::string& type);
std::unique_ptr<Authenticator> make_authenticator(const std::string& type, const cfg::Section& s);

// ---- exporters other than OTLP: file, prometheus, loadbalancing -------------------------------------

class ExportSink {
 public:
  virtual ~ExportSink() = default;
  virtual bool start(std::string& err) {
    (void)err;
    return true;
  }
  virtual void stop() {}
  // Exports one batch (a protobuf request). False: failed; `retryable` says whether to retry.
  virtual bool send(Signal s, const uint8_t* data, size_t n, const Metadata* meta, std::string& err, bool& retryable) = 0;
  virtual int port() const { return 0; }  // prometheus: the scrape endpoint
};
bool is_export_sink(const std::string& type);
std::unique_ptr<ExportSink> make_export_sink(const std::string& type, const cfg::Section& s);

// ---- receivers that produce data: zipkin, hostmetrics, prometheus, filelog --------------------------

// Hands a produced request (protobuf) to the pipelines the receiver feeds. False: refused (`why`).
using Submit = std::function<bool(Signal, std::string&& request, std::string& why)>;

class Producer {
 public:
  virtual ~Producer() = default;
  virtual bool start(Submit submit, std::string& err) = 0;
  virtual void stop() = 0;
  virtual int port() const { return 0; }  // zipkin: its listener
  virtual std::vector<Signal> signals() const = 0;
};
bool is_producer(const std::string& type);
std::unique_ptr<Producer> make_producer(const std::string& type, const cfg::Section& s);

// For tests: Prometheus text exposition -> an OTLP metrics request.
std::string prometheus_text_to_otlp(const std::string& text, const std::string& job, const std::string& instance);

// ---- connectors: forward, routing, count -------------------------------------------------------------

// The callback borrows the bytes for the duration of the call. Unchanged requests
// may refer directly to the incoming batch. A null target list selects all pipelines.
using Emit = std::function<void(Signal, std::string_view request, const std::vector<std::string>* only)>;

class Connector {
 public:
  virtual ~Connector() = default;
  virtual void consume(Signal s, const uint8_t* data, size_t n, const Metadata* meta, const Emit& emit) = 0;
  // Signals it emits for a given input signal (count: always metrics).
  virtual Signal output(Signal in) const { return in; }
};
bool is_connector(const std::string& type);
std::unique_ptr<Connector> make_connector(const std::string& type, const cfg::Section& s);

// ---- the persistent export queue (sending_queue.storage: file_storage) -------------------------------

// One file per queued batch in a directory, removed once exported. Opening a directory recovers what
// a previous run left behind, in order.
class DiskQueue {
 public:
  struct Item {
    uint64_t seq = 0;
    Signal signal = Signal::Traces;
    uint64_t items = 0;
    std::vector<uint8_t> body;
  };
  bool open(const std::string& dir, bool fsync, std::string& err);
  bool push(Signal s, uint64_t items, const uint8_t* data, size_t n, uint64_t& seq, std::string& err);
  bool load(uint64_t seq, Item& out);  // reads a queued batch back
  void remove(uint64_t seq);
  std::vector<uint64_t> recovered() const { return recovered_; }  // seqs found at open, oldest first

 private:
  std::string dir_;
  bool fsync_ = false;
  std::atomic<uint64_t> next_{1};
  std::vector<uint64_t> recovered_;
};

}  // namespace otl
