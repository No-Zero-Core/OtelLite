#pragma once

// Processors that change data. They work on a decoded request (pdata.hpp); a pipeline decodes once,
// runs its consecutive processors, and encodes once before batching. The batch and memory_limiter
// processors are not here: the collector implements them on the raw protobuf path.
//
//   attributes            insert/update/upsert/delete/hash/extract/convert, include/exclude
//   resource              the same actions on resource attributes
//   filter                drop by OTTL condition (or the legacy include/exclude form)
//   transform             OTTL statements
//   probabilistic_sampler hash_seed / proportional sampling of traces and logs
//   tail_sampling         whole-trace decisions after decision_wait, by policy
//   k8sattributes         Kubernetes pod association and enrichment
//   resourcedetection     env and system detectors

#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "cfg.hpp"
#include "pdata.hpp"

namespace otl {

using Metadata = std::vector<std::pair<std::string, std::string>>;  // lower-cased names
struct RecordPlan;

class Processor {
 public:
  virtual ~Processor() = default;
  // Edits a request in place; false drops it. `meta` is the client metadata (include_metadata).
  virtual bool process(Signal s, pd::Msg& req, const Metadata* meta) = 0;
  virtual bool resource_only() const { return false; }
  virtual bool compile(RecordPlan&) const { return false; }
  // Processors that hold data (tail_sampling) return true and take the request in process(); they
  // release it later through the function given to start().
  virtual bool holds_data() const { return false; }
  // A validated trace request may pass unchanged only if every trace already has
  // a positive sampling decision. A miss always follows the normal processor path.
  virtual bool all_sampled(const uint8_t*, size_t) { return false; }
  // Only a terminal sampler may release a request whose spans are still on the wire.
  virtual bool accepts_envelope() const { return false; }
  virtual void start(std::function<void(Signal, pd::Msg&&)> /*release*/, bool /*terminal*/ = false) {}
  virtual void stop() {}
  virtual int64_t held_bytes() const { return 0; }
};

// Prepared once from the actual processors. False requests the general path
// on the original bytes. An empty output means every record was filtered.
using RecordProcessor = std::function<bool(const uint8_t*, size_t, const Metadata*, std::string&, int64_t&)>;
RecordProcessor compile_records(Signal signal, const std::vector<std::unique_ptr<Processor>>& stages);

// The processor types implemented here.
bool is_data_processor(const std::string& type);
// Builds one from its settings (throws cfg::Error for bad settings). `signal` is the pipeline's.
std::unique_ptr<Processor> make_processor(const std::string& type, const cfg::Section& settings, Signal signal);

std::unique_ptr<Processor> make_k8s_processor(const cfg::Section& settings);

// Exposed for tests and other components.
std::string sha1_hex(std::string_view data);
uint32_t fnv1a32(std::string_view data, uint32_t seed = 0);

}  // namespace otl
