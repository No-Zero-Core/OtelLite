#include "processors.hpp"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <fstream>
#include <mutex>
#include <thread>
#include <unordered_map>

#include "http_client.hpp"
#include "json_reader.hpp"
#include "util.hpp"

namespace otl {
namespace {
using Fields = std::unordered_map<std::string, std::string>;
using Pods = std::unordered_map<std::string, Fields>;
using Rule = std::vector<std::string>;
constexpr const char* kPeer = "@peer";
constexpr const char* kIp = "k8s.pod.ip";

struct Tag {
  std::string source, key, name;
};

// Each association rule is a tuple of resource attributes, with the socket peer
// available as an IP source. Use the first rule with one unambiguous match.
std::string index_key(size_t index, const Rule& rule, const Fields& values) {
  std::string key = std::to_string(index);
  for (const auto& field : rule) {
    auto it = values.find(field == kPeer ? kIp : field);
    if (it == values.end() || it->second.empty()) return {};
    key += ":" + std::to_string(it->second.size()) + ":" + it->second;
  }
  return key;
}

class Kubernetes final : public Processor {
 public:
  explicit Kubernetes(const cfg::Section& config) {
    config.allow({"passthrough", "auth_type", "endpoint", "filter", "extract", "pod_association", "refresh_interval"});
    passthrough_ = config.boolean("passthrough", false);
    if (passthrough_) return;
    for (const auto& association : config.seq("pod_association")) {
      association.allow({"sources"});
      Rule rule;
      for (const auto& source : association.seq("sources")) {
        source.allow({"from", "name"});
        auto from = source.str("from");
        if (from == "connection") rule.emplace_back(kPeer);
        else if (from == "resource_attribute") {
          auto key = source.str("name");
          if (key != kIp && key != "k8s.pod.uid" && key != "k8s.pod.name" && key != "k8s.namespace.name" && key != "k8s.node.name")
            source.fail("unsupported pod association key " + key);
          rule.push_back(key);
        } else source.fail("expected connection or resource_attribute");
      }
      if (rule.empty()) association.fail("pod_association requires sources");
      rules_.push_back(std::move(rule));
    }
    if (rules_.empty()) rules_ = {{"k8s.pod.uid"}, {kIp}, {kPeer}};
    const auto extract = config.sub("extract");
    extract.allow({"metadata", "labels", "annotations"});
    if (extract.has("metadata")) metadata_ = extract.list("metadata");
    for (const auto& key : metadata_) {
      if (key != "k8s.namespace.name" && key != "k8s.pod.name" && key != "k8s.pod.uid" && key != kIp &&
          key != "k8s.node.name" && key != "k8s.pod.start_time" && key != "k8s.replicaset.name" &&
          key != "k8s.daemonset.name" && key != "k8s.statefulset.name" && key != "k8s.job.name" && key != "k8s.deployment.name")
        extract.fail("unsupported metadata key " + key);
    }
    for (const char* group : {"labels", "annotations"}) {
      for (const auto& tag : extract.seq(group)) {
        tag.allow({"from", "key", "tag_name"});
        auto key = tag.str("key");
        if (tag.str("from", "pod") != "pod" || key.empty()) tag.fail("expected a pod key");
        std::string prefix = std::string(group) == "labels" ? "k8s.pod.label." : "k8s.pod.annotation.";
        tags_.push_back({group, key, tag.str("tag_name", prefix + key)});
      }
    }
    const auto filter = config.sub("filter");
    filter.allow({"namespace", "node", "node_from_env_var"});
    node_ = filter.str("node");
    if (filter.has("node_from_env_var")) {
      const char* node = std::getenv(filter.str("node_from_env_var").c_str());
      if (!node || !*node) filter.fail("node environment variable is empty");
      node_ = node;
    }
    std::string ns = filter.str("namespace");
    if (ns.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789-") != std::string::npos)
      filter.fail("invalid Kubernetes namespace");
    path_ = ns.empty() ? "/api/v1/pods" : "/api/v1/namespaces/" + ns + "/pods";
    auto auth = config.str("auth_type", "serviceAccount");
    std::string error;
    if (auth == "serviceAccount") {
      if (config.has("endpoint")) config.fail("custom endpoints require auth_type: none");
      api_.host = "kubernetes.default.svc";
      api_.port = 443;
      api_.tls = true;
      tls_.ca_file = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt";
      service_account_ = true;
    } else if (auth != "none" || !parse_url(config.str("endpoint"), api_, &error)) {
      config.fail("expected serviceAccount or none with an HTTP(S) endpoint");
    }
    tls_.enabled = api_.tls;
    interval_ = config.duration_ms("refresh_interval", 60000);
    if (interval_ < 100) config.fail("refresh_interval must be at least 100ms");
    try { refresh(); }
    catch (const std::exception& ex) { config.fail(ex.what()); }
    thread_ = std::thread([this] {
      std::unique_lock<std::mutex> lock(timer_);
      while (!wake_.wait_for(lock, std::chrono::milliseconds(interval_), [this] { return stopping_; })) {
        lock.unlock();
        try { refresh(); }
        catch (const std::exception& e) { logf("warn", "k8sattributes: keeping previous pod list: %s", e.what()); }
        lock.lock();
      }
    });
  }

  ~Kubernetes() override { stop(); }

  void stop() override {
    {
      std::lock_guard<std::mutex> lock(timer_);
      stopping_ = true;
    }
    wake_.notify_all();
    if (thread_.joinable()) thread_.join();
  }

  bool resource_only() const override { return true; }

  bool process(Signal signal, pd::Msg& request, const Metadata* metadata) override {
    const std::string peer = metadata && !metadata->empty() && metadata->front().first == kPeer ? metadata->front().second : "";
    const auto snapshot = std::atomic_load(&pods_);
    pd::for_each_resource(request, signal, [&](pd::Msg&, pd::Msg& resource) {
      auto attributes = pd::attrs_of(&resource);
      if (passthrough_) {
        if (!peer.empty() && !attributes.find(kIp)) pd::any_set_str(attributes.upsert(kIp), peer);
        return true;
      }
      for (size_t i = 0; i < rules_.size(); ++i) {
        Fields values;
        for (const auto& key : rules_[i]) {
          if (key == kPeer) values[kIp] = peer;
          else if (auto* value = attributes.find(key)) values[key] = pd::any_string(*value);
        }
        auto it = snapshot->find(index_key(i, rules_[i], values));
        if (it == snapshot->end() || it->second.empty()) continue;
        for (const auto& [name, value] : it->second)
          if (!value.empty() && !attributes.find(name)) pd::any_set_str(attributes.upsert(name), value);
        break;
      }
      return true;
    });
    return true;
  }

 private:
  void refresh() {
    std::string headers = "Accept: application/json\r\n";
    if (service_account_) {
      std::ifstream file("/var/run/secrets/kubernetes.io/serviceaccount/token");
      std::string token;
      if (!(file >> token)) throw cfg::Error("cannot read Kubernetes service account token");
      headers += "Authorization: Bearer " + token + "\r\n";
    }
    HttpClient client(api_.host, api_.port, 5000, tls_);
    client.set_body_limit(64u << 20);
    auto response = client.get(api_.base_path + path_, headers);
    if (response.status != 200) throw cfg::Error("pod list request failed: " + std::to_string(response.status) + " " + response.error);
    Json list;
    if (!JsonReader(response.body).parse(list) || !list.get("items") || list.get("items")->k != Json::Arr)
      throw cfg::Error("invalid Kubernetes pod list");
    auto next = std::make_shared<Pods>();
    for (const auto& pod : list.get("items")->a) {
      auto* meta = pod.get("metadata");
      auto* spec = pod.get("spec");
      auto* status = pod.get("status");
      if (!meta || !spec || !status || (!node_.empty() && spec->str("nodeName") != node_)) continue;
      Fields fields{{"k8s.namespace.name", meta->str("namespace")}, {"k8s.pod.name", meta->str("name")},
                    {"k8s.pod.uid", meta->str("uid")}, {kIp, status->str("podIP")}, {"k8s.node.name", spec->str("nodeName")},
                    {"k8s.pod.start_time", status->str("startTime")}};
      if (auto* owners = meta->get("ownerReferences")) {
        for (const auto& owner : owners->a) {
          auto kind = owner.str("kind");
          if (kind == "ReplicaSet") fields["k8s.replicaset.name"] = owner.str("name");
          if (kind == "Deployment") fields["k8s.deployment.name"] = owner.str("name");
          if (kind == "StatefulSet") fields["k8s.statefulset.name"] = owner.str("name");
          if (kind == "DaemonSet") fields["k8s.daemonset.name"] = owner.str("name");
          if (kind == "Job") fields["k8s.job.name"] = owner.str("name");
        }
      }
      Fields data;
      for (const auto& name : metadata_)
        if (auto it = fields.find(name); it != fields.end()) data.emplace(name, it->second);
      for (const auto& tag : tags_)
        if (auto* group = meta->get(tag.source)) data[tag.name] = group->str(tag.key);
      for (size_t i = 0; i < rules_.size(); ++i) {
        auto key = index_key(i, rules_[i], fields);
        if (key.empty()) continue;
        auto [it, inserted] = next->emplace(key, data);
        if (!inserted) it->second.clear();
      }
    }
    std::atomic_store(&pods_, next);
  }

  Url api_;
  net::TlsOptions tls_;
  bool passthrough_ = false, service_account_ = false, stopping_ = false;
  std::string node_, path_;
  std::vector<Rule> rules_;
  std::vector<std::string> metadata_{"k8s.namespace.name", "k8s.pod.name", "k8s.pod.uid", "k8s.node.name", "k8s.pod.start_time"};
  std::vector<Tag> tags_;
  std::shared_ptr<Pods> pods_;
  int64_t interval_ = 0;
  std::thread thread_;
  std::mutex timer_;
  std::condition_variable wake_;
};
}  // namespace

std::unique_ptr<Processor> make_k8s_processor(const cfg::Section& settings) {
  return std::make_unique<Kubernetes>(settings);
}
}  // namespace otl
