// Receivers that produce data themselves: zipkin (an HTTP endpoint for Zipkin v2 JSON), hostmetrics
// (scrapers for this machine), prometheus (scrapes Prometheus text endpoints) and filelog (tails
// files). Each builds OTLP requests and submits them into the pipelines it feeds.

#include <dirent.h>
#include <fnmatch.h>
#include <glob.h>
#include <ifaddrs.h>
#include <net/if.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <sys/types.h>
#include <unistd.h>

#ifdef __APPLE__
#include <libproc.h>
#include <mach/mach.h>
#include <net/if_dl.h>
#include <sys/mount.h>
#include <sys/sysctl.h>
#else
#include <mntent.h>
#endif

#include <algorithm>
#include <chrono>
#include <charconv>
#include <cmath>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <map>
#include <regex>
#include <sstream>
#include <thread>

#include "components.hpp"
#include "http_client.hpp"
#include "http_server.hpp"
#include "pdata.hpp"
#include "json_reader.hpp"
#include "proto.hpp"
#include "util.hpp"

namespace otl {

namespace {

// ---- JSON conversion (zipkin bodies, filelog json_parser)   ------------------------------------------

void json_to_any(const Json& j, pd::Msg& any) {
  switch (j.k) {
    case Json::Null: any.f.clear(); return;
    case Json::Bool: pd::any_set_bool(any, j.b); return;
    case Json::Num:
      if (j.raw_num.find_first_of(".eE") == std::string::npos) pd::any_set_int(any, std::strtoll(j.raw_num.c_str(), nullptr, 10));
      else pd::any_set_double(any, j.n);
      return;
    case Json::Str: pd::any_set_str(any, j.s); return;
    case Json::Arr: {
      any.f.clear();
      pd::Msg& arr = any.add_msg(5);
      for (const Json& e : j.a) json_to_any(e, arr.add_msg(1));
      return;
    }
    case Json::Obj: {
      any.f.clear();
      pd::Attrs m{&any.add_msg(6), 1};
      for (const auto& [k, v] : j.o) json_to_any(v, m.upsert(k));
      return;
    }
  }
}

std::string unhex(std::string_view h, size_t want) {
  // Zipkin accepts a 64-bit trace ID as well as a 128-bit one. Span IDs are always 64-bit.
  if (h.size() != want * 2 && !(want == 16 && h.size() == 16)) return {};
  std::string out(want - h.size() / 2, '\0');
  for (size_t i = 0; i < h.size(); i += 2) {
    uint8_t value;
    const char* p = h.data() + i;
    auto parsed = std::from_chars(p, p + 2, value, 16);
    if (parsed.ec != std::errc{} || parsed.ptr != p + 2) return {};
    out.push_back(static_cast<char>(value));
  }
  return out;
}

void set_attr_str(pd::Msg& owner, std::string_view k, std::string_view v) { pd::any_set_str(pd::attrs_of(&owner).upsert(k), v); }
void set_attr_int(pd::Msg& owner, std::string_view k, int64_t v) { pd::any_set_int(pd::attrs_of(&owner).upsert(k), v); }

// ---- zipkin ---------------------------------------------------------------------------------------------

class Zipkin : public Producer {
 public:
  explicit Zipkin(const cfg::Section& s) {
    s.allow({"endpoint", "parse_string_tags", "cors", "tls", "include_metadata", "max_request_body_size", "auth"});
    endpoint_ = s.str("endpoint", "localhost:9411");
    parse_tags_ = s.boolean("parse_string_tags", false);
    max_body_ = static_cast<size_t>(s.num("max_request_body_size", 20 << 20));
    if (s.has("tls") || s.has("auth")) s.fail("tls and auth are not supported on the zipkin receiver");
  }
  std::vector<Signal> signals() const override { return {Signal::Traces}; }
  int port() const override { return server_ ? server_->port() : 0; }

  bool start(Submit submit, std::string& err) override {
    submit_ = std::move(submit);
    HttpServerConfig hc;
    std::string ep = endpoint_;
    if (ep.rfind("localhost:", 0) == 0) ep = "127.0.0.1" + ep.substr(9);
    if (!split_host_port(ep, hc.host, hc.port)) {
      err = "zipkin: invalid endpoint " + endpoint_;
      return false;
    }
    hc.workers = 2;
    hc.max_body = max_body_;
    server_ = std::make_unique<HttpServer>(hc, [this](int, const HttpRequest& r, HttpResponse& resp) { handle(r, resp); });
    return server_->start(&err);
  }
  void stop() override {
    if (server_) server_->stop();
  }

 private:
  void handle(const HttpRequest& r, HttpResponse& resp) {
    if (r.path != "/api/v2/spans" && r.path != "/api/v1/spans") {
      resp.status = 404;
      return;
    }
    if (r.method != "POST") {
      resp.status = 405;
      return;
    }
    if (r.path == "/api/v1/spans") {
      resp.status = 400;
      resp.body = "zipkin v1 is not supported; send v2 JSON to /api/v2/spans";
      return;
    }
    std::string body(reinterpret_cast<const char*>(r.body), r.body_size);
    Json root;
    if (!JsonReader(body).parse(root) || root.k != Json::Arr) {
      resp.status = 400;
      resp.body = "expected a JSON array of Zipkin v2 spans";
      return;
    }
    pd::Msg req(&om::TraceRequest);
    std::map<std::string, pd::Msg*> by_service;
    for (const Json& z : root.a) {
      const std::string tid = unhex(z.str("traceId"), 16), sid = unhex(z.str("id"), 8), pid = unhex(z.str("parentId"), 8);
      if (tid.empty() || sid.empty() || (z.get("parentId") && z.get("parentId")->k != Json::Null && pid.empty())) {
        resp.status = 400;
        resp.body = "invalid Zipkin trace, span or parent ID";
        return;
      }
      std::string service = "unknown_service";
      if (const Json* le = z.get("localEndpoint")) service = le->str("serviceName").empty() ? service : le->str("serviceName");
      pd::Msg*& scope = by_service[service];
      if (scope == nullptr) {
        pd::Msg& rs = req.add_msg(1);
        set_attr_str(rs.sub(1), "service.name", service);
        scope = &rs.add_msg(2);
        scope->sub(1).set_str(1, "otelcol/zipkinreceiver");
      }
      pd::Msg& span = scope->add_msg(2);
      span.set_str(1, tid);
      span.set_str(2, sid);
      if (!pid.empty()) span.set_str(4, pid);
      span.set_str(5, z.str("name"));
      const std::string kind = z.str("kind");
      span.set_u(6, kind == "SERVER" ? 2 : kind == "CLIENT" ? 3 : kind == "PRODUCER" ? 4 : kind == "CONSUMER" ? 5 : 1);
      const uint64_t ts = static_cast<uint64_t>(std::strtoull(z.str("timestamp").c_str(), nullptr, 10)) * 1000;
      const uint64_t dur = static_cast<uint64_t>(std::strtoull(z.str("duration").c_str(), nullptr, 10)) * 1000;
      span.set_u(7, ts);
      span.set_u(8, ts + dur);
      bool error = false;
      std::string status_msg;
      if (const Json* tags = z.get("tags"))
        for (const auto& [k, v] : tags->o) {
          if (k == "error") {
            error = true;
            status_msg = v.s == "true" ? "" : v.s;
            continue;
          }
          if (k == "otel.status_code") {
            error = v.s == "ERROR";
            continue;
          }
          if (k == "otel.status_description") {
            status_msg = v.s;
            continue;
          }
          pd::Msg& any = pd::attrs_of(&span).upsert(k);
          if (parse_tags_ && v.k == Json::Str) {
            char* end = nullptr;
            const long long i = std::strtoll(v.s.c_str(), &end, 10);
            if (!v.s.empty() && end == v.s.c_str() + v.s.size()) pd::any_set_int(any, i);
            else if (v.s == "true" || v.s == "false") pd::any_set_bool(any, v.s == "true");
            else {
              const double d = std::strtod(v.s.c_str(), &end);
              if (!v.s.empty() && end == v.s.c_str() + v.s.size()) pd::any_set_double(any, d);
              else pd::any_set_str(any, v.s);
            }
          } else {
            pd::any_set_str(any, v.k == Json::Str ? v.s : v.raw_num);
          }
        }
      if (const Json* re = z.get("remoteEndpoint")) {
        if (!re->str("serviceName").empty()) set_attr_str(span, "peer.service", re->str("serviceName"));
        if (!re->str("ipv4").empty()) set_attr_str(span, "net.peer.ip", re->str("ipv4"));
        if (!re->str("ipv6").empty()) set_attr_str(span, "net.peer.ip", re->str("ipv6"));
        if (!re->str("port").empty()) set_attr_int(span, "net.peer.port", std::strtoll(re->str("port").c_str(), nullptr, 10));
      }
      if (const Json* anns = z.get("annotations"))
        for (const Json& a : anns->a) {
          pd::Msg& ev = span.add_msg(11);
          ev.set_u(1, static_cast<uint64_t>(std::strtoull(a.str("timestamp").c_str(), nullptr, 10)) * 1000);
          ev.set_str(2, a.str("value"));
        }
      if (error) {
        pd::Msg& st = span.sub(15);
        st.set_u(3, 2);
        if (!status_msg.empty()) st.set_str(2, status_msg);
      }
    }
    std::string why;
    if (!submit_(Signal::Traces, pd::encode(req), why)) {
      resp.status = why.find("memory") != std::string::npos ? 503 : 400;
      resp.body = why;
      return;
    }
    resp.status = 202;
  }

  std::string endpoint_;
  bool parse_tags_ = false;
  size_t max_body_ = 20 << 20;
  Submit submit_;
  std::unique_ptr<HttpServer> server_;
};

// ---- shared: building metric requests -----------------------------------------------------------------

struct MetricsBuilder {
  pd::Msg req{&om::MetricsRequest};
  pd::Msg* scope = nullptr;
  uint64_t now = static_cast<uint64_t>(wall_ns());
  uint64_t start = 0;
  explicit MetricsBuilder(const std::string& scope_name, std::vector<std::pair<std::string, std::string>> resource = {}) {
    pd::Msg& rm = req.add_msg(1);
    for (const auto& [k, v] : resource) set_attr_str(rm.sub(1), k, v);
    scope = &rm.add_msg(2);
    scope->sub(1).set_str(1, scope_name);
  }
  pd::Msg& metric(std::string_view name, std::string_view desc, std::string_view unit, uint32_t kind, bool monotonic = false) {
    pd::Msg& m = scope->add_msg(2);
    m.set_str(1, name);
    m.set_str(2, desc);
    m.set_str(3, unit);
    pd::Msg& data = m.sub(kind);
    if (kind == 7) {
      data.set_u(2, 2);  // cumulative
      data.set_u(3, monotonic ? 1 : 0);
    }
    return data;
  }
  pd::Msg& point(pd::Msg& data, std::initializer_list<std::pair<const char*, std::string>> attrs) {
    pd::Msg& dp = data.add_msg(1);
    if (start != 0) dp.set_u(2, start);
    dp.set_u(3, now);
    for (const auto& [k, v] : attrs) set_attr_str(dp, k, v);
    return dp;
  }
  static void set_int(pd::Msg& dp, int64_t v) { dp.add(6, pb::kI64).v = static_cast<uint64_t>(v); }
  static void set_double(pd::Msg& dp, double v) { dp.set_double(4, v); }
};

// ---- hostmetrics -------------------------------------------------------------------------------------

class HostMetrics : public Producer {
 public:
  explicit HostMetrics(const cfg::Section& s) {
    s.allow({"collection_interval", "initial_delay", "root_path", "scrapers", "metadata_collection_interval"});
    interval_ms_ = s.duration_ms("collection_interval", 60000);
    delay_ms_ = s.duration_ms("initial_delay", 1000);
    root_ = s.str("root_path");
    for (auto& [name, sc] : s.sub("scrapers").entries()) {
      static const char* kKnown[] = {"cpu", "memory", "load", "filesystem", "network", "disk", "paging", "processes", "system"};
      if (std::find_if(std::begin(kKnown), std::end(kKnown), [&](const char* k) { return name == k; }) == std::end(kKnown))
        s.fail("scraper '" + name + "' is not supported (cpu, memory, load, filesystem, network, disk, paging, processes, system)");
      if (sc.node() != nullptr && sc.node()->is_map()) sc.allow({"metrics", "include_devices", "exclude_devices", "include_fs_types", "exclude_fs_types",
                                                                 "include_mount_points", "exclude_mount_points", "include", "exclude",
                                                                 "resource_attributes", "include_virtual_filesystems", "cpu_average"});
      scrapers_.push_back(name);
    }
    if (scrapers_.empty()) s.fail("at least one scraper is required");
    char host[256] = {};
    gethostname(host, sizeof host - 1);
    host_ = host;
  }
  ~HostMetrics() override { stop(); }
  std::vector<Signal> signals() const override { return {Signal::Metrics}; }

  bool start(Submit submit, std::string&) override {
    submit_ = std::move(submit);
    start_ns_ = static_cast<uint64_t>(wall_ns());
    thread_ = std::thread([this] {
      std::unique_lock<std::mutex> lk(mu_);
      if (cv_.wait_for(lk, std::chrono::milliseconds(delay_ms_), [&] { return stopping_; })) return;
      while (!stopping_) {
        lk.unlock();
        scrape();
        lk.lock();
        cv_.wait_for(lk, std::chrono::milliseconds(interval_ms_), [&] { return stopping_; });
      }
    });
    return true;
  }
  void stop() override {
    {
      std::lock_guard<std::mutex> lk(mu_);
      stopping_ = true;
    }
    cv_.notify_all();
    if (thread_.joinable()) thread_.join();
  }

  void scrape() {
    MetricsBuilder b("github.com/open-telemetry/opentelemetry-collector-contrib/receiver/hostmetricsreceiver", {{"host.name", host_}});
    b.start = start_ns_;
    for (const std::string& sc : scrapers_) {
      if (sc == "cpu") cpu(b);
      else if (sc == "memory") memory(b);
      else if (sc == "load") load(b);
      else if (sc == "filesystem") filesystem(b);
      else if (sc == "network") network(b);
      else if (sc == "disk") disk(b);
      else if (sc == "paging") paging(b);
      else if (sc == "processes") processes(b);
      else if (sc == "system") system(b);
    }
    std::string why;
    if (!submit_(Signal::Metrics, pd::encode(b.req), why)) logf("warn", "hostmetrics: %s", why.c_str());
  }

 private:
  void cpu(MetricsBuilder& b) {
    pd::Msg& data = b.metric("system.cpu.time", "Total seconds each logical CPU spent on each mode.", "s", 7, true);
#ifdef __APPLE__
    natural_t n = 0;
    processor_info_array_t info = nullptr;
    mach_msg_type_number_t count = 0;
    if (host_processor_info(mach_host_self(), PROCESSOR_CPU_LOAD_INFO, &n, &info, &count) != KERN_SUCCESS) return;
    const double hz = static_cast<double>(sysconf(_SC_CLK_TCK));
    for (natural_t i = 0; i < n; ++i) {
      const integer_t* t = info + i * CPU_STATE_MAX;
      const std::string cpu = "cpu" + std::to_string(i);
      static const std::pair<int, const char*> kStates[] = {{CPU_STATE_USER, "user"}, {CPU_STATE_SYSTEM, "system"},
                                                            {CPU_STATE_IDLE, "idle"}, {CPU_STATE_NICE, "nice"}};
      for (const auto& [idx, state] : kStates) MetricsBuilder::set_double(b.point(data, {{"cpu", cpu}, {"state", state}}), t[idx] / hz);
    }
    vm_deallocate(mach_task_self(), reinterpret_cast<vm_address_t>(info), count * sizeof(integer_t));
#else
    std::ifstream f(root_ + "/proc/stat");
    std::string line;
    const double hz = static_cast<double>(sysconf(_SC_CLK_TCK));
    static const char* kStates[] = {"user", "nice", "system", "idle", "wait", "interrupt", "softirq", "steal"};
    while (std::getline(f, line)) {
      if (line.rfind("cpu", 0) != 0 || line.size() < 4 || !std::isdigit(static_cast<unsigned char>(line[3]))) continue;
      std::istringstream ss(line);
      std::string cpu;
      ss >> cpu;
      for (const char* st : kStates) {
        double v = 0;
        ss >> v;
        MetricsBuilder::set_double(b.point(data, {{"cpu", cpu}, {"state", st}}), v / hz);
      }
    }
#endif
  }

  void memory(MetricsBuilder& b) {
    pd::Msg& data = b.metric("system.memory.usage", "Bytes of memory in use.", "By", 7, false);
#ifdef __APPLE__
    vm_statistics64_data_t vm{};
    mach_msg_type_number_t cnt = HOST_VM_INFO64_COUNT;
    if (host_statistics64(mach_host_self(), HOST_VM_INFO64, reinterpret_cast<host_info64_t>(&vm), &cnt) != KERN_SUCCESS) return;
    const int64_t page = static_cast<int64_t>(vm_kernel_page_size);
    const int64_t used = (static_cast<int64_t>(vm.active_count) + vm.wire_count + vm.compressor_page_count) * page;
    MetricsBuilder::set_int(b.point(data, {{"state", "used"}}), used);
    MetricsBuilder::set_int(b.point(data, {{"state", "free"}}), static_cast<int64_t>(vm.free_count) * page);
    MetricsBuilder::set_int(b.point(data, {{"state", "inactive"}}), static_cast<int64_t>(vm.inactive_count) * page);
#else
    std::map<std::string, int64_t> mi;
    std::ifstream f(root_ + "/proc/meminfo");
    std::string k;
    int64_t v;
    std::string unit;
    while (f >> k >> v) {
      std::getline(f, unit);
      mi[k.substr(0, k.size() - 1)] = v * 1024;
    }
    const int64_t total = mi["MemTotal"], free = mi["MemFree"], buffers = mi["Buffers"], cached = mi["Cached"],
                  slab = mi["SReclaimable"];
    MetricsBuilder::set_int(b.point(data, {{"state", "used"}}), total - free - buffers - cached - slab);
    MetricsBuilder::set_int(b.point(data, {{"state", "free"}}), free);
    MetricsBuilder::set_int(b.point(data, {{"state", "buffered"}}), buffers);
    MetricsBuilder::set_int(b.point(data, {{"state", "cached"}}), cached);
    MetricsBuilder::set_int(b.point(data, {{"state", "slab_reclaimable"}}), slab);
#endif
  }

  void load(MetricsBuilder& b) {
    double l[3] = {0, 0, 0};
    if (getloadavg(l, 3) != 3) return;
    const char* names[3] = {"system.cpu.load_average.1m", "system.cpu.load_average.5m", "system.cpu.load_average.15m"};
    for (int i = 0; i < 3; ++i) MetricsBuilder::set_double(b.point(b.metric(names[i], "Average CPU load.", "{thread}", 5), {}), l[i]);
  }

  void filesystem(MetricsBuilder& b) {
    pd::Msg& data = b.metric("system.filesystem.usage", "Filesystem bytes used.", "By", 7, false);
    auto one = [&](const std::string& dev, const std::string& mount, const std::string& type) {
      struct statvfs st{};
      if (statvfs(mount.c_str(), &st) != 0) return;
      const uint64_t bs = st.f_frsize;
      const int64_t total = static_cast<int64_t>(st.f_blocks * bs), avail = static_cast<int64_t>(st.f_bavail * bs),
                    free = static_cast<int64_t>(st.f_bfree * bs);
      for (const auto& [state, v] : {std::pair<const char*, int64_t>{"used", total - free}, {"free", avail}, {"reserved", free - avail}})
        MetricsBuilder::set_int(b.point(data, {{"device", dev}, {"mountpoint", mount}, {"type", type}, {"mode", "rw"}, {"state", state}}), v);
    };
#ifdef __APPLE__
    struct statfs* mnts = nullptr;
    const int n = getmntinfo(&mnts, MNT_NOWAIT);
    for (int i = 0; i < n; ++i) one(mnts[i].f_mntfromname, mnts[i].f_mntonname, mnts[i].f_fstypename);
#else
    FILE* f = setmntent((root_ + "/proc/mounts").c_str(), "r");
    if (f == nullptr) return;
    while (mntent* m = getmntent(f)) {
      const std::string type = m->mnt_type;
      if (type == "proc" || type == "sysfs" || type == "cgroup" || type == "cgroup2" || type == "devpts" || type == "mqueue") continue;
      one(m->mnt_fsname, m->mnt_dir, type);
    }
    endmntent(f);
#endif
  }

  void network(MetricsBuilder& b) {
    pd::Msg& bytes = b.metric("system.network.io", "The number of bytes transmitted and received.", "By", 7, true);
    pd::Msg& packets = b.metric("system.network.packets", "The number of packets transferred.", "{packets}", 7, true);
    pd::Msg& errors = b.metric("system.network.errors", "The number of errors encountered.", "{errors}", 7, true);
    auto put = [&](const std::string& dev, uint64_t rb, uint64_t tb, uint64_t rp, uint64_t tp, uint64_t re, uint64_t te) {
      MetricsBuilder::set_int(b.point(bytes, {{"device", dev}, {"direction", "receive"}}), static_cast<int64_t>(rb));
      MetricsBuilder::set_int(b.point(bytes, {{"device", dev}, {"direction", "transmit"}}), static_cast<int64_t>(tb));
      MetricsBuilder::set_int(b.point(packets, {{"device", dev}, {"direction", "receive"}}), static_cast<int64_t>(rp));
      MetricsBuilder::set_int(b.point(packets, {{"device", dev}, {"direction", "transmit"}}), static_cast<int64_t>(tp));
      MetricsBuilder::set_int(b.point(errors, {{"device", dev}, {"direction", "receive"}}), static_cast<int64_t>(re));
      MetricsBuilder::set_int(b.point(errors, {{"device", dev}, {"direction", "transmit"}}), static_cast<int64_t>(te));
    };
#ifdef __APPLE__
    ifaddrs* ifs = nullptr;
    if (getifaddrs(&ifs) != 0) return;
    for (ifaddrs* i = ifs; i != nullptr; i = i->ifa_next) {
      if (i->ifa_addr == nullptr || i->ifa_addr->sa_family != AF_LINK || i->ifa_data == nullptr) continue;
      const if_data* d = static_cast<const if_data*>(i->ifa_data);
      put(i->ifa_name, d->ifi_ibytes, d->ifi_obytes, d->ifi_ipackets, d->ifi_opackets, d->ifi_ierrors, d->ifi_oerrors);
    }
    freeifaddrs(ifs);
#else
    std::ifstream f(root_ + "/proc/net/dev");
    std::string line;
    while (std::getline(f, line)) {
      const size_t colon = line.find(':');
      if (colon == std::string::npos) continue;
      const std::string dev(trim(line.substr(0, colon)));
      std::istringstream ss(line.substr(colon + 1));
      uint64_t v[16] = {};
      for (uint64_t& x : v) ss >> x;
      put(dev, v[0], v[8], v[1], v[9], v[2], v[10]);
    }
#endif
  }

  void disk(MetricsBuilder& b) {
#ifdef __APPLE__
    (void)b;  // macOS keeps per-disk counters in IOKit; not collected
#else
    pd::Msg& io = b.metric("system.disk.io", "Disk bytes transferred.", "By", 7, true);
    pd::Msg& ops = b.metric("system.disk.operations", "Disk operations count.", "{operations}", 7, true);
    std::ifstream f(root_ + "/proc/diskstats");
    std::string line;
    while (std::getline(f, line)) {
      std::istringstream ss(line);
      uint64_t major, minor, reads, rmerged, rsect, rms, writes, wmerged, wsect;
      std::string dev;
      if (!(ss >> major >> minor >> dev >> reads >> rmerged >> rsect >> rms >> writes >> wmerged >> wsect)) continue;
      MetricsBuilder::set_int(b.point(io, {{"device", dev}, {"direction", "read"}}), static_cast<int64_t>(rsect * 512));
      MetricsBuilder::set_int(b.point(io, {{"device", dev}, {"direction", "write"}}), static_cast<int64_t>(wsect * 512));
      MetricsBuilder::set_int(b.point(ops, {{"device", dev}, {"direction", "read"}}), static_cast<int64_t>(reads));
      MetricsBuilder::set_int(b.point(ops, {{"device", dev}, {"direction", "write"}}), static_cast<int64_t>(writes));
    }
#endif
  }

  void paging(MetricsBuilder& b) {
    pd::Msg& data = b.metric("system.paging.usage", "Swap (unix) or pagefile (windows) usage.", "By", 7, false);
#ifdef __APPLE__
    xsw_usage sw{};
    size_t len = sizeof sw;
    if (sysctlbyname("vm.swapusage", &sw, &len, nullptr, 0) != 0) return;
    MetricsBuilder::set_int(b.point(data, {{"state", "used"}}), static_cast<int64_t>(sw.xsu_used));
    MetricsBuilder::set_int(b.point(data, {{"state", "free"}}), static_cast<int64_t>(sw.xsu_avail));
#else
    std::map<std::string, int64_t> mi;
    std::ifstream f(root_ + "/proc/meminfo");
    std::string k, unit;
    int64_t v;
    while (f >> k >> v) {
      std::getline(f, unit);
      mi[k.substr(0, k.size() - 1)] = v * 1024;
    }
    MetricsBuilder::set_int(b.point(data, {{"state", "used"}}), mi["SwapTotal"] - mi["SwapFree"]);
    MetricsBuilder::set_int(b.point(data, {{"state", "free"}}), mi["SwapFree"]);
#endif
  }

  void processes(MetricsBuilder& b) {
    pd::Msg& data = b.metric("system.processes.count", "Total number of processes in each state.", "{processes}", 7, false);
#ifdef __APPLE__
    const int n = proc_listallpids(nullptr, 0);
    MetricsBuilder::set_int(b.point(data, {{"status", "all"}}), n > 0 ? n : 0);
#else
    std::ifstream f(root_ + "/proc/stat");
    std::string k;
    int64_t v;
    while (f >> k) {
      if (k == "procs_running" && f >> v) MetricsBuilder::set_int(b.point(data, {{"status", "running"}}), v);
      else if (k == "procs_blocked" && f >> v) MetricsBuilder::set_int(b.point(data, {{"status", "blocked"}}), v);
    }
#endif
  }

  void system(MetricsBuilder& b) {
    double up = 0;
#ifdef __APPLE__
    timeval boot{};
    size_t len = sizeof boot;
    if (sysctlbyname("kern.boottime", &boot, &len, nullptr, 0) == 0) up = static_cast<double>(std::time(nullptr) - boot.tv_sec);
#else
    std::ifstream f(root_ + "/proc/uptime");
    f >> up;
#endif
    MetricsBuilder::set_double(b.point(b.metric("system.uptime", "The time the system has been running.", "s", 5), {}), up);
  }

  int64_t interval_ms_, delay_ms_;
  std::string root_, host_;
  std::vector<std::string> scrapers_;
  uint64_t start_ns_ = 0;
  Submit submit_;
  std::mutex mu_;
  std::condition_variable cv_;
  bool stopping_ = false;
  std::thread thread_;
};

// ---- prometheus (scraping) ---------------------------------------------------------------------------

struct ScrapeTarget {
  std::string job, host, path, scheme;
  int port = 0;
  int64_t interval_ms = 60000, timeout_ms = 10000;
  std::vector<std::pair<std::string, std::string>> labels;
};

class PromReceiver : public Producer {
 public:
  explicit PromReceiver(const cfg::Section& s) {
    s.allow({"config", "target_allocator", "use_start_time_metric", "start_time_metric_regex", "trim_metric_suffixes"});
    if (s.has("target_allocator")) s.fail("target_allocator is not supported");
    const cfg::Section c = s.sub("config");
    c.allow({"global", "scrape_configs"});
    int64_t global_interval = 60000;
    if (c.has("global")) {
      const cfg::Section g = c.sub("global");
      g.allow({"scrape_interval", "scrape_timeout", "evaluation_interval", "external_labels"});
      global_interval = g.duration_ms("scrape_interval", 60000);
    }
    for (const cfg::Section& sc : c.seq("scrape_configs")) {
      sc.allow({"job_name", "scrape_interval", "scrape_timeout", "metrics_path", "scheme", "static_configs", "honor_labels",
                "honor_timestamps", "params", "metric_relabel_configs", "relabel_configs"});
      const std::string job = sc.str("job_name");
      if (job.empty()) sc.fail("job_name is required");
      if (sc.has("metric_relabel_configs") || sc.has("relabel_configs")) sc.fail("relabeling is not supported");
      for (const cfg::Section& st : sc.seq("static_configs")) {
        st.allow({"targets", "labels"});
        for (const std::string& t : st.list("targets")) {
          ScrapeTarget tg;
          tg.job = job;
          tg.path = sc.str("metrics_path", "/metrics");
          tg.scheme = sc.str("scheme", "http");
          tg.interval_ms = sc.duration_ms("scrape_interval", global_interval);
          tg.timeout_ms = sc.duration_ms("scrape_timeout", std::min<int64_t>(10000, tg.interval_ms));
          std::string addr = t;
          if (addr.rfind("localhost:", 0) == 0) addr = "127.0.0.1" + addr.substr(9);
          if (!split_host_port(addr, tg.host, tg.port)) st.fail("invalid target " + t);
          tg.labels.emplace_back("instance", t);
          for (auto& [k, v] : st.sub("labels").entries()) tg.labels.emplace_back(k, v.value());
          targets_.push_back(std::move(tg));
        }
      }
    }
    if (targets_.empty()) s.fail("config.scrape_configs needs at least one static target");
  }
  ~PromReceiver() override { stop(); }
  std::vector<Signal> signals() const override { return {Signal::Metrics}; }

  bool start(Submit submit, std::string&) override {
    submit_ = std::move(submit);
    for (size_t i = 0; i < targets_.size(); ++i)
      threads_.emplace_back([this, i] {
        const ScrapeTarget& t = targets_[i];
        std::unique_lock<std::mutex> lk(mu_);
        while (!stopping_) {
          lk.unlock();
          scrape(t);
          lk.lock();
          cv_.wait_for(lk, std::chrono::milliseconds(t.interval_ms), [&] { return stopping_; });
        }
      });
    return true;
  }
  void stop() override {
    {
      std::lock_guard<std::mutex> lk(mu_);
      stopping_ = true;
    }
    cv_.notify_all();
    for (auto& t : threads_)
      if (t.joinable()) t.join();
    threads_.clear();
  }

  // Parses the text exposition format into a metrics request (exposed for tests).
  static std::string convert(const std::string& text, const ScrapeTarget& t, bool up, double duration_s) {
    std::vector<std::pair<std::string, std::string>> res = {{"service.name", t.job}};
    for (const auto& [k, v] : t.labels)
      if (k == "instance") res.emplace_back("service.instance.id", v);
    res.emplace_back("server.address", t.host);
    res.emplace_back("server.port", std::to_string(t.port));
    MetricsBuilder b("github.com/open-telemetry/opentelemetry-collector-contrib/receiver/prometheusreceiver", res);
    std::map<std::string, std::string> types, helps;
    struct Sample {
      std::string name;
      std::vector<std::pair<std::string, std::string>> labels;
      double value;
    };
    std::vector<Sample> samples;
    std::istringstream in(text);
    std::string line;
    while (std::getline(in, line)) {
      line = std::string(trim(line));
      if (line.empty()) continue;
      if (line[0] == '#') {
        std::istringstream ls(line.substr(1));
        std::string kw, name;
        ls >> kw >> name;
        std::string rest;
        std::getline(ls, rest);
        if (kw == "TYPE") types[name] = std::string(trim(rest));
        else if (kw == "HELP") helps[name] = std::string(trim(rest));
        continue;
      }
      Sample s;
      size_t i = 0;
      while (i < line.size() && line[i] != '{' && line[i] != ' ') ++i;
      s.name = line.substr(0, i);
      if (i < line.size() && line[i] == '{') {
        ++i;
        while (i < line.size() && line[i] != '}') {
          const size_t eq = line.find('=', i);
          if (eq == std::string::npos) break;
          std::string k(trim(std::string_view(line).substr(i, eq - i)));
          size_t q = line.find('"', eq);
          std::string v;
          size_t j = q + 1;
          for (; j < line.size() && line[j] != '"'; ++j) {
            if (line[j] == '\\' && j + 1 < line.size()) {
              ++j;
              v.push_back(line[j] == 'n' ? '\n' : line[j]);
            } else {
              v.push_back(line[j]);
            }
          }
          s.labels.emplace_back(k, v);
          i = j + 1;
          while (i < line.size() && (line[i] == ',' || line[i] == ' ')) ++i;
        }
        ++i;
      }
      std::istringstream vs(line.substr(std::min(i, line.size())));
      std::string val;
      vs >> val;
      s.value = val == "+Inf" ? HUGE_VAL : val == "-Inf" ? -HUGE_VAL : val == "NaN" ? std::nan("") : std::strtod(val.c_str(), nullptr);
      samples.push_back(std::move(s));
    }
    // Group: histograms/summaries collect _bucket/_sum/_count/quantile samples by label set.
    auto base_of = [&](const std::string& n) {
      for (const char* suf : {"_bucket", "_sum", "_count"}) {
        const std::string sfx = suf;
        if (n.size() > sfx.size() && n.compare(n.size() - sfx.size(), sfx.size(), sfx) == 0) {
          const std::string b2 = n.substr(0, n.size() - sfx.size());
          if (types.count(b2) && (types[b2] == "histogram" || types[b2] == "summary")) return b2;
        }
      }
      return n;
    };
    std::map<std::string, pd::Msg*> metric_data;
    std::map<std::string, pd::Msg*> points;  // name + labels (without le/quantile) -> data point
    for (const Sample& s : samples) {
      const std::string base = base_of(s.name);
      const std::string type = types.count(base) ? types[base] : "untyped";
      pd::Msg*& data = metric_data[base];
      if (data == nullptr) {
        const uint32_t kind = type == "counter" ? 7 : type == "histogram" ? 9 : type == "summary" ? 11 : 5;
        data = &b.metric(base, helps[base], "", kind, type == "counter");
        if (kind == 9) data->set_u(2, 2);
      }
      std::vector<std::pair<std::string, std::string>> labels;
      std::string le, quantile;
      for (const auto& [k, v] : s.labels) {
        if (k == "le" && type == "histogram") le = v;
        else if (k == "quantile" && type == "summary") quantile = v;
        else labels.emplace_back(k, v);
      }
      std::sort(labels.begin(), labels.end());
      std::string key = base;
      for (const auto& [k, v] : labels) key += "|" + k + "=" + v;
      pd::Msg*& dp = points[key];
      if (dp == nullptr) {
        dp = &data->add_msg(1);
        dp->set_u(3, b.now);
        for (const auto& [k, v] : labels) set_attr_str(*dp, k, v);
        for (const auto& [k, v] : t.labels)
          if (k != "instance") set_attr_str(*dp, k, v);
      }
      if (type == "histogram") {
        if (s.name == base + "_sum") dp->set_double(5, s.value);
        else if (s.name == base + "_count") dp->set_u(4, static_cast<uint64_t>(s.value));
        else if (!le.empty()) {  // cumulative buckets -> per-bucket counts (fixed up below)
          pd::Value* bounds = dp->get(7);
          if (bounds == nullptr) bounds = &dp->add(7, pb::kLen);
          pd::Value* counts = dp->get(6);
          if (counts == nullptr) counts = &dp->add(6, pb::kLen);
          uint64_t c = static_cast<uint64_t>(s.value);
          for (int k = 0; k < 8; ++k) counts->s.push_back(static_cast<char>(c >> (8 * k)));
          if (le != "+Inf") {
            const double d = std::strtod(le.c_str(), nullptr);
            uint64_t bits;
            std::memcpy(&bits, &d, 8);
            for (int k = 0; k < 8; ++k) bounds->s.push_back(static_cast<char>(bits >> (8 * k)));
          }
        }
      } else if (type == "summary") {
        if (s.name == base + "_sum") dp->set_double(5, s.value);
        else if (s.name == base + "_count") dp->set_u(4, static_cast<uint64_t>(s.value));
        else if (!quantile.empty()) {
          pd::Msg& q = dp->add_msg(6);
          q.set_double(1, std::strtod(quantile.c_str(), nullptr));
          q.set_double(2, s.value);
        }
      } else {
        MetricsBuilder::set_double(*dp, s.value);
      }
    }
    for (auto& [key, dp] : points) {  // histogram buckets arrive cumulative; OTLP wants per-bucket counts
      pd::Value* counts = dp->get(6);
      if (counts == nullptr) continue;
      uint64_t prev = 0;
      for (size_t i = 0; i + 8 <= counts->s.size(); i += 8) {
        uint64_t c = 0;
        for (int k = 7; k >= 0; --k) c = (c << 8) | static_cast<uint8_t>(counts->s[i + static_cast<size_t>(k)]);
        const uint64_t per = c >= prev ? c - prev : 0;
        prev = c;
        for (int k = 0; k < 8; ++k) counts->s[i + static_cast<size_t>(k)] = static_cast<char>(per >> (8 * k));
      }
    }
    MetricsBuilder::set_double(b.point(b.metric("up", "The scraping was successful", "", 5), {}), up ? 1 : 0);
    MetricsBuilder::set_double(b.point(b.metric("scrape_duration_seconds", "Duration of the scrape", "s", 5), {}), duration_s);
    MetricsBuilder::set_double(b.point(b.metric("scrape_samples_scraped", "The number of samples the target exposed", "", 5), {}),
                               static_cast<double>(samples.size()));
    return pd::encode(b.req);
  }

 private:
  void scrape(const ScrapeTarget& t) {
    const int64_t t0 = mono_ns();
    net::TlsOptions tls;
    tls.enabled = t.scheme == "https";
    HttpClient c(t.host, t.port, static_cast<int>(t.timeout_ms), tls);
    c.set_body_limit(64u << 20);
    const HttpClient::Result r = c.get(t.path, "Accept: text/plain;version=0.0.4\r\n");
    const bool ok = r.status == 200;
    const std::string req = convert(ok ? r.body : "", t, ok, static_cast<double>(mono_ns() - t0) / 1e9);
    std::string why;
    if (!submit_(Signal::Metrics, std::string(req), why)) logf("warn", "prometheus receiver: %s", why.c_str());
  }

  std::vector<ScrapeTarget> targets_;
  Submit submit_;
  std::mutex mu_;
  std::condition_variable cv_;
  bool stopping_ = false;
  std::vector<std::thread> threads_;
};

// ---- filelog ------------------------------------------------------------------------------------------

struct Operator {
  std::string type, parse_from = "body", parse_to = "attributes", on_error = "send";
  std::unique_ptr<std::regex> re;
  std::vector<std::string> groups;
  // severity parser
  std::map<std::string, int> severity_map;
};

class Filelog : public Producer {
 public:
  explicit Filelog(const cfg::Section& s) {
    s.allow({"include", "exclude", "start_at", "poll_interval", "include_file_name", "include_file_path", "include_file_name_resolved",
             "include_file_path_resolved", "max_log_size", "encoding", "operators", "fingerprint_size", "max_concurrent_files",
             "multiline", "storage", "retry_on_failure", "attributes", "resource", "delete_after_read", "force_flush_period"});
    include_ = s.list("include");
    if (include_.empty()) s.fail("include is required");
    exclude_ = s.list("exclude");
    start_end_ = s.str("start_at", "end") == "end";
    poll_ms_ = s.duration_ms("poll_interval", 200);
    file_name_ = s.boolean("include_file_name", true);
    file_path_ = s.boolean("include_file_path", false);
    max_line_ = static_cast<size_t>(s.num("max_log_size", 1 << 20));
    const std::string enc = s.str("encoding", "utf-8");
    if (enc != "utf-8" && enc != "utf8" && enc != "nop") s.fail("encoding must be utf-8");
    if (s.has("multiline")) {
      const cfg::Section m = s.sub("multiline");
      m.allow({"line_start_pattern", "line_end_pattern"});
      if (m.has("line_end_pattern")) m.fail("line_end_pattern is not supported; use line_start_pattern");
      multiline_ = std::make_unique<std::regex>(m.str("line_start_pattern"));
    }
    for (auto& [k, v] : s.sub("attributes").entries()) attrs_.emplace_back(k, v.value());
    for (auto& [k, v] : s.sub("resource").entries()) resource_.emplace_back(k, v.value());
    for (const cfg::Section& o : s.seq("operators")) {
      o.allow({"type", "id", "regex", "parse_from", "parse_to", "on_error", "output", "mapping", "preset", "if", "timestamp", "severity"});
      Operator op;
      op.type = o.str("type");
      op.parse_from = o.str("parse_from", op.type == "severity_parser" ? "attributes.level" : "body");
      op.parse_to = o.str("parse_to", "attributes");
      op.on_error = o.str("on_error", "send");
      if (op.type == "regex_parser") {
        const std::string re = o.str("regex");
        std::string ecma = re;
        for (size_t i = ecma.find("(?P<"); i != std::string::npos; i = ecma.find("(?P<", i + 1)) {
          const size_t e = ecma.find('>', i);
          op.groups.push_back(ecma.substr(i + 4, e - i - 4));
          ecma.erase(i + 1, e - i);
        }
        for (size_t i = ecma.find("(?<"); i != std::string::npos; i = ecma.find("(?<", i + 1)) {
          const size_t e = ecma.find('>', i);
          op.groups.push_back(ecma.substr(i + 3, e - i - 3));
          ecma.erase(i + 1, e - i);
        }
        try {
          op.re = std::make_unique<std::regex>(ecma);
        } catch (const std::regex_error&) {
          o.fail("invalid regex");
        }
      } else if (op.type == "severity_parser") {
        for (auto& [sev, vals] : o.sub("mapping").entries()) {
          int num = 0;
          for (int i = 0; i < om::kSeverity.count; ++i) {
            std::string n = std::string(om::kSeverity.names[i]).substr(16);
            for (char& c : n) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
            if (n == sev) num = i;
          }
          if (vals.node() != nullptr && vals.node()->is_seq())
            for (const yaml::Node& v : vals.node()->seq) op.severity_map[v.value] = num;
          else op.severity_map[vals.value()] = num;
        }
      } else if (op.type != "json_parser") {
        o.fail("operator type '" + op.type + "' is not supported (json_parser, regex_parser, severity_parser)");
      }
      operators_.push_back(std::move(op));
    }
  }
  ~Filelog() override { stop(); }
  std::vector<Signal> signals() const override { return {Signal::Logs}; }

  bool start(Submit submit, std::string&) override {
    submit_ = std::move(submit);
    first_poll_ = true;
    thread_ = std::thread([this] {
      std::unique_lock<std::mutex> lk(mu_);
      while (!stopping_) {
        lk.unlock();
        poll();
        lk.lock();
        cv_.wait_for(lk, std::chrono::milliseconds(poll_ms_), [&] { return stopping_; });
      }
    });
    return true;
  }
  void stop() override {
    {
      std::lock_guard<std::mutex> lk(mu_);
      stopping_ = true;
    }
    cv_.notify_all();
    if (thread_.joinable()) thread_.join();
  }

 private:
  struct FileState {
    uint64_t offset = 0;
    ino_t inode = 0;
    std::string partial;
    std::string pending;  // multiline: the entry being assembled
  };

  void poll() {
    std::vector<std::string> files;
    for (const std::string& pat : include_) {
      glob_t g{};
      if (glob(pat.c_str(), 0, nullptr, &g) == 0)
        for (size_t i = 0; i < g.gl_pathc; ++i) {
          const std::string f = g.gl_pathv[i];
          bool excluded = false;
          for (const std::string& ex : exclude_)
            if (fnmatch(ex.c_str(), f.c_str(), 0) == 0) excluded = true;
          if (!excluded) files.push_back(f);
        }
      globfree(&g);
    }
    pd::Msg req(&om::LogsRequest);
    pd::Msg& rl = req.add_msg(1);
    for (const auto& [k, v] : resource_) set_attr_str(rl.sub(1), k, v);
    pd::Msg& sl = rl.add_msg(2);
    size_t n = 0;
    for (const std::string& f : files) {
      struct stat st{};
      if (stat(f.c_str(), &st) != 0) continue;
      FileState& fs = state_[f];
      const bool known = fs.inode != 0;
      if (fs.inode != st.st_ino || static_cast<uint64_t>(st.st_size) < fs.offset) {  // new, rotated or truncated
        fs = FileState{};
        fs.inode = st.st_ino;
        fs.offset = (!known && first_poll_ && start_end_) ? static_cast<uint64_t>(st.st_size) : 0;
      }
      if (static_cast<uint64_t>(st.st_size) == fs.offset) continue;
      std::ifstream in(f, std::ios::binary);
      in.seekg(static_cast<std::streamoff>(fs.offset));
      std::string chunk(static_cast<size_t>(st.st_size) - fs.offset, '\0');
      in.read(chunk.data(), static_cast<std::streamsize>(chunk.size()));
      chunk.resize(static_cast<size_t>(in.gcount()));
      fs.offset += chunk.size();
      std::string data = fs.partial + chunk;
      size_t start = 0;
      while (true) {
        const size_t nl = data.find('\n', start);
        if (nl == std::string::npos) break;
        std::string line = data.substr(start, nl - start);
        if (!line.empty() && line.back() == '\r') line.pop_back();
        if (line.size() > max_line_) line.resize(max_line_);
        start = nl + 1;
        if (multiline_) {
          if (std::regex_search(line, *multiline_) && !fs.pending.empty()) {
            emit(sl, fs.pending, f);
            ++n;
            fs.pending.clear();
          }
          fs.pending += (fs.pending.empty() ? "" : "\n") + line;
          continue;
        }
        emit(sl, line, f);
        ++n;
      }
      fs.partial = data.substr(start);
    }
    first_poll_ = false;
    if (n == 0) return;
    std::string why;
    if (!submit_(Signal::Logs, pd::encode(req), why)) logf("warn", "filelog: %s", why.c_str());
  }

  void emit(pd::Msg& sl, const std::string& line, const std::string& file) {
    pd::Msg& rec = sl.add_msg(2);
    const uint64_t now = static_cast<uint64_t>(wall_ns());
    rec.set_u(11, now);
    pd::any_set_str(rec.sub(5), line);
    pd::Attrs a = pd::attrs_of(&rec);
    if (file_name_) {
      const size_t slash = file.rfind('/');
      pd::any_set_str(a.upsert("log.file.name"), slash == std::string::npos ? file : file.substr(slash + 1));
    }
    if (file_path_) pd::any_set_str(a.upsert("log.file.path"), file);
    for (const auto& [k, v] : attrs_) pd::any_set_str(a.upsert(k), v);
    for (const Operator& op : operators_) {
      std::string src = line;
      if (op.parse_from.rfind("attributes.", 0) == 0) {
        pd::Msg* v = a.find(op.parse_from.substr(11));
        src = v != nullptr ? pd::any_string(*v) : "";
      }
      if (op.type == "json_parser") {
        Json j;
        if (!JsonReader(src).parse(j) || j.k != Json::Obj) continue;
        for (const auto& [k, v] : j.o) json_to_any(v, a.upsert(k));
      } else if (op.type == "regex_parser") {
        std::smatch m;
        if (!std::regex_search(src, m, *op.re)) continue;
        for (size_t g = 0; g < op.groups.size() && g + 1 < m.size(); ++g)
          if (m[g + 1].matched) pd::any_set_str(a.upsert(op.groups[g]), m[g + 1].str());
      } else if (op.type == "severity_parser") {
        auto it = op.severity_map.find(src);
        int num = it != op.severity_map.end() ? it->second : 0;
        if (num == 0) {
          std::string up = src;
          for (char& c : up) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
          static const std::pair<const char*, int> kDefaults[] = {{"TRACE", 1}, {"DEBUG", 5}, {"INFO", 9}, {"WARN", 13},
                                                                  {"WARNING", 13}, {"ERROR", 17}, {"FATAL", 21}, {"CRITICAL", 21}};
          for (const auto& [n, v] : kDefaults)
            if (up == n) num = v;
        }
        if (num != 0) rec.set_u(2, static_cast<uint64_t>(num));
        rec.set_str(3, src);
      }
    }
  }

  std::vector<std::string> include_, exclude_;
  bool start_end_ = true, first_poll_ = true, file_name_ = true, file_path_ = false;
  int64_t poll_ms_ = 200;
  size_t max_line_ = 1 << 20;
  std::unique_ptr<std::regex> multiline_;
  std::vector<std::pair<std::string, std::string>> attrs_, resource_;
  std::vector<Operator> operators_;
  std::map<std::string, FileState> state_;
  Submit submit_;
  std::mutex mu_;
  std::condition_variable cv_;
  bool stopping_ = false;
  std::thread thread_;
};

}  // namespace

bool is_producer(const std::string& t) { return t == "zipkin" || t == "hostmetrics" || t == "prometheus" || t == "filelog"; }

std::unique_ptr<Producer> make_producer(const std::string& t, const cfg::Section& s) {
  if (t == "zipkin") return std::make_unique<Zipkin>(s);
  if (t == "hostmetrics") return std::make_unique<HostMetrics>(s);
  if (t == "prometheus") return std::make_unique<PromReceiver>(s);
  if (t == "filelog") return std::make_unique<Filelog>(s);
  s.fail("unknown receiver " + t);
}

// For tests: Prometheus text -> an OTLP metrics request.
std::string prometheus_text_to_otlp(const std::string& text, const std::string& job, const std::string& instance) {
  ScrapeTarget t;
  t.job = job;
  t.labels.emplace_back("instance", instance);
  split_host_port(instance, t.host, t.port);
  return PromReceiver::convert(text, t, true, 0.01);
}

}  // namespace otl
