// otl-sink: fake OTLP/HTTP backend. GET /stats returns JSON counters, POST /reset zeroes them.

#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <thread>

#include "sink.hpp"
#include "util.hpp"

using namespace otl;

namespace {
volatile std::sig_atomic_t g_stop = 0;
void on_signal(int) { g_stop = 1; }
}  // namespace

int main(int argc, char** argv) {
  SinkConfig cfg;
  for (int i = 1; i + 1 < argc; i += 2) {
    const std::string a = argv[i];
    const char* v = argv[i + 1];
    if (a == "--listen") cfg.listen = v;
    else if (a == "--workers") cfg.workers = std::atoi(v);
    else if (a == "--fail-first") cfg.fail_first = std::atoi(v);
    else if (a == "--fail-status") cfg.fail_status = std::atoi(v);
    else if (a == "--fail-rate") cfg.fail_rate = std::atof(v);
    else if (a == "--delay-ms") cfg.delay_ms = std::atoi(v);
    else if (a == "--mode" && (std::string(v) == "validate" || std::string(v) == "count")) cfg.validate = std::string(v) == "validate";
    else {
      std::fprintf(stderr,
                   "usage: otl-sink [--listen HOST:PORT] [--workers N] [--fail-first N] [--fail-status S] "
                   "[--fail-rate F] [--delay-ms N] [--mode validate|count]\n");
      return 2;
    }
  }
  std::signal(SIGPIPE, SIG_IGN);
  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);
  Sink sink(cfg);
  std::string err;
  if (!sink.start(&err)) {
    logf("error", "sink start failed: %s", err.c_str());
    return 1;
  }
  logf("info", "otl-sink listening on %s (port %d)", cfg.listen.c_str(), sink.port());
  while (!g_stop) std::this_thread::sleep_for(std::chrono::milliseconds(100));
  sink.stop();
  std::printf("%s\n", sink.json().c_str());
  return 0;
}
