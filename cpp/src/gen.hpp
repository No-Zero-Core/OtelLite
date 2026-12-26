#pragma once

// Builds realistic OTLP export requests (shaped like HTTP-server instrumentation output) for the
// load generator and the tests.

#include <cstdint>
#include <vector>

#include "otlp.hpp"

namespace otl::gen {

struct Shape {
  int resources = 1;
  int scopes = 1;
};

std::vector<uint8_t> traces(uint64_t seed, int spans, Shape shape = {});
std::vector<uint8_t> logs(uint64_t seed, int records, Shape shape = {});
// `points` is the total number of metric data points, spread over gauges, sums, histograms,
// exponential histograms and summaries.
std::vector<uint8_t> metrics(uint64_t seed, int points, Shape shape = {});
// `samples` profile samples, with a request-wide dictionary (strings, functions, locations, stacks).
std::vector<uint8_t> profiles(uint64_t seed, int samples, Shape shape = {});
std::vector<uint8_t> request(Signal s, uint64_t seed, int items, Shape shape = {});

}  // namespace otl::gen
