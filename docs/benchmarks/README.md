# Collector benchmarks

These measurements come from a 26–27 December 2026 development run on an Apple M4 with 16 GB of memory. They predate the distribution builds. The load generator, collector and sinks shared the machine. The baseline was OpenTelemetry Collector Contrib v0.166.0.

[Comparison.csv](Comparison.csv) contains aggregate results, including comparisons with the previous development build. [Trials.csv](Trials.csv) contains the measured runs and separate warm-ups. The [pipeline configuration](../../bench/components/pipeline.yaml) includes attribute and resource edits, filtering, transforms, sampling, batching, forwarding, routing and counting.

## Saturation

Median records delivered per second over three trials with 64 connections. Each rate includes the time to drain both the forwarded data and the count metrics.

| Workload | Go Contrib | C++ | .NET JIT | .NET NativeAOT |
| --- | ---: | ---: | ---: | ---: |
| Protobuf spans | 429,180 | 2,668,941 | 2,600,180 | 2,293,910 |
| Protobuf logs | 846,862 | 3,350,575 | 3,432,241 | 3,108,749 |
| JSON spans | 424,460 | 1,747,473 | 1,068,395 | 1,292,720 |
| Zstd protobuf spans | 454,533 | 2,545,171 | 2,296,950 | 2,413,240 |

The 80 timed trials delivered and counted all 1,746,856,900 sent records with no recorded refusals. Go refused 409 requests during warm-up. Fixed-rate runs use a validating sink and saturation runs use a counting sink. The aggregate file also covers fixed loads of 50,000 and 200,000 spans per second. Only one trial per implementation was run for each fixed-rate JSON and zstd workload.

The memory measure is the sampled peak macOS physical footprint of the collector process. The trial data also includes RSS. At these loads, the median peak footprint of each OtelLite edition was less than half of Go's for each of the eight workloads.

The generator cycles through 32 payloads. Repeated trace IDs can reuse earlier tail-sampling decisions. The separate `trace_check.py` checks new trace IDs and intentional filtering for correctness. These rates should not be used to size a workload dominated by new trace IDs.

## Reproduce on Apple Silicon

Follow the [build prerequisites](../Development.md) and run the commands from the repository root. Use a matching Go Contrib executable and set `GO_CONTRIB` to its absolute path. Use an empty output directory for each run. The memory sampler uses macOS libproc.

```sh
cmake -S cpp -B cpp/build -G Ninja -DCMAKE_BUILD_TYPE=Release -DOTL_NATIVE=ON -DOTL_REQUIRE_FEATURES=ON
cmake --build cpp/build --parallel 4
dotnet publish dotnet/src/OtelLite -c Release -o bin/dotnet-jit
dotnet publish dotnet/src/OtelLite -c Release -r osx-arm64 -p:PublishAot=true -o bin/dotnet-aot
python3 -B bench/components/trace_check.py --go "$GO_CONTRIB" --out results/trace-check
python3 -B bench/components/benchmark.py --go "$GO_CONTRIB" --out results/components
```

For a short functional check, pass `--smoke` to `benchmark.py` and use another output directory. The driver writes per-implementation JSON files and logs. The CSV files above are a snapshot of the historical run.

## Core interoperability

The core checks use the upstream Go core collector. Set `GO_COLLECTOR` to its absolute path and build the local executables as above. The Go baseline is not vendored.

```sh
args='--listen {LISTEN} --grpc-listen {GRPC_LISTEN} --endpoint {EXPORT} --protocol {PROTOCOL} --compression {COMPRESSION} --encoding {ENCODING}'
bench/interop_matrix.sh "$PWD/cpp/build/otelcol-cpp $args"
bench/tls_interop.sh "$PWD/cpp/build/otelcol-cpp"
python3 -B bench/run_bench.py --duration 20
```
