# OtelLite

OtelLite is an independent OTLP collector for traces, metrics, logs and development profiles. It receives telemetry over HTTP or gRPC, processes and routes it through YAML pipelines, and exports it with batching, retries and optional disk queues.

Choose C++, .NET 10 JIT or .NET 10 NativeAOT. All three share the same processors and connectors. The .NET builds keep the collector core in managed code and include the native component library.

[Quickstart](#quickstart) · [Performance](#performance) · [Configuration](docs/Configuration.md) · [Build and test](docs/Development.md) · [Architecture](docs/Architecture.md)

## Why I built OtelLite

I manage a lot of systems. What surprised me was how quickly the logs from all their components added up. The logs I relied on to troubleshoot problems had started to cause a few of their own.

I wanted a collector that could keep up with that volume while leaving more CPU and memory for the applications I run. I also wanted to know how many records actually reached their destination with filtering, routing and batching turned on. If you've run into the same problem, I hope OtelLite helps.

## Performance

In a [pipeline with processors and connectors enabled](bench/components/pipeline.yaml), OtelLite delivered **3.67× to 4.05× as many log records per second** as OpenTelemetry Collector Contrib v0.166.0 (Go).

| Collector | Protobuf logs delivered/s | Throughput vs Go | Peak memory | CPU seconds per million logs |
| --- | ---: | ---: | ---: | ---: |
| Go Contrib | 846,862 | 1.00× | 342.2 MiB | 5.05 |
| OtelLite C++ | 3,350,575 | 3.96× | 32.3 MiB | 1.28 |
| OtelLite .NET JIT | 3,432,241 | 4.05× | 125.1 MiB | 1.36 |
| OtelLite .NET NativeAOT | 3,108,749 | 3.67× | 73.5 MiB | 1.51 |

.NET JIT delivered the most logs per second. C++ had the lowest peak memory and used the least CPU time per million logs. NativeAOT delivered 91% of JIT's throughput with 41% less peak memory.

I set two stretch goals for OtelLite against Go.

- **Cut peak memory by 50%.** All three editions used less than half of Go's median peak memory in each of the eight workloads.
- **Reach 100× throughput.** The log and trace tests reached **2.52× to 6.22×** Go's throughput at saturation. The 100× goal remains open.

The table shows medians from three saturation trials per collector on an Apple M4 with 16 GB of memory and 64 concurrent connections. Both the destination and the count connector accounted for every log sent during the timed trials. Throughput includes the time to drain both outputs. Memory is the collector's sampled peak macOS physical footprint.

These tests used December 2026 development builds. The trace tests reused IDs, so the tail sampler could reuse earlier decisions. Results for workloads with mostly new trace IDs may differ.

[Benchmark setup and limitations](docs/benchmarks/README.md) · [All workloads](docs/benchmarks/Comparison.csv) · [Individual trials](docs/benchmarks/Trials.csv)

## Quickstart

Open **Releases** on this repository. Download `SHA256SUMS` and one archive for your platform. Use `linux-x64` for Ubuntu 24.04 on Intel or AMD, `linux-arm64` for Ubuntu 24.04 on ARM64, or `osx-arm64` for Apple Silicon.

| Edition | Archive name | Executable |
| --- | --- | --- |
| C++ | `otellite-cpp-<platform>.tar.gz` | `otelcol-cpp` |
| .NET JIT with runtime | `otellite-dotnet-jit-<platform>.tar.gz` | `otelcol-dotnet` |
| .NET NativeAOT | `otellite-dotnet-aot-<platform>.tar.gz` | `otelcol-dotnet` |

Install the [runtime dependencies](docs/Distribution.md#runtime-dependencies). The macOS builds have no Developer ID signature or notarization. You can also [build from source](docs/Development.md).

For example, on Linux x64, verify and unpack the C++ archive in a new directory.

```sh
archive=otellite-cpp-linux-x64.tar.gz
grep -F "  $archive" SHA256SUMS | sha256sum --check - &&
  tar -xzf "$archive" &&
  cd "${archive%.tar.gz}" &&
  ./otelcol-cpp --config local.yaml
```

On macOS use `shasum -a 256 -c -` for the checksum step. For .NET, keep all extracted files together and run `./otelcol-dotnet --config local.yaml`. Neither .NET edition needs a separate SDK installation.

In another terminal, enter the **same extracted directory** and send one log record.

```sh
curl -fsS http://127.0.0.1:13133/
curl -fsS -H 'Content-Type: application/json' --data-binary @log.json http://127.0.0.1:4318/v1/logs
```

Look for a log summary in the first terminal. Press Ctrl+C to drain and stop. The [example configuration](examples/local.yaml) listens only on loopback, accepts OTLP/gRPC on port 4317 and OTLP/HTTP on port 4318, and prints summaries locally.

## Configure a pipeline

Start with [local.yaml](examples/local.yaml). Replace the `debug` exporter with your destination and reference it in each pipeline. Place processors such as `resource`, `filter` or `tail_sampling` before `batch`. Use `forward`, `routing` or `count` to connect pipelines.

OtelLite supports a subset of the upstream OpenTelemetry Collector configuration and expression language. Check the [component list and deployment limits](docs/Configuration.md) before migrating a configuration or exposing a receiver to the network.

## Source layout

| Directory | Contents |
| --- | --- |
| [cpp](cpp/) | Collector, shared component library, test suite and load tools |
| [dotnet/src/OtelLite](dotnet/src/OtelLite/) | Managed host for both JIT and NativeAOT |
| [dotnet/tests/OtelLite.Tests](dotnet/tests/OtelLite.Tests/) | Managed tests, fixtures and microbenchmarks |
| [examples](examples/) | Loopback configuration and sample log |
| [bench](bench/) | Integration tests, interoperability checks and benchmark drivers |
| [tools](tools/) | Release packaging and HPACK table generation |

## Releases

The [GitHub Actions workflow](.github/workflows/release.yml) builds and tests all three editions on each platform. Pull requests to `main` and manual runs produce downloadable workflow artifacts. A successful push to `main`, including a merge, also publishes a GitHub Release tagged `main-<12-character-commit>` with nine archives and `SHA256SUMS`.

## License

[Apache License 2.0](LICENSE) permits personal and commercial use, modification and redistribution without a license fee. When redistributing, include the license, retain applicable notices and identify modified files. See [NOTICE](NOTICE) and [third-party licenses](THIRD_PARTY_NOTICES.md).

OtelLite is an independent project and is unaffiliated with the OpenTelemetry project or the CNCF.
