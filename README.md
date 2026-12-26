# OtelLite

OtelLite is an independent OpenTelemetry Protocol (OTLP) collector for logs, traces, metrics and development profiles. YAML pipelines connect HTTP and gRPC receivers to processors, connectors and exporters.

[Downloads](https://github.com/No-Zero-Core/OtelLite/releases) · [Configuration](docs/Configuration.md) · [Build and test](docs/Development.md) · [Architecture](docs/Architecture.md)

## Why I built it

I manage a complex system, with multiple components, and a tonne of logs. Sometimes, the OTEL collector wasn't keeping up. I needed to keep those logs and leave more CPU and memory for my applications. I like more performance, so I built a collector in two languages, ran it three ways and benchmarked it against Go.

## Performance

With [processors and connectors enabled](bench/components/pipeline.yaml), OtelLite delivered **3.67–4.05×** as many logs per second as Go.

| Collector | Logs delivered/s | Peak memory | CPU seconds per million logs |
| --- | ---: | ---: | ---: |
| Go Contrib v0.166.0 | 846,862 | 342.2 MiB | 5.05 |
| C++ | 3,350,575 | 32.3 MiB | 1.28 |
| .NET JIT | 3,432,241 | 125.1 MiB | 1.36 |
| .NET NativeAOT | 3,108,749 | 73.5 MiB | 1.51 |

Medians from three Protobuf log trials per collector on a 16 GB Apple M4 with 64 connections. Rates include queue drain time. [Full benchmarks and caveats](docs/benchmarks/README.md)

## Quickstart

[Install the runtime dependencies](docs/Distribution.md) and unpack your [release archive](https://github.com/No-Zero-Core/OtelLite/releases/latest). Start one collector in the extracted directory.

- **C++** `./otelcol-cpp --config local.yaml`
- **.NET** `./otelcol-dotnet --config local.yaml`

Send a log from a second terminal in the same directory.

```sh
curl -fsS -H 'Content-Type: application/json' --data-binary @log.json http://127.0.0.1:4318/v1/logs
```

## Source layout

C++ and .NET each handle OTLP, batching, queues and retries. Both .NET 10 builds (JIT and NativeAOT) use the same managed core and call the shared C++ library for data processors and connectors.

| Area | Start here |
| --- | --- |
| C++ collector | [cpp/app/collector_main.cpp](cpp/app/collector_main.cpp) → [cpp/src/collector.cpp](cpp/src/collector.cpp) |
| .NET collector | [dotnet/src/OtelLite/Program.cs](dotnet/src/OtelLite/Program.cs) → [Pipeline/Collector.cs](dotnet/src/OtelLite/Pipeline/Collector.cs) |
| Shared library | [Interop/NativeComponent.cs](dotnet/src/OtelLite/Interop/NativeComponent.cs) → [cpp/src/native.cpp](cpp/src/native.cpp) |
| Tests | [C++](cpp/tests/) · [.NET](dotnet/tests/OtelLite.Tests/) · [Integration](bench/component_tests.py) |
| Examples and benchmarks | [examples/](examples/) · [bench/](bench/) |

## Releases

Each push to `main` runs the [release workflow](.github/workflows/release.yml). Once all tests pass, it publishes [nine archives and SHA256SUMS](https://github.com/No-Zero-Core/OtelLite/releases) for Ubuntu 24.04 (x64 and ARM64) and macOS 26 (Apple Silicon).

## License

[Apache 2.0](LICENSE) permits free commercial use, modification and redistribution. See [NOTICE](NOTICE) and [third-party licenses](THIRD_PARTY_NOTICES.md).
