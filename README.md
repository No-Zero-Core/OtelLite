# OtelLite

OtelLite is an independent OTLP collector for traces, metrics, logs and development profiles. It receives telemetry over HTTP or gRPC, processes and routes it through YAML pipelines, and exports it with batching, retries and optional disk queues.

Choose a C++ executable or a .NET 10 host. Both use the same processors and connectors. The .NET host handles OTLP, routing, batching, queues and shutdown in managed code. Its JIT and NativeAOT packages include the native component library.

[Quickstart](#quickstart) · [Configuration](docs/Configuration.md) · [Build and test](docs/Development.md) · [Architecture](docs/Architecture.md) · [Benchmarks](docs/benchmarks/README.md)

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
