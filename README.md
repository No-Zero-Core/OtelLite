# OtelLite

An OTLP collector for logs, traces, metrics and development profiles. Available in C++, .NET 10 JIT and NativeAOT.

[Downloads](https://github.com/No-Zero-Core/OtelLite/releases) · [Configuration](docs/Configuration.md) · [Build and test](docs/Development.md) · [Architecture](docs/Architecture.md)

## Why I built it

One more log line seemed harmless. Apparently, every component I manage agreed. Before long, I was troubleshooting the logs I used to troubleshoot everything else.

I wanted to keep those logs and leave more CPU and memory for my applications. I'm a bit of a performance junkie, so I built a collector in two languages, ran it three ways and raced it against Go.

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

[Apache 2.0](LICENSE) · Free for commercial use · [Notices](NOTICE) · [Third-party licenses](THIRD_PARTY_NOTICES.md)
