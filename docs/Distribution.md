# OtelLite

Keep the extracted directory together. Run one collector at a time from this directory. The .NET JIT and NativeAOT packages include their runtime and native component library.

## Runtime dependencies

On Ubuntu 24.04, install the following packages.

```sh
sudo apt-get update
sudo apt-get install -y ca-certificates libssl3t64 zlib1g libstdc++6 libyaml-0-2 libzstd1 libsnappy1v5 liblz4-1
```

On Apple Silicon, use Homebrew in its standard location.

```sh
brew install openssl@3 zstd snappy lz4 libyaml
```

The macOS builds are not Developer ID signed or notarized. If your security settings prevent launching downloaded binaries, build from the source release.

## Run a local check

For C++ use `./otelcol-cpp --config local.yaml`. For either .NET edition use `./otelcol-dotnet --config local.yaml`.

In a second terminal, enter the same directory and run the following commands.

```sh
curl -fsS http://127.0.0.1:13133/
curl -fsS -H 'Content-Type: application/json' --data-binary @log.json http://127.0.0.1:4318/v1/logs
```

The first request checks health. The second sends one log record. Look for a log summary in the collector terminal. Press Ctrl+C to drain and stop the collector.

The example listens on loopback and prints summaries. Change the exporters and set up TLS and authentication before accepting remote traffic. Run the executable with `--help` for command-line options.

See LICENSE, NOTICE and THIRD_PARTY_NOTICES.md in this directory for redistribution terms.
