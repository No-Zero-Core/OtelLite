# Configuration

Start with [the local example](../examples/local.yaml). Run a collector with `--config examples/local.yaml` from the repository root. The extracted archives put `local.yaml` next to the executable.

Settings can be layered. For example, this starts the C++ collector with a shorter batch timeout.

```sh
cpp/build/otelcol-cpp --config examples/local.yaml --set processors::batch::timeout=100ms
```

## Component support

| Area | Supported |
|---|---|
| OTLP | `otlp` HTTP and gRPC listeners, named instances, custom HTTP paths, CORS, response headers, per-listener size limits, metadata and UTF-8 validation. HTTP supports gzip, zlib/deflate, zstd, snappy, x-snappy-framed and lz4. gRPC supports gzip, zstd and snappy. |
| Other receivers | `zipkin` v2 JSON, `filelog`, `hostmetrics`, `prometheus` static scrape targets and `nop`. |
| Processors | `memory_limiter`, `batch` including metadata keys, `attributes`, `resource`, `filter`, `transform`, `probabilistic_sampler`, `tail_sampling`, `resourcedetection` and `k8sattributes`. Place data processors before `batch`. |
| Exporters | `otlp_http` / `otlphttp` with per-signal endpoints and JSON or protobuf, `otlp_grpc` / `otlp`, `debug` / `logging`, `nop`, `file`, `prometheus` and `loadbalancing` with static or DNS resolution. |
| Connectors | `forward` sends a signal to downstream pipelines. `routing` selects destinations using request headers or data conditions. `count` generates metrics. Both hosts check signal compatibility, reject cycles and drain in dependency order. |
| Delivery | Fan-out, bounded queues sized by requests, items or bytes, `block_on_overflow`, `file_storage`, retry backoff and OTLP partial-success accounting. |
| TLS and authentication | OTLP receiver certificates and optional client CA, exporter CA and client certificates, `bearertokenauth`, `basicauth` and `headers_setter`. |
| Configuration | Block and flow YAML, environment substitution, Go durations, repeated `--config` files and `--set path::to::key=value`. Later maps merge recursively and later scalars and lists replace earlier ones. The optional libyaml build supports anchors, aliases, merge keys and block scalars. |
| Operations | `health_check`, `zpages` diagnostic pages, Prometheus self-metrics, graceful shutdown and recovery from disk. |

OTLP/HTTP uses `/v1/traces`, `/v1/metrics`, `/v1/logs` and `/v1development/profiles`.
A signal without a pipeline for that listener returns HTTP 404 or gRPC `UNIMPLEMENTED`.
Profiles retain their original request dictionary. Leave `batch` out of a profiles pipeline.

## Storage and a count connector

This example excludes spans named `health`, forwards the remaining traces to a second OTLP/HTTP collector on loopback port 5318 and prints count metric summaries. It uses a local directory for outstanding exports.

Enable storage in `service.extensions` and reference it from the exporter's queue. Give each
running collector its own directory. A queue file contains the signal, item count and protobuf
payload. Successful delivery removes it. A shutdown during a retry leaves it available for replay.
A crash between delivery and acknowledgement can cause a duplicate.

```yaml
extensions:
  file_storage: {directory: ./queue, fsync: true}
receivers:
  otlp:
    protocols:
      http: {endpoint: 127.0.0.1:4318}
processors:
  filter:
    traces:
      span: ['name == "health"']
  batch: {timeout: 200ms}
connectors:
  count: {}
exporters:
  otlp_http:
    endpoint: http://127.0.0.1:5318
    sending_queue: {storage: file_storage, sizer: requests, queue_size: 1000}
  debug: {verbosity: basic}
service:
  extensions: [file_storage]
  pipelines:
    traces: {receivers: [otlp], processors: [filter, batch], exporters: [otlp_http, count]}
    metrics/count: {receivers: [count], exporters: [debug]}
```

## TLS, authentication and routing

[forward.yaml](../examples/forward.yaml) sends traces and logs to a gRPC backend. Replace the example hostname and CA file path, then set `TOKEN` in the collector environment. Keep credentials out of configuration files.

Set `protocols.http.tls` or `protocols.grpc.tls` to a mapping with `cert_file` and `key_file`.
Add `client_ca_file` to require a trusted client certificate. For bearer authentication, define
and enable a `bearertokenauth` extension and set `auth.authenticator` on the corresponding protocol
or OTLP exporter. To route by a header, enable `include_metadata` and list the header in
`batch.metadata_keys` when using a batch processor.

## Limits

- This project implements the listed components and a subset of OTTL. An upstream contrib
  configuration can depend on additional components, options or functions.
- `k8sattributes` supports socket-peer passthrough and periodic pod-list queries. In-cluster
  `serviceAccount` mode needs the mounted CA and token and permission to list pods. Use
  `filter.namespace` to scope the list. The local tests use an anonymous loopback fixture.
  Owner attributes come from direct pod owner references.
- Queue files are shared between these implementations. The Go collector uses a different storage
  format. Request headers are not written to disk. Tail sampling holds traces in memory until a
  decision and does not preserve request headers. Route by tenant before these stages.
- The memory limiter accounts for pipeline buffers. Allow additional memory for decoded data,
  native component state, sampling, TLS and disk reads. Configure `num_traces` and `decision_wait`
  on tail samplers according to the workload.
