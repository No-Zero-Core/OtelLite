# Architecture

The C++ collector and the two .NET builds accept the same [pipeline configuration](Configuration.md). Each host owns its OTLP path and calls the shared component implementations when a pipeline needs them.

## Request path

1. A receiver checks the configured size limits and encoding. The OTLP reader validates the wire format and counts records. JSON requests are converted to protobuf.
2. The pipeline applies the configured processors in order. Simple attribute writes, filters and trace ID sampling can share a single pass. Other rules use decoded data. An OTLP pipeline that only validates, batches and forwards can keep the records serialized.
3. Batching groups records by signal and any configured metadata keys. A connector can select the next pipeline, forward a batch, or create metrics from records.
4. Export queues deliver to each destination independently. The host handles backoff, permanent failures, partial success and queue replay. Shutdown stops intake and drains pipelines in dependency order.

## Where the code lives

| Responsibility | C++ | .NET 10 |
| --- | --- | --- |
| Process entry | [collector_main.cpp](../cpp/app/collector_main.cpp) | [Program.cs](../dotnet/src/OtelLite/Program.cs) |
| YAML and options | [config.cpp](../cpp/src/config.cpp) | [Config](../dotnet/src/OtelLite/Config/) |
| OTLP data and validation | [otlp.cpp](../cpp/src/otlp.cpp) | [Proto](../dotnet/src/OtelLite/Proto/) |
| HTTP and gRPC transport | [http_server.cpp](../cpp/src/http_server.cpp), [h2.cpp](../cpp/src/h2.cpp) | [Http](../dotnet/src/OtelLite/Http/), [Http2](../dotnet/src/OtelLite/Http2/) |
| Batches, queues and exporters | [collector.cpp](../cpp/src/collector.cpp) | [Pipeline](../dotnet/src/OtelLite/Pipeline/) |
| Component interface | [native.cpp](../cpp/src/native.cpp) | [Interop](../dotnet/src/OtelLite/Interop/) |

The C++ host uses the component factories directly. The .NET project builds `otel_components` with CMake and copies it next to the executable. Both JIT and NativeAOT call this library for data processors, connectors, authentication and additional receivers and exporters. Native callbacks that return a borrowed buffer require the caller to copy any data it needs to retain.

## Concurrency and memory

C++ uses kqueue on macOS and epoll on Linux. The .NET host uses asynchronous sockets, a pooled allocator and dedicated connector threads. A connector can run up to four consumers, each with capacity for four queued batches. Producers wait when the queue fills. Concurrent requests can finish out of order.

When destinations can forward the same complete payload, the last consumer releases its buffer and memory reservation. Split and transformed payloads own separate storage. The memory limiter tracks pipeline buffers. Additional headroom is needed for native components, trace sampling, runtime memory, TLS and disk I/O.

Tail sampling holds new trace IDs until a decision. A cached decision can bypass that wait for subsequent spans. The [benchmark notes](benchmarks/README.md) describe how trace ID reuse affects the published measurements.
