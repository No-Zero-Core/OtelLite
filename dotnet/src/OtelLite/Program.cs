using System.Runtime.InteropServices;
using OtelLite.Pipeline;

namespace OtelLite;

/// <summary>otelcol-dotnet: OTLP/HTTP in -> batch -> OTLP/HTTP out. Same flags as otelcol-cpp.</summary>
public static class Program
{
    private const string Usage = """
        usage: otelcol-dotnet --config FILE.yaml [--config overrides.yaml] [--set path::to::key=value]
               otelcol-dotnet [options]
          --listen HOST:PORT          OTLP/HTTP receiver address (default 127.0.0.1:4318)
          --grpc-listen HOST:PORT     OTLP/gRPC receiver address, or none (default 127.0.0.1:4317)
          --endpoint URL              exporter endpoint: http://host:port[/path], or host:port for gRPC
                                      (default http://127.0.0.1:5318)
          --protocol http|grpc        exporter protocol: OTLP/HTTP or OTLP/gRPC (default http)
          --workers N                 batcher shards (default: CPU cores)
          --batch-size N              send_batch_size (default 8192)
          --batch-max N               send_batch_max_size, 0 = unbounded (default 0)
          --batch-timeout-ms N        batch timeout (default 200)
          --exporters N               concurrent export connections (default 10)
          --memory-limit-mib N        refuse data (503) above this much buffered (default 512)
          --admission-wait-ms N       wait this long for memory before refusing (default 2000)
          --max-body-mib N            largest accepted request (default 20)
          --compression NAME          exporter compression: none, gzip, zstd, snappy, and for OTLP/HTTP
                                      also zlib, x-snappy-framed and lz4 (default none)
          --encoding proto|json       OTLP/HTTP exporter encoding (default proto)
          --export-timeout-ms N       per-request export timeout (default 30000)
          --retry on|off              retry retryable export failures (default on)
          --retry-initial-ms N        first retry delay (default 5000)
          --stats-interval-s N        print pipeline stats every N seconds (default 0 = off)
          --health-listen HOST:PORT   health check endpoint (GET /), like Go's health_check extension
          --metrics-listen HOST:PORT  Prometheus self-metrics (GET /metrics), like Go's :8888
        """;

    /// <summary>
    /// Runs socket completions on the socket event threads, one per core, instead of hopping to the
    /// thread pool for every read and write (+27% throughput, -9% CPU per span in the benchmark).
    /// Must run before the first socket is created; explicit environment settings win.
    /// </summary>
    private static void EnableInlineIo()
    {
        if (Environment.GetEnvironmentVariable("DOTNET_SYSTEM_NET_SOCKETS_INLINE_COMPLETIONS") == null)
            Environment.SetEnvironmentVariable("DOTNET_SYSTEM_NET_SOCKETS_INLINE_COMPLETIONS", "1");
        if (Environment.GetEnvironmentVariable("DOTNET_SYSTEM_NET_SOCKETS_THREAD_COUNT") == null)
            Environment.SetEnvironmentVariable("DOTNET_SYSTEM_NET_SOCKETS_THREAD_COUNT", Environment.ProcessorCount.ToString());
    }

    public static async Task<int> Main(string[] args)
    {
        var o = new CollectorOptions();
        int statsInterval = 0;
        List<string> configs = [], overrides = [];
        string? compression = null;
        for (int i = 0; i < args.Length; i++)
        {
            string a = args[i];
            if (a is "-h" or "--help")
            {
                Console.Error.WriteLine(Usage);
                return 0;
            }
            if (i + 1 >= args.Length)
            {
                Console.Error.WriteLine($"missing value for {a}");
                return 2;
            }
            string v = args[++i];
            bool isNum = long.TryParse(v, out long n) && n >= 0;
            switch (a)
            {
                case "--config": configs.Add(v); break;
                case "--set": overrides.Add(v); break;
                case "--listen": o.Listen = v; break;
                case "--health-listen": o.HealthListen = v; break;
                case "--metrics-listen": o.MetricsListen = v; break;
                case "--endpoint": o.Endpoint = v; break;
                case "--grpc-listen": o.GrpcListen = v == "none" ? "" : v; break;
                case "--protocol" when v is "http" or "grpc": o.GrpcExport = v == "grpc"; break;
                case "--compression": compression = v; break; // resolved once --protocol is known
                case "--encoding" when v is "proto" or "json": o.ExportJson = v == "json"; break;
                case "--retry" when v is "on" or "off": o.RetryEnabled = v == "on"; break;
                case "--workers" when isNum: o.Shards = (int)n; break;
                case "--batch-size" when isNum: o.Batch.SendBatchSize = n; break;
                case "--batch-max" when isNum: o.Batch.SendBatchMaxSize = n; break;
                case "--batch-timeout-ms" when isNum: o.Batch.Timeout = TimeSpan.FromMilliseconds(n); break;
                case "--exporters" when isNum: o.Exporters = (int)n; break;
                case "--memory-limit-mib" when isNum: o.MemoryLimitBytes = n << 20; break;
                case "--admission-wait-ms" when isNum: o.AdmissionWaitMs = (int)n; break;
                case "--max-body-mib" when isNum: o.MaxBodyBytes = n << 20; break;
                case "--export-timeout-ms" when isNum: o.ExportTimeoutMs = (int)n; break;
                case "--retry-initial-ms" when isNum: o.RetryInitialMs = (int)n; break;
                case "--stats-interval-s" when isNum: statsInterval = (int)n; break;
                default:
                    Console.Error.WriteLine($"bad option or value: {a} {v}");
                    Console.Error.WriteLine(Usage);
                    return 2;
            }
        }

        if (configs.Count > 0 || overrides.Count > 0)
        {
            var cr = Config.ConfigLoader.LoadFiles(configs, overrides, o);
            foreach (string w in cr.Warnings) Console.Error.WriteLine($"config: {w}");
            if (!cr.Ok)
            {
                Console.Error.WriteLine($"config: {cr.Error}");
                return 2;
            }
        }
        if (compression != null)
        {
            if (!Codecs.FromConfig(compression, o.GrpcExport, out Codec c) || !Codecs.Available(c))
            {
                Console.Error.WriteLine($"unsupported --compression for {(o.GrpcExport ? "OTLP/gRPC" : "OTLP/HTTP")}: {compression}");
                return 2;
            }
            o.ExportCompression = c;
        }

        EnableInlineIo();
        var stop = new TaskCompletionSource();
        using var sigterm = PosixSignalRegistration.Create(PosixSignal.SIGTERM, ctx => { ctx.Cancel = true; stop.TrySetResult(); });
        using var sigint = PosixSignalRegistration.Create(PosixSignal.SIGINT, ctx => { ctx.Cancel = true; stop.TrySetResult(); });

        Collector collector;
        try
        {
            collector = new Collector(o);
            await collector.StartAsync();
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"start failed: {e.Message}");
            return 1;
        }
        foreach (ReceiverConfig r in o.ReceiverList)
            if (r.Source != null) Console.Error.WriteLine($"receiver {r.Name} started");
            else Console.Error.WriteLine($"receiver {r.Name}: OTLP/HTTP on {(r.Http.Length > 0 ? r.Http : "-")}, OTLP/gRPC on {(r.Grpc.Length > 0 ? r.Grpc : "-")}");
        foreach (PipelineConfig p in o.Pipelines)
            Console.Error.WriteLine($"pipeline {p.Name} -> {string.Join(", ", p.Exporters)}{(p.Batch ? " (batched)" : "")}");

        if (statsInterval > 0)
        {
            using var timer = new PeriodicTimer(TimeSpan.FromSeconds(statsInterval));
            while (await Task.WhenAny(stop.Task, timer.WaitForNextTickAsync().AsTask()) != stop.Task)
            {
                GCMemoryInfo gc = GC.GetGCMemoryInfo();
                Console.Error.WriteLine($"stats {collector.Stats} buffered_bytes={collector.MemoryInUse} " +
                    $"gc_heap_mib={GC.GetTotalMemory(false) >> 20} gc_committed_mib={gc.TotalCommittedBytes >> 20} " +
                    $"working_set_mib={Environment.WorkingSet >> 20} pool_mib={BatchPool.RetainedBytes >> 20} " +
                    $"pool_alloc={BatchPool.Allocated} pool_reuse={BatchPool.Reused} pool_drop={BatchPool.Dropped} " +
                    $"loh_mib={gc.GenerationInfo[3].SizeAfterBytes >> 20} frag_mib={gc.FragmentedBytes >> 20} " +
                    $"alloc_mib={GC.GetTotalAllocatedBytes(false) >> 20} gcs={GC.CollectionCount(0)}/{GC.CollectionCount(1)}/{GC.CollectionCount(2)}");
            }
        }
        await stop.Task;
        Console.Error.WriteLine("shutting down: flushing batches and draining the export queue");
        await collector.DisposeAsync();
        Console.Error.WriteLine($"final {collector.Stats} buffered_bytes={collector.MemoryInUse}");
        return 0;
    }
}
