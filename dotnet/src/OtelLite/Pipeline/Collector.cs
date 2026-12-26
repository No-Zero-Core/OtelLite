using OtelLite.Config;
using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.IO.Compression;
using System.Net;
using System.Net.Http.Headers;
using System.Threading.Channels;
using OtelLite.Proto;

namespace OtelLite.Pipeline;

public enum ExporterKind { OtlpHttp, OtlpGrpc, Debug, Nop, Sink, Connector }

public sealed class ExporterConfig
{
    public string Name { get; set; } = "otlp_http";
    public ExporterKind Kind { get; set; } = ExporterKind.OtlpHttp;
    /// <summary>Base URL (OTLP/HTTP) or host:port (OTLP/gRPC).</summary>
    public string Endpoint { get; set; } = "http://127.0.0.1:5318";
    /// <summary>OTLP/HTTP full URLs overriding Endpoint + /v1/&lt;signal&gt;.</summary>
    public string?[] SignalEndpoints { get; } = new string?[Otlp.SignalCount];
    public List<KeyValuePair<string, string>> Headers { get; } = [];
    /// <summary>Exporter compression (the config loader applies Go's default, gzip).</summary>
    public Codec Compression { get; set; }
    /// <summary>0: the codec's fast default.</summary>
    public int CompressionLevel { get; set; }
    /// <summary>OTLP/HTTP <c>encoding: json</c>.</summary>
    public bool Json { get; set; }
    public int TimeoutMs { get; set; } = 30000;
    public int Consumers { get; set; } = 10;
    public long QueueSize { get; set; } = 1000;
    public string QueueSizer { get; set; } = "requests";
    public bool BlockOnOverflow { get; set; }
    internal string? Storage, Auth;
    internal bool Fsync;
    internal Component? Plugin;
    public bool RetryEnabled { get; set; } = true;
    public int RetryInitialMs { get; set; } = 5000;
    public int RetryMaxIntervalMs { get; set; } = 30000;
    public int RetryMaxElapsedMs { get; set; } = 300000;
    /// <summary>gRPC servers refuse messages over 4 MiB by default; batches are cut to fit.</summary>
    public int GrpcMaxMessageBytes { get; set; } = 4 << 20;
    /// <summary>Debug exporter: 0 basic, 1 normal, 2 detailed.</summary>
    public int Verbosity { get; set; }
    /// <summary>OTLP/gRPC: secure by default (as in Go) unless set, or the endpoint is http://.</summary>
    public bool TlsInsecure { get; set; }
    public bool TlsInsecureSkipVerify { get; set; }
    public string? TlsCaFile { get; set; }
    public string? TlsCertFile { get; set; }
    public string? TlsKeyFile { get; set; }
    public string? TlsServerName { get; set; }
}

public sealed class ReceiverConfig
{
    public string Name { get; set; } = "otlp";
    internal Component? Source;
    internal ListenerOptions HttpOptions = new(), GrpcOptions = new();
    public string Http { get; set; } = "127.0.0.1:4318"; // "" = off
    public string Grpc { get; set; } = "127.0.0.1:4317"; // "" = off (HTTP/2 is also sniffed on Http)
}

public sealed class PipelineConfig
{
    public string Name { get; set; } = "traces";
    public Signal Signal { get; set; }
    public List<string> Receivers { get; } = [];
    public List<string> Exporters { get; } = [];
    /// <summary>False: every request is exported as it arrives.</summary>
    public bool Batch { get; set; } = true;
    public BatchOptions BatchOptions { get; set; } = new();
    internal readonly List<Component> Processors = [];
    internal string[] MetadataKeys = [];
    internal long MetadataLimit = 1000;
}

public sealed class CollectorOptions
{
    // ---- simple mode (used when Pipelines is empty) ----
    public string Listen { get; set; } = "127.0.0.1:4318";
    /// <summary>OTLP/gRPC receiver ("" = off). HTTP/2 is also accepted on <see cref="Listen"/>.</summary>
    public string GrpcListen { get; set; } = "127.0.0.1:4317";
    public string Endpoint { get; set; } = "http://127.0.0.1:5318";
    /// <summary>Export with OTLP/gRPC (endpoint "host:port") instead of OTLP/HTTP.</summary>
    public bool GrpcExport { get; set; }
    public int GrpcMaxMessageBytes { get; set; } = 4 << 20;
    public BatchOptions Batch { get; set; } = new();
    public int Exporters { get; set; } = 10;
    public Codec ExportCompression { get; set; }
    public bool ExportJson { get; set; }
    public int ExportTimeoutMs { get; set; } = 30000;
    public bool RetryEnabled { get; set; } = true;
    public int RetryInitialMs { get; set; } = 5000;
    public int RetryMaxIntervalMs { get; set; } = 30000;
    public int RetryMaxElapsedMs { get; set; } = 300000;

    // ---- explicit graph (from a configuration file) ----
    public List<ReceiverConfig> ReceiverList { get; } = [];
    public List<ExporterConfig> ExporterList { get; } = [];
    public List<PipelineConfig> Pipelines { get; } = [];

    internal readonly Dictionary<string, YamlNode> Extensions = [];
    internal readonly List<string> Connectors = [];
    internal string HealthPath = "/", ZpagesListen = "";

    // ---- global ----
    public int Shards { get; set; } // 0 = per core for listeners, shared for connector-only pipelines
    public long MemoryLimitBytes { get; set; } = 512L << 20;
    public int AdmissionWaitMs { get; set; } = 2000; // how long a request may wait for memory before a 503
    public long MaxBodyBytes { get; set; } = 20L << 20;
    public int ShutdownTimeoutMs { get; set; } = 10000;
    /// <summary>Health check (GET /), like the Go health_check extension; "" = off.</summary>
    public string HealthListen { get; set; } = "";
    /// <summary>Prometheus self-metrics (GET /metrics), like Go's :8888; "" = off.</summary>
    public string MetricsListen { get; set; } = "";

    /// <summary>Fills the graph from the simple-mode settings when no pipelines are configured.</summary>
    public void BuildGraph()
    {
        if (Pipelines.Count > 0) return;
        ReceiverList.Add(new ReceiverConfig { Http = Listen, Grpc = GrpcListen });
        var e = new ExporterConfig
        {
            Name = GrpcExport ? "otlp_grpc" : "otlp_http",
            Kind = GrpcExport ? ExporterKind.OtlpGrpc : ExporterKind.OtlpHttp,
            Endpoint = Endpoint, Compression = ExportCompression, Json = ExportJson, TimeoutMs = ExportTimeoutMs, Consumers = Exporters,
            RetryEnabled = RetryEnabled, RetryInitialMs = RetryInitialMs, RetryMaxIntervalMs = RetryMaxIntervalMs,
            RetryMaxElapsedMs = RetryMaxElapsedMs, GrpcMaxMessageBytes = GrpcMaxMessageBytes,
            QueueSize = 1 << 20,
            TlsInsecure = true, // command-line mode: plaintext unless the endpoint says https://
        };
        ExporterList.Add(e);
        foreach (Signal s in new[] { Signal.Traces, Signal.Metrics, Signal.Logs, Signal.Profiles })
        {
            var p = new PipelineConfig
            {
                Name = Otlp.Name(s), Signal = s, Batch = s != Signal.Profiles,
                BatchOptions = new BatchOptions
                {
                    SendBatchSize = Batch.SendBatchSize, SendBatchMaxSize = Batch.SendBatchMaxSize, Timeout = Batch.Timeout,
                    MaxBytes = Batch.MaxBytes,
                },
            };
            p.Receivers.Add("otlp");
            p.Exporters.Add(e.Name);
            Pipelines.Add(p);
        }
    }
}

public sealed class CollectorStats
{
    public long Requests, Refused, Rejected, FilteredItems, Unauthenticated, ExportedBatches, ExportFailures, Retries, DroppedItems;
    public readonly long[] ReceivedItems = new long[Otlp.SignalCount];
    /// <summary>Summed over exporters.</summary>
    public readonly long[] ExportedItems = new long[Otlp.SignalCount];

    public override string ToString() =>
        $"requests={Requests} refused={Refused} rejected={Rejected} " +
        $"received{{traces={ReceivedItems[0]} metrics={ReceivedItems[1]} logs={ReceivedItems[2]} profiles={ReceivedItems[3]}}} " +
        $"exported{{traces={ExportedItems[0]} metrics={ExportedItems[1]} logs={ExportedItems[2]} profiles={ExportedItems[3]}}} " +
        $"batches={ExportedBatches} failures={ExportFailures} retries={Retries} dropped={DroppedItems}";
}

/// <summary>
/// Receivers -> pipelines (sharded batchers) -> exporters, as in the Go Collector (a port of
/// cpp/src/collector.cpp). A request goes to each pipeline of its signal that lists its receiver;
/// a finished batch is shared by the pipeline's exporters (reference counted, no copies); each
/// exporter has its own queue and workers. Memory is bounded: bytes held anywhere are counted and
/// requests wait for room, then get 503 / UNAVAILABLE.
/// </summary>
public sealed partial class Collector : IAsyncDisposable
{
    private const string Protobuf = "application/x-protobuf";
    private const string Json = "application/json";
    private static readonly MediaTypeHeaderValue ProtobufHeader = new(Protobuf);
    private static readonly MediaTypeHeaderValue JsonHeader = new(Json);

    private sealed class Exporter(ExporterConfig cfg)
    {
        public readonly ExporterConfig Cfg = cfg;
        public readonly Uri[] Uris = new Uri[Otlp.SignalCount];
        public readonly BlockingCollection<Batch>? ConnectorQueue = cfg.Kind == ExporterKind.Connector
            ? new BlockingCollection<Batch>(checked((int)cfg.QueueSize)) : null;
        public readonly Channel<QueuedBatch>? Queue = cfg.Kind == ExporterKind.Connector
            ? null : Channel.CreateUnbounded<QueuedBatch>();
        public long QueueDepth => ConnectorQueue?.Count ?? Interlocked.Read(ref Weight);
        public NativeComponent? Plugin, Auth;
        public DiskQueue? Disk;
        public long Weight;
        public readonly long[] Exported = new long[Otlp.SignalCount];
        public readonly long[] Failed = new long[Otlp.SignalCount];  // send attempts that failed
        public readonly long[] Dropped = new long[Otlp.SignalCount]; // items given up on
        public HttpClient? Http;
        public Task[] Workers = [];
    }

    private sealed class Pipe(PipelineConfig cfg, Exporter[] exporters, Batcher[] shards, BatchOptions options)
    {
        public readonly PipelineConfig Cfg = cfg;
        public readonly Exporter[] Exporters = exporters;
        public readonly Batcher[] Shards = shards;
        public readonly BatchOptions BatchOptions = options;
        public readonly List<NativeComponent> Processors = [];
        public readonly Dictionary<string, Batcher> Partitions = [];
        public bool Drained;
    }

    private readonly CollectorOptions _o;
    private readonly MemoryBudget _budget = new();
    private readonly List<Exporter> _exporters = [];
    private readonly List<Pipe> _pipes = [];
    private readonly List<int>[][] _routes; // [listener][signal] -> pipeline indices
    private readonly List<IPEndPoint> _listen = [];
    private readonly List<ListenerOptions> _listeners = [];
    private readonly Dictionary<string, NativeComponent> _auth = [], _sources = [];
    private int _zpagesListener = -1;
    private readonly List<int> _grpcListeners = [];
    private readonly CancellationTokenSource _tickerStop = new();
    private readonly CancellationTokenSource _wake = new(); // cut retry sleeps short on shutdown
    private Http.HttpServer? _server;
    private Http.HttpServer? _admin; // health and metrics, apart from the data path
    private int _healthListener = -1, _metricsListener = -1;
    private readonly DateTime _startedUtc = DateTime.UtcNow;
    private Task? _ticker;
    private volatile bool _stopping;
    private long _shutdownDeadline;
    private long _lastDropLog;
    private int _stopped;

    /// <summary>True when the process runs socket completions inline (DOTNET_SYSTEM_NET_SOCKETS_INLINE_COMPLETIONS=1).</summary>
    public static bool InlineIoEnabled => Environment.GetEnvironmentVariable("DOTNET_SYSTEM_NET_SOCKETS_INLINE_COMPLETIONS") == "1";

    public CollectorStats Stats { get; } = new();
    public long MemoryInUse => _budget.Bytes;
    public int Port { get; private set; }
    public int GrpcPort { get; private set; }
    public IReadOnlyList<int> Ports => _server?.Ports ?? [];
    public int Connections => _server?.ConnectionCount ?? 0;
    public CollectorOptions Options => _o;
    public int AdminPort(int i = 0) => _admin != null && i < _admin.Ports.Count ? _admin.Ports[i] : 0;

    public long ExportedBy(string exporter, Signal s) =>
        _exporters.Find(e => e.Cfg.Name == exporter) is { } e ? Interlocked.Read(ref e.Exported[(int)s]) : 0;

    public Collector(CollectorOptions options)
    {
        _o = options;
        _o.BuildGraph();
        // In-flight batches never exceed the memory limit, so retaining up to that much lets the buffer
        // population plateau instead of churning large-object garbage; the idle trim hands it back later.
        BatchPool.MaxRetainedBytes = Math.Max(16L << 20, options.MemoryLimitBytes);

        foreach (ExporterConfig ec in _o.ExporterList)
        {
            var e = new Exporter(ec);
            if (ec.Kind is ExporterKind.OtlpHttp or ExporterKind.OtlpGrpc)
            {
                if (!Codecs.Available(ec.Compression))
                    throw new ArgumentException($"exporter {ec.Name}: compression {Codecs.Name(ec.Compression)} is not available (its native library was not found)");
                for (int s = 0; s < Otlp.SignalCount; s++)
                {
                    string ep = ec.SignalEndpoints[s] ?? ec.Endpoint;
                    // gRPC endpoints are "host:port"; like Go, they are secure unless tls.insecure is set.
                    if (ec.Kind == ExporterKind.OtlpGrpc && !ep.Contains("://")) ep = (ec.TlsInsecure ? "http://" : "https://") + ep;
                    var u = new Uri(ep.TrimEnd('/'));
                    if (u.Scheme is not ("http" or "https")) throw new ArgumentException($"exporter {ec.Name}: endpoint must be http(s)://");
                    e.Uris[s] = ec.Kind == ExporterKind.OtlpGrpc
                        ? new Uri($"{u.Scheme}://{u.Authority}{Http2.Grpc.ExportPath((Signal)s)}")
                        : ec.SignalEndpoints[s] != null ? u : new Uri(u.ToString().TrimEnd('/') + Otlp.PathOf((Signal)s));
                }
                e.Http = new HttpClient(new SocketsHttpHandler
                {
                    SslOptions = TlsOptionsFor(ec),
                    MaxConnectionsPerServer = Math.Max(1, ec.Consumers),
                    EnableMultipleHttp2Connections = true,
                    PooledConnectionIdleTimeout = TimeSpan.FromSeconds(90),
                    ConnectTimeout = TimeSpan.FromMilliseconds(ec.TimeoutMs),
                    UseProxy = false,
                    UseCookies = false,
                    AllowAutoRedirect = false,
                    AutomaticDecompression = DecompressionMethods.None,
                })
                { Timeout = Timeout.InfiniteTimeSpan };
            }
            _exporters.Add(e);
        }

        // Listeners: every receiver address, in order; remember which receiver each belongs to.
        var listenerReceiver = new List<int>();
        for (int r = 0; r < _o.ReceiverList.Count; r++)
        {
            ReceiverConfig rc = _o.ReceiverList[r];
            if (!string.IsNullOrEmpty(rc.Http))
            {
                _listen.Add(ParseEndpoint(rc.Http));
                _listeners.Add(rc.HttpOptions);
                listenerReceiver.Add(r);
            }
            if (!string.IsNullOrEmpty(rc.Grpc))
            {
                _grpcListeners.Add(_listen.Count);
                _listen.Add(ParseEndpoint(rc.Grpc));
                _listeners.Add(rc.GrpcOptions);
                listenerReceiver.Add(r);
            }
        }

        int shardCount = _o.Shards > 0 ? _o.Shards : Environment.ProcessorCount;
        foreach (PipelineConfig pc in _o.Pipelines)
        {
            if (pc.Exporters.Count == 0) throw new ArgumentException($"pipeline {pc.Name} has no exporters");
            var exps = pc.Exporters.Select(n => _exporters.Find(e => e.Cfg.Name == n)
                ?? throw new ArgumentException($"pipeline {pc.Name} references unknown exporter {n}")).ToArray();
            var bo = new BatchOptions
            {
                SendBatchSize = pc.Batch ? pc.BatchOptions.SendBatchSize : 1,
                SendBatchMaxSize = pc.Batch ? pc.BatchOptions.SendBatchMaxSize : 0,
                Timeout = pc.BatchOptions.Timeout,
                MaxBytes = pc.BatchOptions.MaxBytes,
            };
            foreach (Exporter e in exps)
                if (e.Cfg.Kind == ExporterKind.OtlpGrpc && e.Cfg.GrpcMaxMessageBytes > 0 && (bo.MaxBytes == 0 || bo.MaxBytes > e.Cfg.GrpcMaxMessageBytes))
                    bo.MaxBytes = e.Cfg.GrpcMaxMessageBytes;
            // Connector workers already run concurrently. A shared batcher bounds
            // retained buffers and avoids sending one partial batch per CPU on timeout.
            bool fromConnectors = pc.Receivers.All(_o.Connectors.Contains);
            int count = _o.Shards == 0 && fromConnectors ? 1 : shardCount;
            var shards = new Batcher[count];
            Pipe? pipe = null;
            for (int i = 0; i < count; i++)
                shards[i] = new Batcher(pc.Signal, bo, b => Emit(pipe!, b), _budget) { PreferReuse = fromConnectors };
            pipe = new Pipe(pc, exps, shards, bo);
            _pipes.Add(pipe);
        }

        _routes = new List<int>[_listen.Count][];
        for (int l = 0; l < _listen.Count; l++)
        {
            _routes[l] = new List<int>[Otlp.SignalCount];
            for (int s = 0; s < Otlp.SignalCount; s++) _routes[l][s] = [];
        }
        for (int p = 0; p < _pipes.Count; p++)
            foreach (string rn in _pipes[p].Cfg.Receivers)
            {
                if (_o.Connectors.Contains(rn)) continue;
                int r = _o.ReceiverList.FindIndex(x => x.Name == rn);
                if (r < 0) throw new ArgumentException($"pipeline {_pipes[p].Cfg.Name} references unknown receiver {rn}");
                for (int l = 0; l < _listen.Count; l++)
                    if (listenerReceiver[l] == r) _routes[l][(int)_pipes[p].Cfg.Signal].Add(p);
            }
    }


    /// <summary>TlsOptions, with certificate-loading errors naming the exporter (they surface at startup, as in Go).</summary>
    private static System.Net.Security.SslClientAuthenticationOptions TlsOptionsFor(ExporterConfig ec)
    {
        try { return TlsOptions(ec); }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or System.Security.Cryptography.CryptographicException)
        {
            throw new ArgumentException($"exporter {ec.Name}: loading TLS certificates: {ex.Message}", ex);
        }
    }

    /// <summary>Client TLS settings for an exporter: custom CA, client certificate, skip-verify, SNI.</summary>
    private static System.Net.Security.SslClientAuthenticationOptions TlsOptions(ExporterConfig ec)
    {
        var o = new System.Net.Security.SslClientAuthenticationOptions();
        if (ec.TlsServerName != null) o.TargetHost = ec.TlsServerName;
        if (ec.TlsCertFile != null && ec.TlsKeyFile != null)
            o.ClientCertificates = [System.Security.Cryptography.X509Certificates.X509Certificate2.CreateFromPemFile(ec.TlsCertFile, ec.TlsKeyFile)];
        if (ec.TlsInsecureSkipVerify) o.RemoteCertificateValidationCallback = (_, _, _, _) => true;
        else if (ec.TlsCaFile != null)
        {
            var cas = new System.Security.Cryptography.X509Certificates.X509Certificate2Collection();
            cas.ImportFromPemFile(ec.TlsCaFile);
            o.RemoteCertificateValidationCallback = (_, cert, _, errors) =>
            {
                if (errors == System.Net.Security.SslPolicyErrors.None) return true;
                if (cert == null || (errors & System.Net.Security.SslPolicyErrors.RemoteCertificateNameMismatch) != 0) return false;
                using var chain = new System.Security.Cryptography.X509Certificates.X509Chain();
                chain.ChainPolicy.TrustMode = System.Security.Cryptography.X509Certificates.X509ChainTrustMode.CustomRootTrust;
                chain.ChainPolicy.CustomTrustStore.AddRange(cas);
                chain.ChainPolicy.RevocationMode = System.Security.Cryptography.X509Certificates.X509RevocationMode.NoCheck;
                return chain.Build(new System.Security.Cryptography.X509Certificates.X509Certificate2(cert));
            };
        }
        return o;
    }

    public async Task StartAsync()
    {
        try { Start(); }
        catch
        {
            await DisposeAsync();
            throw;
        }
    }

    private void Start()
    {
        StartComponents();
        foreach (Exporter e in _exporters)
        {
            int n = e.Cfg.Kind is ExporterKind.Debug or ExporterKind.Nop ? 1 : Math.Max(1, e.Cfg.Consumers);
            // A synchronous producer can block on a full connector queue.
            // Its consumer must still run when every pool thread is waiting.
            e.Workers = Enumerable.Range(0, n).Select(i => e.ConnectorQueue is { } queue
                ? Task.Factory.StartNew(() => ConnectorLoop(e, queue), CancellationToken.None,
                    TaskCreationOptions.LongRunning, TaskScheduler.Default)
                : Task.Run(() => ExportLoop(e, i))).ToArray();
        }
        if (_listen.Count > 0)
        {
            var serverOptions = new Http.HttpServerOptions
            {
                Endpoint = _listen[0],
                CapturePeer = _pipes.Any(p => p.Cfg.Processors.Any(pr => pr.Name.Split('/')[0] == "k8sattributes")),
                AlsoListen = _listen.Skip(1).ToList(),
                MaxBodyBytes = _o.MaxBodyBytes,
            };
            foreach (var listener in _listeners)
            {
                serverOptions.Tls.Add(listener.Tls?.Create());
                serverOptions.Limits.Add(listener.Limit > 0 ? listener.Limit : _o.MaxBodyBytes);
                serverOptions.CaptureMetadata.Add(listener.IncludeMetadata || listener.Auth != null);
            }
            _server = new Http.HttpServer(serverOptions, Handle) { Grpc = HandleGrpc };
            _server.Start();
            Port = _server.Port;
            GrpcPort = _grpcListeners.Count > 0 ? _server.Ports[_grpcListeners[0]] : 0;
        }
        if (_o.HealthListen.Length > 0 || _o.MetricsListen.Length > 0 || _o.ZpagesListen.Length > 0)
        {
            var addrs = new List<IPEndPoint>();
            if (_o.HealthListen.Length > 0)
            {
                _healthListener = addrs.Count;
                addrs.Add(ParseEndpoint(_o.HealthListen));
            }
            if (_o.MetricsListen.Length > 0)
            {
                _metricsListener = addrs.Count;
                addrs.Add(ParseEndpoint(_o.MetricsListen));
            }
            if (_o.ZpagesListen.Length > 0)
            {
                _zpagesListener = addrs.Count;
                addrs.Add(ParseEndpoint(_o.ZpagesListen));
            }
            _admin = new Http.HttpServer(new Http.HttpServerOptions { Endpoint = addrs[0], AlsoListen = addrs.Skip(1).ToList(), MaxBodyBytes = 64 * 1024 },
                HandleAdmin);
            _admin.Start();
        }
        _ticker = Task.Run(TickLoop);
        StartSources();
    }

    private ValueTask HandleAdmin(Http.Request req, Http.Response resp)
    {
        if (req.Listener == _metricsListener && req.Path == "/metrics")
        {
            resp.ContentType = "text/plain; version=0.0.4";
            resp.Body = System.Text.Encoding.UTF8.GetBytes(MetricsText());
        }
        else if (req.Listener == _zpagesListener && req.Path is "/debug/servicez" or "/debug/pipelinez" or "/debug/extensionz" or "/debug/tracez")
        {
            resp.ContentType = "text/html; charset=utf-8";
            string details = req.Path switch
            {
                "/debug/pipelinez" => string.Join("\n", _pipes.Select(p => p.Cfg.Name + " -> " + string.Join(", ", p.Cfg.Exporters))),
                "/debug/extensionz" => string.Join("\n", _o.Extensions.Keys),
                _ => Stats.ToString(),
            };
            resp.Body = System.Text.Encoding.UTF8.GetBytes("<pre>" + WebUtility.HtmlEncode(details) + "</pre>");
        }
        else if (req.Listener == _healthListener && (req.Path == _o.HealthPath || req.Path is "/" or "/health" or "/health/status"))
        {
            bool ok = !_stopping && _stopped == 0;
            resp.Status = ok ? 200 : 503;
            resp.ContentType = "application/json";
            resp.Body = System.Text.Encoding.UTF8.GetBytes(
                $"{{\"status\":\"{(ok ? "Server available" : "Server not available")}\",\"uptime\":\"{(long)(DateTime.UtcNow - _startedUtc).TotalSeconds}s\"}}");
        }
        else resp.Status = 404;
        return ValueTask.CompletedTask;
    }

    /// <summary>Prometheus text exposition of the collector's own metrics (Go-style otelcol_* names).</summary>
    public string MetricsText()
    {
        string[] items = ["spans", "metric_points", "log_records", "samples"];
        var sb = new System.Text.StringBuilder();
        void Metric(string name, string type, string help) => sb.Append("# HELP ").Append(name).Append(' ').Append(help)
            .Append("\n# TYPE ").Append(name).Append(' ').Append(type).Append('\n');
        for (int s = 0; s < Otlp.SignalCount; s++)
        {
            string n = $"otelcol_receiver_accepted_{items[s]}_total";
            Metric(n, "counter", "Items accepted by the receivers.");
            sb.Append(n).Append(' ').Append(Interlocked.Read(ref Stats.ReceivedItems[s])).Append('\n');
        }
        Metric("otelcol_receiver_refused_requests_total", "counter", "Requests refused because the memory limit was reached.");
        sb.Append("otelcol_receiver_refused_requests_total ").Append(Interlocked.Read(ref Stats.Refused)).Append('\n');
        Metric("otelcol_receiver_rejected_requests_total", "counter", "Requests rejected as invalid.");
        sb.Append("otelcol_receiver_rejected_requests_total ").Append(Interlocked.Read(ref Stats.Rejected)).Append('\n');
        Metric("otelcol_receiver_unauthenticated_requests_total", "counter", "Requests refused by an authenticator.");
        sb.Append("otelcol_receiver_unauthenticated_requests_total ").Append(Interlocked.Read(ref Stats.Unauthenticated)).Append('\n');
        Metric("otelcol_processor_filtered_items_total", "counter", "Items removed by processors.");
        sb.Append("otelcol_processor_filtered_items_total ").Append(Interlocked.Read(ref Stats.FilteredItems)).Append('\n');
        foreach (string what in new[] { "sent", "send_failed", "dropped" })
            for (int s = 0; s < Otlp.SignalCount; s++)
            {
                string n = $"otelcol_exporter_{what}_{items[s]}_total";
                Metric(n, "counter", "Items per exporter (send_failed counts failed attempts, dropped what was given up).");
                foreach (Exporter e in _exporters)
                {
                    long v = what == "sent" ? Interlocked.Read(ref e.Exported[s]) : what == "send_failed" ? Interlocked.Read(ref e.Failed[s]) : Interlocked.Read(ref e.Dropped[s]);
                    sb.Append(n).Append("{exporter=\"").Append(e.Cfg.Name).Append("\"} ").Append(v).Append('\n');
                }
            }
        Metric("otelcol_exporter_queue_size", "gauge", "Queued work in each exporter's configured units.");
        foreach (Exporter e in _exporters)
            sb.Append("otelcol_exporter_queue_size{exporter=\"").Append(e.Cfg.Name).Append("\"} ").Append(e.QueueDepth).Append('\n');
        Metric("otelcol_exporter_queue_capacity", "gauge", "Queue capacity in configured units.");
        foreach (Exporter e in _exporters)
            sb.Append("otelcol_exporter_queue_capacity{exporter=\"").Append(e.Cfg.Name).Append("\"} ").Append(e.Cfg.QueueSize).Append('\n');
        Metric("otelcol_buffered_bytes", "gauge", "Bytes held by the pipeline (pending, queued, in flight).");
        sb.Append("otelcol_buffered_bytes ").Append(_budget.Bytes).Append("\notelcol_memory_limit_bytes ").Append(_o.MemoryLimitBytes).Append('\n');
        Metric("otelcol_process_uptime_seconds", "counter", "Seconds since the collector started.");
        sb.Append("otelcol_process_uptime_seconds ").Append((DateTime.UtcNow - _startedUtc).TotalSeconds.ToString("F3", System.Globalization.CultureInfo.InvariantCulture)).Append('\n');
        Metric("otelcol_process_memory_bytes", "gauge", "GC heap and process working set.");
        sb.Append("otelcol_process_memory_bytes{kind=\"gc_heap\"} ").Append(GC.GetTotalMemory(false)).Append('\n');
        sb.Append("otelcol_process_memory_bytes{kind=\"working_set\"} ").Append(Environment.WorkingSet).Append('\n');
        return sb.ToString();
    }

    /// <summary>Graceful: stops receiving, flushes every batcher, then drains every export queue.</summary>
    public async Task StopAsync()
    {
        if (Interlocked.Exchange(ref _stopped, 1) == 1) return;
        Volatile.Write(ref _shutdownDeadline, Stopwatch.GetTimestamp() + _o.ShutdownTimeoutMs * Stopwatch.Frequency / 1000);
        _stopping = true;
        _wake.Cancel();
        if (_server != null) await _server.StopAsync(TimeSpan.FromSeconds(10)); // in-flight requests finish first
        _tickerStop.Cancel();
        if (_ticker != null) await _ticker;
        foreach (var source in _sources.Values) source.Dispose();
        await DrainComponents();
        if (_admin != null) await _admin.StopAsync(TimeSpan.FromSeconds(2));
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync();
        foreach (Exporter e in _exporters)
        {
            e.Http?.Dispose();
            e.ConnectorQueue?.Dispose();
        }
    }

    private static IPEndPoint ParseEndpoint(string listen)
    {
        int colon = listen.LastIndexOf(':');
        string host = listen[..colon].Trim('[', ']');
        int port = int.Parse(listen[(colon + 1)..]);
        IPAddress ip = host is "" or "0.0.0.0" ? IPAddress.Any : host == "localhost" ? IPAddress.Loopback : IPAddress.Parse(host);
        return new IPEndPoint(ip, port);
    }

    // ---- receiver ----

    private static string? Context(string? peer, string? metadata) =>
        peer == null ? metadata : "@peer:" + peer + "\n" + metadata;

    private async ValueTask Handle(Http.Request req, Http.Response resp)
    {
        var options = _listeners[req.Listener];
        string? metadata = options.IncludeMetadata || options.Auth != null || options.Origins.Length > 0 ? HttpMetadata(req.RawHead.Span) : null;
        if (options.Origins.Length > 0 && options.ApplyCors(req, resp, metadata)) return;
        if (options.ResponseHeaders != null) resp.ExtraHeaders += options.ResponseHeaders;
        if (!options.TryGetSignal(req.Path, out Signal signal) || _routes[req.Listener][(int)signal].Count == 0)
        {
            Error(resp, 404, 5, "unknown path");
            return;
        }
        if (req.Method != Http.HttpMethod.Post)
        {
            resp.ExtraHeaders += "Allow: POST\r\n";
            Error(resp, 405, 12, "only POST is supported");
            return;
        }
        bool json = IsMediaType(req.ContentType, Json);
        if (!json && !IsMediaType(req.ContentType, Protobuf))
        {
            Error(resp, 415, 3, "unsupported content type (use application/x-protobuf or application/json)", true);
            return;
        }
        if (!Codecs.FromHttp(req.ContentEncoding, out Codec codec) || !Codecs.Available(codec) ||
            (codec != Codec.None && options.Codecs != null && !options.Codecs.Contains(codec)))
        {
            Error(resp, 415, 3, "unsupported content-encoding", json);
            return;
        }
        if (!Authenticate(options, metadata))
        {
            Error(resp, 401, 16, "unauthenticated", json);
            return;
        }
        (Ingest outcome, string? why) = await IngestAsync(req.Listener, signal, req.Body, codec, json, Context(req.Peer, options.IncludeMetadata ? metadata : null));
        switch (outcome)
        {
            case Ingest.Ok:
                resp.ContentType = json ? Json : Protobuf; // empty Export*ServiceResponse: full success
                if (json) resp.Body = EmptyJson;
                return;
            case Ingest.Refused:
                resp.ExtraHeaders += "Retry-After: 1\r\n";
                Error(resp, 503, 14, why!, json);
                return;
            default:
                Error(resp, 400, 3, why!, json);
                return;
        }
    }

    private async ValueTask HandleGrpc(Http2.GrpcRequest req, Http2.GrpcResponse resp)
    {
        if (!Http2.Grpc.TryGetSignal(req.Path, out Signal signal) || _routes[req.Listener][(int)signal].Count == 0)
        {
            resp.Status = Http2.Grpc.Unimplemented;
            resp.Message = "unknown service or method";
            return;
        }
        Codec codec = Codec.None;
        if (req.Compressed && (!Codecs.FromGrpc(req.Encoding, out codec) || !Codecs.Available(codec)))
        {
            resp.Status = Http2.Grpc.Unimplemented; // gRPC's status for an unsupported message encoding
            resp.Message = "unsupported grpc-encoding";
            return;
        }
        var options = _listeners[req.Listener];
        if (!Authenticate(options, req.Metadata))
        {
            resp.Status = 16;
            resp.Message = "unauthenticated";
            return;
        }
        (Ingest outcome, string? why) = await IngestAsync(req.Listener, signal, req.Message, codec, false, Context(req.Peer, options.IncludeMetadata ? req.Metadata : null));
        if (outcome == Ingest.Ok) return;
        resp.Status = outcome == Ingest.Refused ? Http2.Grpc.Unavailable : Http2.Grpc.InvalidArgument;
        resp.Message = why;
    }

    private enum Ingest { Ok, Refused, Invalid }

    /// <summary>
    /// Decompress, admit against the memory limit, validate, and hand to every pipeline the receiver
    /// feeds: shared by OTLP/HTTP and OTLP/gRPC.
    /// </summary>
    private async ValueTask<(Ingest, string?)> IngestAsync(int listener, Signal signal, ReadOnlyMemory<byte> body, Codec codec, bool json, string? metadata)
    {
        long limit = _listeners[listener].Limit > 0 ? _listeners[listener].Limit : _o.MaxBodyBytes;
        byte[]? inflated = null, transcoded = null;
        try
        {
            ReadOnlyMemory<byte> data = body;
            if (codec != Codec.None)
            {
                if (!Codecs.TryDecompress(codec, body, limit, out inflated, out int n, out string? err))
                {
                    Interlocked.Increment(ref Stats.Rejected);
                    return (Ingest.Invalid, err);
                }
                data = inflated.AsMemory(0, n);
            }
            if (json) // transcoded once at the door: everything after this is protobuf
            {
                if (!OtlpJson.TryToProto(signal, data.Span, limit, out transcoded, out int n, out string? err))
                {
                    Interlocked.Increment(ref Stats.Rejected);
                    return (Ingest.Invalid, err);
                }
                data = transcoded.AsMemory(0, n);
            }
            List<int> targets = _routes[listener][(int)signal];
            // Admission reserves the bytes (once per pipeline keeping a copy) atomically so concurrent
            // requests cannot overshoot the limit together; batchers turn the reservation into what they keep.
            long total = (long)data.Length * targets.Count;
            bool admitted = _budget.TryReserve(total, _o.MemoryLimitBytes);
            if (!admitted && _o.AdmissionWaitMs > 0)
            {
                // Back-pressure before refusal: wait (asynchronously) for the exporters to free memory.
                long deadline = Stopwatch.GetTimestamp() + (long)_o.AdmissionWaitMs * Stopwatch.Frequency / 1000;
                while (!admitted && !_stopping && Stopwatch.GetTimestamp() < deadline)
                {
                    await Task.Delay(1);
                    admitted = _budget.TryReserve(total, _o.MemoryLimitBytes);
                }
            }
            if (!admitted)
            {
                Interlocked.Increment(ref Stats.Refused);
                return (Ingest.Refused, "memory limit reached, retry later");
            }
            string? error = Accept(signal, data.Span, targets, metadata);
            if (error != null)
            {
                _budget.Add(-total);
                Interlocked.Increment(ref Stats.Rejected);
                return (Ingest.Invalid, error);
            }
            return (Ingest.Ok, null);
        }
        finally
        {
            if (inflated is { Length: > 0 }) ArrayPool<byte>.Shared.Return(inflated);
            if (transcoded is { Length: > 0 }) ArrayPool<byte>.Shared.Return(transcoded);
        }
    }

    [ThreadStatic] private static List<ResourceEntry>? t_resources;
    [ThreadStatic] private static int t_shard;
    private static int s_nextShard;

    /// <summary>
    /// Each thread gets its own shard, handed out round-robin on first use. With inline I/O the
    /// handlers run on one socket thread per core, so every thread owns a shard and its lock is
    /// uncontended (as with the C++ per-worker batchers). Thread-id modulo shard count clumped
    /// threads onto the same few shards and they queued on each other's locks.
    /// </summary>
    private static int ShardIndex(int count)
    {
        int s = t_shard;
        if (s == 0) t_shard = s = Interlocked.Increment(ref s_nextShard);
        return (s - 1) % count;
    }

    private string? Accept(Signal signal, ReadOnlySpan<byte> data, List<int> targets, string? metadata)
    {
        List<ResourceEntry> resources = t_resources ??= new List<ResourceEntry>(8);
        if (!Otlp.ParseRequest(signal, data, resources, out long items, out string? error)) return error;
        foreach (int p in targets) Deliver(_pipes[p], data, resources, items, metadata, 0);
        Interlocked.Increment(ref Stats.Requests);
        Interlocked.Add(ref Stats.ReceivedItems[(int)signal], items);
        return null;
    }

    private static bool IsMediaType(string? contentType, string want)
    {
        if (contentType == null) return false;
        if (ReferenceEquals(contentType, want)) return true; // the server hands out cached strings
        ReadOnlySpan<char> ct = contentType.AsSpan();
        int semi = ct.IndexOf(';');
        if (semi >= 0) ct = ct[..semi];
        return ct.Trim().Equals(want, StringComparison.OrdinalIgnoreCase);
    }

    private static readonly byte[] EmptyJson = "{}"u8.ToArray();

    /// <summary>An error response: a google.rpc.Status in the request's encoding (as the Go receiver does).</summary>
    private static void Error(Http.Response resp, int status, int grpcCode, string message, bool json = false)
    {
        resp.Status = status;
        resp.ContentType = json ? Json : Protobuf;
        resp.Body = json ? OtlpJson.ErrorStatus(grpcCode, message) : Otlp.EncodeStatus(grpcCode, message);
    }

    private async Task TickLoop()
    {
        double minTimeout = _pipes.Count == 0 ? 200 : _pipes.Min(p => p.Cfg.BatchOptions.Timeout.TotalMilliseconds);
        int tickMs = (int)Math.Clamp(minTimeout / 4, 1, 50);
        using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(tickMs));
        long trimEvery = 2 * Stopwatch.Frequency, nextTrim = Stopwatch.GetTimestamp() + trimEvery;
        long trimmedBytes = 0;
        long heapCeiling = _o.MemoryLimitBytes + _o.MemoryLimitBytes / 2, lastForcedGc = 0;
        try
        {
            while (await timer.WaitForNextTickAsync(_tickerStop.Token))
            {
                long now = Stopwatch.GetTimestamp();
                foreach (Pipe p in _pipes)
                {
                    foreach (Batcher b in p.Shards) b.Tick(now);
                    if (p.Cfg.MetadataKeys.Length > 0)
                        lock (p.Partitions)
                            foreach (Batcher b in p.Partitions.Values) b.Tick(now);
                }
                // Like the Go memory_limiter: the GC runs rarely under this workload (its budgets are
                // sized for throughput), so garbage piles up past the limit. Force a collection when the
                // heap passes 1.5x the limit, at most once a second.
                if (now - lastForcedGc > Stopwatch.Frequency && GC.GetTotalMemory(false) > heapCeiling)
                {
                    lastForcedGc = now;
                    GC.Collect(2, GCCollectionMode.Forced, blocking: true, compacting: false);
                }
                if (now >= nextTrim)
                {
                    nextTrim = now + trimEvery;
                    _server?.Sweep();
                    // After a load spike, hand idle batch buffers back to the OS. A full collection is
                    // needed because nothing else allocates (and so triggers a GC) once traffic stops.
                    trimmedBytes += BatchPool.Trim();
                    if (trimmedBytes >= 12L << 20)
                    {
                        trimmedBytes = 0;
                        // Compact the large object heap after a substantial release.
                        System.Runtime.GCSettings.LargeObjectHeapCompactionMode = System.Runtime.GCLargeObjectHeapCompactionMode.CompactOnce;
                        GC.Collect(2, GCCollectionMode.Forced, blocking: true, compacting: true);
                    }
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    // ---- exporters ----

    /// <summary>A finished batch is shared by every exporter of the pipeline; the last one to finish frees it.</summary>
    private void Emit(Pipe p, Batch b)
    {
        b.Share(p.Exporters.Length, _budget);
        foreach (Exporter e in p.Exporters) Enqueue(e, b);
    }

    private void ConnectorLoop(Exporter e, BlockingCollection<Batch> queue)
    {
        foreach (Batch b in queue.GetConsumingEnumerable())
        {
            try
            {
                t_connectorBatch = b;
                if (e.Plugin!.Push(b.Signal, b.Memory.Span, b.Metadata, out string error) == 0)
                    Count(e, b);
                else
                {
                    // A connector can already have delivered to some routes.
                    // Retrying the input here would duplicate those records.
                    Interlocked.Increment(ref Stats.ExportFailures);
                    Interlocked.Add(ref e.Failed[(int)b.Signal], b.Items);
                    DropFailedBatch(e, b, -1, error);
                }
            }
            catch (Exception ex) { DropFailedBatch(e, b, -1, ex.Message); }
            finally
            {
                t_connectorBatch = null;
                b.Done();
            }
        }
    }

    private async Task ExportLoop(Exporter e, int idx)
    {
        var rng = new Random(idx * 7919 + 17 + e.Cfg.Name.GetHashCode());
        await foreach (QueuedBatch entry in e.Queue!.Reader.ReadAllAsync())
        {
            lock (e.Queue)
            {
                e.Weight -= entry.Weight;
                Monitor.PulseAll(e.Queue);
            }
            if (e.Disk != null && _stopping && Stopwatch.GetTimestamp() > _shutdownDeadline) continue;
            Batch b;
            try { b = entry.Batch ?? e.Disk!.Load(entry.Path!); }
            catch (Exception ex) { Log($"could not read queued batch, retained: {ex.Message}"); continue; }
            try
            {
                switch (e.Cfg.Kind)
                {
                    case ExporterKind.Nop:
                        Count(e, b);
                        break;
                    case ExporterKind.Debug:
                        Console.Error.WriteLine($"{DateTime.UtcNow:yyyy-MM-ddTHH:mm:ss.fffZ}\tinfo\t{e.Cfg.Name}: {Otlp.Describe(b.Signal, b.Memory.Span, e.Cfg.Verbosity)}");
                        Count(e, b);
                        break;
                    default:
                        await ExportBatch(e, b, rng);
                        break;
                }
            }
            catch (Exception ex)
            {
                if (entry.Path != null)
                {
                    b.Retain = true;
                    Log($"{e.Cfg.Name}: retaining disk batch: {ex.Message}");
                    continue;
                }
                Interlocked.Add(ref e.Dropped[(int)b.Signal], b.Items);
                Interlocked.Add(ref Stats.DroppedItems, b.Items);
                Log($"{e.Cfg.Name}: dropping {b.Items} {Otlp.Name(b.Signal)}: {ex.Message}");
            }
            finally
            {
                if (entry.Path != null && !b.Retain)
                {
                    try { File.Delete(entry.Path); }
                    catch (Exception ex) when (ex is IOException or UnauthorizedAccessException) { Log($"failed to acknowledge disk batch: {ex.Message}"); }
                }
                b.Done();
            }
        }
    }

    private void Count(Exporter e, Batch b, ExportResponse response = default)
    {
        long lost = Math.Clamp(response.Rejected, 0, b.Items);
        if (lost > 0 || !string.IsNullOrEmpty(response.Message))
        {
            Interlocked.Add(ref Stats.DroppedItems, lost);
            Interlocked.Add(ref e.Dropped[(int)b.Signal], lost);
            Log($"{e.Cfg.Name}: partial success: {lost} rejected: {response.Message}");
        }
        Interlocked.Add(ref e.Exported[(int)b.Signal], b.Items - lost);
        Interlocked.Add(ref Stats.ExportedItems[(int)b.Signal], b.Items - lost);
        Interlocked.Increment(ref Stats.ExportedBatches);
    }

    private async Task ExportBatch(Exporter e, Batch b, Random rng)
    {
        bool grpc = e.Cfg.Kind == ExporterKind.OtlpGrpc, asJson = e.Cfg.Json && !grpc;
        byte[]? jsonBuf = null, zBuf = null;
        try
        {
            ReadOnlyMemory<byte> payload = b.Memory;
            if (asJson)
            {
                if (!OtlpJson.TryToJson(b.Signal, payload.Span, out jsonBuf, out int jn, out string? jerr)) // cannot happen for a validated batch
                {
                    Interlocked.Add(ref Stats.DroppedItems, b.Items);
                    Interlocked.Add(ref e.Dropped[(int)b.Signal], b.Items);
                    Log($"{e.Cfg.Name}: dropping {b.Items} {Otlp.Name(b.Signal)}: {jerr}");
                    return;
                }
                payload = jsonBuf.AsMemory(0, jn);
            }
            Codec codec = e.Cfg.Compression;
            if (codec != Codec.None)
            {
                if (Codecs.TryCompress(codec, payload.Span, e.Cfg.CompressionLevel, out zBuf, out int zn)) payload = zBuf.AsMemory(0, zn);
                else codec = Codec.None; // the compressor failed: send it uncompressed
            }
            await ExportPayload(e, b, rng, payload, codec, asJson);
        }
        finally
        {
            if (jsonBuf is { Length: > 0 }) ArrayPool<byte>.Shared.Return(jsonBuf);
            if (zBuf is { Length: > 0 }) ArrayPool<byte>.Shared.Return(zBuf);
        }
    }

    private async Task ExportPayload(Exporter e, Batch b, Random rng, ReadOnlyMemory<byte> payload, Codec codec, bool asJson)
    {
        long start = Stopwatch.GetTimestamp();
        double intervalMs = e.Cfg.RetryInitialMs;
        while (true)
        {
            int status;
            int retryAfterS = -1;
            string? error = null;
            ExportResponse response = default;
            if (e.Plugin != null)
            {
                int rc = e.Plugin.Push(b.Signal, payload.Span, b.Metadata, out error);
                status = rc == 0 ? 200 : rc == -2 ? 503 : 400;
            }
            else if (e.Cfg.Kind == ExporterKind.OtlpGrpc)
            {
                (int g, string? gm, bool retryInfo, response) = await SendGrpcAsync(e, b.Signal, payload, codec, b.Metadata);
                if (g == Http2.Grpc.Ok) status = 200;
                else
                {
                    // OTLP: RESOURCE_EXHAUSTED is retryable only with RetryInfo (else e.g. "message too large").
                    bool retry = g == Http2.Grpc.ResourceExhausted ? retryInfo : Http2.Grpc.Retryable(g);
                    status = g < 0 ? -1 : retry ? 503 : 400;
                    error = g < 0 ? gm : $"gRPC status {g} {gm}";
                }
            }
            else try
            {
                using var content = new ReadOnlyMemoryContent(payload);
                content.Headers.ContentType = asJson ? JsonHeader : ProtobufHeader;
                if (codec != Codec.None) content.Headers.ContentEncoding.Add(Codecs.HttpName(codec));
                using var msg = new HttpRequestMessage(HttpMethod.Post, e.Uris[(int)b.Signal])
                {
                    Content = content,
                    Version = HttpVersion.Version11,
                    VersionPolicy = HttpVersionPolicy.RequestVersionExact,
                };
                AddHeaders(msg, e, b.Metadata);
                using var cts = new CancellationTokenSource(e.Cfg.TimeoutMs);
                using HttpResponseMessage resp = await e.Http!.SendAsync(msg, HttpCompletionOption.ResponseContentRead, cts.Token);
                status = (int)resp.StatusCode;
                if (resp.IsSuccessStatusCode && resp.Content.Headers.ContentLength != 0)
                    response = ExportResponse.Read(await resp.Content.ReadAsByteArrayAsync(cts.Token), b.Signal, asJson);
                if (resp.Headers.RetryAfter?.Delta is TimeSpan d) retryAfterS = (int)d.TotalSeconds;
            }
            catch (Exception ex) when (ex is HttpRequestException or OperationCanceledException or IOException)
            {
                status = -1;
                error = Messages(ex);
            }

            if (status is >= 200 and < 300)
            {
                Count(e, b, response);
                return;
            }
            Interlocked.Increment(ref Stats.ExportFailures);
            Interlocked.Add(ref e.Failed[(int)b.Signal], b.Items);
            double waitMs = intervalMs / 2 + rng.NextDouble() * intervalMs; // +/-50% jitter
            if (retryAfterS > 0) waitMs = Math.Max(waitMs, retryAfterS * 1000.0);
            long now = Stopwatch.GetTimestamp();
            bool shuttingDown = _stopping;
            long deadline = shuttingDown
                ? Volatile.Read(ref _shutdownDeadline)
                : e.Cfg.RetryMaxElapsedMs == 0 ? long.MaxValue : start + (long)e.Cfg.RetryMaxElapsedMs * Stopwatch.Frequency / 1000;
            long waitTicks = (long)(waitMs * Stopwatch.Frequency / 1000);
            bool retryable = status is -1 or 429 or 502 or 503 or 504;
            if (shuttingDown && retryable && e.Disk != null) { b.Retain = true; return; }
            if (!retryable || !e.Cfg.RetryEnabled || now + waitTicks > deadline)
            {
                if (retryable && _stopping && e.Disk != null) { b.Retain = true; return; }
                DropFailedBatch(e, b, status, error);
                return;
            }
            Interlocked.Increment(ref Stats.Retries);
            try
            {
                // Before shutdown the wait can be cut short; afterwards it runs to completion (bounded by the deadline).
                await Task.Delay(TimeSpan.FromMilliseconds(waitMs), shuttingDown ? CancellationToken.None : _wake.Token);
            }
            catch (OperationCanceledException)
            {
            }
            intervalMs = Math.Min(intervalMs * 1.5, e.Cfg.RetryMaxIntervalMs);
        }
    }

    private void DropFailedBatch(Exporter e, Batch b, int status, string? error)
    {
        Interlocked.Add(ref Stats.DroppedItems, b.Items);
        Interlocked.Add(ref e.Dropped[(int)b.Signal], b.Items);
        long now = Stopwatch.GetTimestamp();
        long last = Interlocked.Read(ref _lastDropLog);
        if (now - last > Stopwatch.Frequency && Interlocked.CompareExchange(ref _lastDropLog, now, last) == last)
            Log(status < 0
                ? $"{e.Cfg.Name}: dropping {b.Items} {Otlp.Name(b.Signal)}: export failed: {error}"
                : $"{e.Cfg.Name}: dropping {b.Items} {Otlp.Name(b.Signal)}: export returned {error ?? "HTTP " + status}");
    }

    /// <summary>One OTLP/gRPC Export call over HTTP/2 cleartext (prior knowledge). Returns the gRPC status (-1: network error).</summary>
    private static async Task<(int Status, string? Message, bool RetryInfo, ExportResponse Response)> SendGrpcAsync(Exporter e, Signal signal, ReadOnlyMemory<byte> payload, Codec codec, string? metadata)
    {
        try
        {
            using var content = new GrpcMessageContent(payload, codec != Codec.None);
            using var msg = new HttpRequestMessage(HttpMethod.Post, e.Uris[(int)signal])
            {
                Content = content,
                Version = HttpVersion.Version20,
                VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            };
            msg.Headers.TE.Add(new TransferCodingWithQualityHeaderValue("trailers"));
            if (codec != Codec.None) msg.Headers.Add("grpc-encoding", Codecs.GrpcName(codec));
            AddHeaders(msg, e, metadata);
            using var cts = new CancellationTokenSource(e.Cfg.TimeoutMs);
            using HttpResponseMessage resp = await e.Http!.SendAsync(msg, HttpCompletionOption.ResponseContentRead, cts.Token);
            if (resp.StatusCode != HttpStatusCode.OK)
                return ((int)resp.StatusCode is 429 or 502 or 503 or 504 ? Http2.Grpc.Unavailable : Http2.Grpc.Unknown,
                    $"HTTP status {(int)resp.StatusCode}", false, default);
            // A normal response carries grpc-status in the trailers; a "trailers-only" one in the headers.
            string? st = Header(resp.TrailingHeaders, "grpc-status") ?? Header(resp.Headers, "grpc-status");
            string? gm = Header(resp.TrailingHeaders, "grpc-message") ?? Header(resp.Headers, "grpc-message");
            string? details = Header(resp.TrailingHeaders, "grpc-status-details-bin") ?? Header(resp.Headers, "grpc-status-details-bin");
            bool retryInfo = details != null && HasRetryInfo(details);
            int status = int.TryParse(st, out int code) ? code : Http2.Grpc.Unknown;
            var response = status == 0 && resp.Content.Headers.ContentLength > 5
                ? ExportResponse.Read(await resp.Content.ReadAsByteArrayAsync(cts.Token), signal, false, grpc: true) : default;
            return (status, gm == null ? null : Http2.Grpc.PercentDecode(gm), retryInfo, response);
        }
        catch (Exception ex) when (ex is HttpRequestException or OperationCanceledException or IOException)
        {
            return (-1, Messages(ex), false, default);
        }
    }

    /// <summary>The whole exception chain: the inner exceptions hold the actual cause (e.g. which certificate check failed).</summary>
    private static string Messages(Exception ex)
    {
        var parts = new List<string>();
        for (Exception? e = ex; e != null; e = e.InnerException)
            if (!e.Message.Contains("see inner exception", StringComparison.Ordinal)) parts.Add(e.Message);
        return parts.Count > 0 ? string.Join(": ", parts) : ex.Message;
    }

    private static string? Header(HttpHeaders h, string name) =>
        h.TryGetValues(name, out IEnumerable<string>? v) ? v.FirstOrDefault() : null;

    private static bool HasRetryInfo(string b64)
    {
        try
        {
            string s = b64.Replace('-', '+').Replace('_', '/');
            s = s.PadRight(s.Length + (4 - s.Length % 4) % 4, '=');
            return System.Text.Encoding.Latin1.GetString(Convert.FromBase64String(s)).Contains("google.rpc.RetryInfo");
        }
        catch (FormatException)
        {
            return false;
        }
    }

    /// <summary>A gRPC request body: the 5-byte length prefix, then the message (no copy of the payload).</summary>
    private sealed class GrpcMessageContent : HttpContent
    {
        private readonly ReadOnlyMemory<byte> _payload;
        private readonly byte[] _prefix = new byte[5];

        public GrpcMessageContent(ReadOnlyMemory<byte> payload, bool compressed)
        {
            _payload = payload;
            _prefix[0] = (byte)(compressed ? 1 : 0);
            System.Buffers.Binary.BinaryPrimitives.WriteUInt32BigEndian(_prefix.AsSpan(1), (uint)payload.Length);
            Headers.ContentType = new MediaTypeHeaderValue("application/grpc");
        }

        protected override async Task SerializeToStreamAsync(Stream stream, TransportContext? context)
        {
            await stream.WriteAsync(_prefix);
            await stream.WriteAsync(_payload);
        }

        protected override bool TryComputeLength(out long length)
        {
            length = 5 + _payload.Length;
            return true;
        }
    }

    internal static void Log(string msg) => Console.Error.WriteLine($"{DateTime.UtcNow:yyyy-MM-ddTHH:mm:ss.fffZ}\twarn\t{msg}");
}

public static class Compression
{
    /// <summary>Inflates a gzip or zlib body into a pooled buffer, refusing to exceed maxOut bytes.</summary>
    public static bool TryInflate(byte[] input, int length, long maxOut, out byte[] output, out int written, out string? error) =>
        TryInflate(input.AsMemory(0, length), maxOut, out output, out written, out error);

    public static bool TryInflate(ReadOnlyMemory<byte> body, long maxOut, out byte[] output, out int written, out string? error)
    {
        if (!System.Runtime.InteropServices.MemoryMarshal.TryGetArray(body, out ArraySegment<byte> seg)) seg = body.ToArray();
        byte[] input = seg.Array!;
        int length = seg.Count;
        output = ArrayPool<byte>.Shared.Rent((int)Math.Min(Math.Max(length * 4L, 64 * 1024), maxOut + 1));
        written = 0;
        error = null;
        try
        {
            using var ms = new MemoryStream(input, seg.Offset, length, writable: false);
            bool gzip = length >= 2 && input[seg.Offset] == 0x1F && input[seg.Offset + 1] == 0x8B;
            using Stream z = gzip ? new GZipStream(ms, CompressionMode.Decompress) : new ZLibStream(ms, CompressionMode.Decompress);
            while (true)
            {
                if (written == output.Length)
                {
                    if (written > maxOut) break;
                    byte[] nb = ArrayPool<byte>.Shared.Rent((int)Math.Min(output.Length * 2L, maxOut + 1));
                    output.AsSpan(0, written).CopyTo(nb);
                    ArrayPool<byte>.Shared.Return(output);
                    output = nb;
                }
                int n = z.Read(output, written, (int)Math.Min(output.Length - written, maxOut + 1 - written));
                if (n == 0) break;
                written += n;
                if (written > maxOut) break;
            }
            if (written > maxOut)
            {
                error = "decompressed body exceeds the size limit";
                ArrayPool<byte>.Shared.Return(output);
                output = [];
                return false;
            }
            return true;
        }
        catch (InvalidDataException e)
        {
            error = "invalid compressed body: " + e.Message;
            ArrayPool<byte>.Shared.Return(output);
            output = [];
            return false;
        }
    }

    public static byte[] Gzip(ReadOnlySpan<byte> data)
    {
        using var ms = new MemoryStream(data.Length / 3 + 64);
        using (var gz = new GZipStream(ms, CompressionLevel.Fastest, leaveOpen: true)) gz.Write(data);
        return ms.ToArray();
    }
}
