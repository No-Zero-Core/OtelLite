using OtelLite.Pipeline;
using OtelLite.Proto;

namespace OtelLite.Config;

public sealed class ConfigResult
{
    public bool Ok;
    public string Error = "";
    public List<string> Warnings { get; } = [];
}

/// <summary>Builds the managed pipeline graph and resolves native component references.</summary>
public static partial class ConfigLoader
{
    private sealed class Failure(string message) : Exception(message);

    public static ConfigResult LoadFile(string path, CollectorOptions o) => LoadFiles([path], [], o);

    public static ConfigResult LoadFiles(IEnumerable<string> files, IEnumerable<string> overrides, CollectorOptions o) =>
        Configure(() =>
        {
            var root = new YamlNode { Kind = YamlNode.Kinds.Map };
            foreach (var file in files) root.Merge(Yaml.Parse(File.ReadAllText(file)));
            foreach (var arg in overrides)
            {
                int pos = arg.IndexOf('=');
                if (pos <= 0) throw new Failure("expected path::to::key=value");
                var node = Yaml.Value(arg[(pos + 1)..], 0);
                foreach (string k in arg[..pos].Split("::").Reverse())
                {
                    var map = new YamlNode { Kind = YamlNode.Kinds.Map };
                    map.Map.Add(new(k, node));
                    node = map;
                }
                root.Merge(node);
            }
            return root;
        }, o);

    public static ConfigResult Load(string text, CollectorOptions o) => Configure(() => Yaml.Parse(text), o);

    private static ConfigResult Configure(Func<YamlNode> source, CollectorOptions o)
    {
        var result = new ConfigResult();
        try
        {
            Run(source(), o, result);
            result.Ok = true;
        }
        catch (Exception e) when (e is Failure or YamlException or IOException or UnauthorizedAccessException or OverflowException)
        {
            result.Error = e.Message;
        }
        return result;
    }

    public static bool TryParseDuration(string s, out TimeSpan d)
    {
        d = TimeSpan.Zero;
        if (s == "0") return true;
        if (s.Length == 0) return false;
        double totalNs = 0;
        int i = 0;
        while (i < s.Length)
        {
            int j = i;
            while (j < s.Length && (char.IsAsciiDigit(s[j]) || s[j] == '.')) j++;
            if (j == i || !double.TryParse(s[i..j], System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture, out double v)) return false;
            int k = j;
            while (k < s.Length && (char.IsAsciiLetterLower(s[k]) || s[k] == 'µ')) k++;
            double mult = s[j..k] switch
            {
                "ns" => 1, "us" or "µs" => 1e3, "ms" => 1e6, "s" => 1e9, "m" => 60e9, "h" => 3600e9, _ => -1,
            };
            if (mult < 0) return false;
            totalNs += v * mult;
            i = k;
        }
        d = TimeSpan.FromTicks((long)(totalNs / 100));
        return true;
    }

    private static string TypeOf(string id) => id.Split('/')[0];

    private static string Scalar(YamlNode? n, string def = "") => n is { IsScalar: true } ? n.Value : def;

    private static long Number(YamlNode? n, long def, string what)
    {
        if (n == null || n.Kind == YamlNode.Kinds.Null) return def;
        return n.IsScalar && long.TryParse(n.Value, out long v) ? v : throw new Failure($"{what}: expected a number, got '{n.Value}'");
    }

    private static bool Bool(YamlNode? n, bool def, string what) =>
        n == null || n.Kind == YamlNode.Kinds.Null ? def
        : n.Value == "true" ? true : n.Value == "false" ? false : throw new Failure($"{what}: expected true or false");

    private static TimeSpan Duration(YamlNode? n, TimeSpan def, string what) =>
        n == null || n.Kind == YamlNode.Kinds.Null ? def
        : TryParseDuration(n.Value, out TimeSpan d) ? d : throw new Failure($"{what}: invalid duration '{n.Value}'");

    private static string ListenAddr(string ep)
    {
        string a = ep;
        int s = a.IndexOf("://", StringComparison.Ordinal);
        if (s >= 0) a = a[(s + 3)..];
        if (a.StartsWith("localhost:", StringComparison.Ordinal)) a = "127.0.0.1" + a[9..];
        if (a.StartsWith(':')) a = "0.0.0.0" + a;
        return a;
    }

    private static void Run(YamlNode root, CollectorOptions o, ConfigResult res)
    {
        if (!root.IsMap) throw new Failure("the configuration must be a mapping");
        Dictionary<string, YamlNode?> Section(string key)
        {
            var d = new Dictionary<string, YamlNode?>();
            YamlNode? s = root.Get(key);
            if (s == null || s.Kind == YamlNode.Kinds.Null) return d;
            if (!s.IsMap) throw new Failure($"{key}: expected a mapping");
            foreach (var kv in s.Map) d[kv.Key] = kv.Value;
            return d;
        }
        var receivers = Section("receivers");
        var processors = Section("processors");
        var exporters = Section("exporters");
        var connectors = Section("connectors");
        var extensions = Section("extensions");
        o.Extensions.Clear();
        o.Connectors.Clear();
        foreach (string id in Values(root.Get("service")?.Get("extensions")))
        {
            if (!extensions.TryGetValue(id, out var n) || n == null) throw new Failure($"extension {id} is not defined");
            switch (TypeOf(id))
            {
                case "health_check":
                    o.HealthListen = ListenAddr(Scalar(n.Get("endpoint"), "localhost:13133"));
                    o.HealthPath = Scalar(n.Get("path"), "/");
                    break;
                case "zpages": o.ZpagesListen = ListenAddr(Scalar(n.Get("endpoint"), "localhost:55679")); break;
                case "file_storage" or "basicauth" or "bearertokenauth" or "headers_setter":
                    o.Extensions[id] = n;
                    break;
                default: throw new Failure($"extension {id} is not supported");
            }
        }
        if (root.Get("service")?.Get("telemetry")?.Get("metrics") is { IsMap: true } tm && Scalar(tm.Get("level")) != "none")
        {
            if (tm.Get("address") is { } addr) o.MetricsListen = ListenAddr(Scalar(addr));
            if (tm.Get("readers") is { IsSeq: true } readers)
                foreach (YamlNode r in readers.Seq)
                    if (r.Get("pull")?.Get("exporter")?.Get("prometheus") is { } prom)
                        o.MetricsListen = ListenAddr($"{Scalar(prom.Get("host"), "localhost")}:{Scalar(prom.Get("port"), "8888")}");
        }
        YamlNode? pipelines = root.Get("service")?.Get("pipelines");
        if (pipelines is not { IsMap: true } || pipelines.Map.Count == 0) throw new Failure("service.pipelines is required");

        o.ReceiverList.Clear();
        o.ExporterList.Clear();
        o.Pipelines.Clear();
        var usedReceivers = new HashSet<string>();
        var usedExporters = new HashSet<string>();
        bool anyLimiter = false;
        foreach (var (pid, p) in pipelines.Map)
        {
            var pc = new PipelineConfig { Name = pid, Batch = false };
            pc.Signal = TypeOf(pid) switch
            {
                "traces" => Signal.Traces,
                "metrics" => Signal.Metrics,
                "logs" => Signal.Logs,
                "profiles" => Signal.Profiles,
                var t => throw new Failure($"pipeline {pid}: signal '{t}' is not supported (traces, metrics, logs, profiles)"),
            };
            List<string> List(string key)
            {
                YamlNode? l = p.Get(key);
                if (l == null) return [];
                return l.IsSeq ? l.Seq.Select(x => x.Value).ToList() : l.IsScalar ? [l.Value] : [];
            }
            pc.Receivers.AddRange(List("receivers"));
            pc.Exporters.AddRange(List("exporters"));
            if (pc.Receivers.Count == 0) throw new Failure($"pipeline {pid} must have at least one receiver");
            if (pc.Exporters.Count == 0) throw new Failure($"pipeline {pid} must have at least one exporter");
            foreach (string r in pc.Receivers)
                if (!receivers.ContainsKey(r) && !connectors.ContainsKey(r)) throw new Failure($"pipeline {pid} references receiver {r}, which is not defined");
                else usedReceivers.Add(r);
            foreach (string e in pc.Exporters)
                if (!exporters.ContainsKey(e) && !connectors.ContainsKey(e)) throw new Failure($"pipeline {pid} references exporter {e}, which is not defined");
                else usedExporters.Add(e);
            foreach (string pr in List("processors"))
            {
                if (!processors.TryGetValue(pr, out YamlNode? n)) throw new Failure($"pipeline {pid} references processor {pr}, which is not defined");
                switch (TypeOf(pr))
                {
                    case "batch":
                        if (pc.Signal == Signal.Profiles) throw new Failure("profiles cannot be batched across request dictionaries");
                        pc.Batch = true;
                        pc.MetadataKeys = Values(n?.Get("metadata_keys")).Select(k => k.ToLowerInvariant()).ToArray();
                        pc.MetadataLimit = Number(n?.Get("metadata_cardinality_limit"), 1000, pr);
                        if (pc.MetadataLimit < 1) throw new Failure("metadata_cardinality_limit must be positive");
                        if (n is { Kind: not YamlNode.Kinds.Null })
                        {
                            pc.BatchOptions.SendBatchSize = Math.Max(1, Number(n.Get("send_batch_size"), pc.BatchOptions.SendBatchSize, $"processor {pr} send_batch_size"));
                            pc.BatchOptions.SendBatchMaxSize = Math.Max(0, Number(n.Get("send_batch_max_size"), pc.BatchOptions.SendBatchMaxSize, $"processor {pr} send_batch_max_size"));
                            pc.BatchOptions.Timeout = Duration(n.Get("timeout"), pc.BatchOptions.Timeout, $"processor {pr} timeout");
                        }
                        break;
                    case "memory_limiter":
                        long mib = n is { Kind: not YamlNode.Kinds.Null } ? Number(n.Get("limit_mib"), 0, $"processor {pr} limit_mib") : 0;
                        if (n?.Get("limit_percentage") != null) res.Warnings.Add($"processor {pr}: limit_percentage is not supported; use limit_mib");
                        if (mib > 0)
                        {
                            long bytes = mib << 20;
                            o.MemoryLimitBytes = anyLimiter ? Math.Min(o.MemoryLimitBytes, bytes) : bytes;
                            anyLimiter = true;
                        }
                        break;
                    case "attributes" or "resource" or "filter" or "transform" or "tail_sampling" or "probabilistic_sampler" or "resourcedetection" or "k8sattributes":
                        if (pc.Batch) throw new Failure($"pipeline {pid}: batch must follow data processors");
                        pc.Processors.Add(new Component(pr, n!));
                        break;
                    default:
                        throw new Failure($"processor {pr}: type '{TypeOf(pr)}' is not supported");
                }
            }
            o.Pipelines.Add(pc);
        }

        foreach (var (id, n) in receivers)
        {
            if (!usedReceivers.Contains(id)) continue;
            var r = new ReceiverConfig { Name = id, Http = "", Grpc = "" };
            string type = TypeOf(id);
            if (type is "zipkin" or "filelog" or "hostmetrics" or "prometheus")
            {
                var expected = type switch { "zipkin" => Signal.Traces, "filelog" => Signal.Logs, _ => Signal.Metrics };
                if (o.Pipelines.Any(p => p.Receivers.Contains(id) && p.Signal != expected))
                    throw new Failure($"receiver {id} produces only {expected}");
                r.Source = new Component(id, n!);
                o.ReceiverList.Add(r);
                continue;
            }
            if (type == "nop")
            {
                o.ReceiverList.Add(r);
                continue;
            }
            if (type != "otlp") throw new Failure($"receiver {id}: type '{type}' is not supported");
            YamlNode? protocols = n?.Get("protocols");
            if (protocols is not { IsMap: true }) throw new Failure($"receiver {id}: needs protocols.grpc and/or protocols.http");
            if (protocols.Get("grpc") is { } g)
            {
                r.Grpc = ListenAddr(Scalar(g.Get("endpoint"), "localhost:4317"));
                long mib = Number(g.Get("max_recv_msg_size_mib"), 0, $"receiver {id} max_recv_msg_size_mib");
                if (mib is < 0 or > 4095) throw new Failure("invalid max_recv_msg_size_mib");
                r.GrpcOptions = Listener(g, mib << 20);
            }
            if (protocols.Get("http") is { } h)
            {
                r.Http = ListenAddr(Scalar(h.Get("endpoint"), "localhost:4318"));
                long bytes = Number(h.Get("max_request_body_size"), 0, $"receiver {id} max_request_body_size");
                if (bytes < 0) throw new Failure("invalid max_request_body_size");
                r.HttpOptions = HttpListener(h, bytes);
            }
            if (r.Http.Length == 0 && r.Grpc.Length == 0) throw new Failure($"receiver {id}: no protocols enabled");
            o.ReceiverList.Add(r);
        }

        foreach (var (id, n) in exporters)
        {
            if (!usedExporters.Contains(id)) continue;
            var e = new ExporterConfig { Name = id };
            e.Kind = TypeOf(id) switch
            {
                "otlp_http" or "otlphttp" => ExporterKind.OtlpHttp,
                "otlp_grpc" or "otlp" => ExporterKind.OtlpGrpc,
                "debug" or "logging" => ExporterKind.Debug,
                "nop" => ExporterKind.Nop,
                "file" or "prometheus" or "loadbalancing" => ExporterKind.Sink,
                var t => throw new Failure($"exporter {id}: type '{t}' is not supported"),
            };
            if (e.Kind == ExporterKind.Sink)
            {
                if (TypeOf(id) == "prometheus" && o.Pipelines.Any(p => p.Exporters.Contains(id) && p.Signal != Signal.Metrics))
                    throw new Failure("prometheus exporter requires metrics");
                e.Consumers = 1;
                var settings = new YamlNode { Kind = YamlNode.Kinds.Map };
                settings.Map.AddRange(n!.Map.Where(kv => kv.Key is not ("sending_queue" or "retry_on_failure")));
                e.Plugin = new Component(id, settings);
            }
            if (e.Kind == ExporterKind.Debug)
            {
                string v = Scalar(n?.Get("verbosity"), "basic");
                e.Verbosity = v == "detailed" ? 2 : v == "normal" ? 1 : 0;
            }
            if (e.Kind is ExporterKind.OtlpHttp or ExporterKind.OtlpGrpc)
            {
                if (n == null || n.Kind == YamlNode.Kinds.Null) throw new Failure($"exporter {id}: endpoint is required");
                e.Endpoint = Scalar(n.Get("endpoint"));
                for (int i = 0; i < Otlp.SignalCount; i++)
                    if (Scalar(n.Get(Otlp.Name((Signal)i) + "_endpoint")) is { Length: > 0 } se) e.SignalEndpoints[i] = se;
                if (e.Endpoint.Length == 0)
                {
                    if (e.Kind == ExporterKind.OtlpGrpc || o.Pipelines.Any(p => p.Exporters.Contains(id) && e.SignalEndpoints[(int)p.Signal] == null))
                        throw new Failure($"exporter {id}: endpoint is required");
                    e.Endpoint = e.SignalEndpoints.First(x => x != null)!;
                }
                e.Auth = Auth(n);
                // TLS, with the Go Collector's defaults: OTLP/HTTP follows the URL scheme; OTLP/gRPC is
                // secure unless tls.insecure is true or the endpoint says http://.
                if (n.Get("tls") is { } tls)
                {
                    e.TlsInsecure = Bool(tls.Get("insecure"), false, $"exporter {id} tls.insecure");
                    e.TlsInsecureSkipVerify = Bool(tls.Get("insecure_skip_verify"), false, $"exporter {id} tls.insecure_skip_verify");
                    e.TlsCaFile = Scalar(tls.Get("ca_file")) is { Length: > 0 } ca ? ca : null;
                    e.TlsCertFile = Scalar(tls.Get("cert_file")) is { Length: > 0 } cf ? cf : null;
                    e.TlsKeyFile = Scalar(tls.Get("key_file")) is { Length: > 0 } kf ? kf : null;
                    e.TlsServerName = Scalar(tls.Get("server_name_override")) is { Length: > 0 } sn ? sn : null;
                    if ((e.TlsCertFile == null) != (e.TlsKeyFile == null)) throw new Failure($"exporter {id}: tls needs both cert_file and key_file");
                }
                bool grpc = e.Kind == ExporterKind.OtlpGrpc;
                string comp = Scalar(n.Get("compression"), "gzip");
                if (!Codecs.FromConfig(comp, grpc, out Codec codec))
                    throw new Failure($"exporter {id}: compression '{comp}' is not supported ({(grpc ? "gzip, zstd, snappy or none" : "gzip, zlib, deflate, zstd, snappy, x-snappy-framed, lz4 or none")})");
                if (!Codecs.Available(codec)) throw new Failure($"exporter {id}: compression '{comp}' is not available (its native library was not found)");
                e.Compression = codec;
                if (n.Get("compression_params") is { } cp)
                    e.CompressionLevel = (int)Number(cp.Get("level"), 0, $"exporter {id} compression_params.level");
                if (n.Get("encoding") is { } en)
                {
                    string v = Scalar(en);
                    if (grpc) res.Warnings.Add($"exporter {id}: encoding applies to otlp_http only and was ignored");
                    else if (v == "json") e.Json = true;
                    else if (v is not ("proto" or "")) throw new Failure($"exporter {id}: encoding '{v}' is not supported (proto or json)");
                }
                if (n.Get("headers") is { IsMap: true } hs)
                    foreach (var (k, v) in hs.Map) e.Headers.Add(new(k, Scalar(v)));
                e.TimeoutMs = (int)Duration(n.Get("timeout"), TimeSpan.FromMilliseconds(e.TimeoutMs), $"exporter {id} timeout").TotalMilliseconds;
            }
            if (n != null)
            {
                QueueSettings(n, e, o);
                if (n.Get("retry_on_failure") is { } rt)
                {
                    e.RetryEnabled = Bool(rt.Get("enabled"), e.RetryEnabled, $"exporter {id} retry_on_failure.enabled");
                    e.RetryInitialMs = (int)Duration(rt.Get("initial_interval"), TimeSpan.FromMilliseconds(e.RetryInitialMs), $"exporter {id} initial_interval").TotalMilliseconds;
                    e.RetryMaxIntervalMs = (int)Duration(rt.Get("max_interval"), TimeSpan.FromMilliseconds(e.RetryMaxIntervalMs), $"exporter {id} max_interval").TotalMilliseconds;
                    if (e.RetryEnabled && (e.RetryInitialMs <= 0 || e.RetryMaxIntervalMs < e.RetryInitialMs))
                        throw new Failure("expected a positive initial_interval no larger than max_interval");
                    e.RetryMaxElapsedMs = (int)Duration(rt.Get("max_elapsed_time"), TimeSpan.FromMilliseconds(e.RetryMaxElapsedMs), $"exporter {id} max_elapsed_time").TotalMilliseconds;
                }
            }
            o.ExporterList.Add(e);
        }

        WireConnectors(connectors, receivers, exporters, usedReceivers, usedExporters, o);

        // Two receivers on one address would fail to bind; say so clearly (port 0 means any free port).
        var seen = new Dictionary<string, string>();
        foreach (ReceiverConfig r in o.ReceiverList)
            foreach (string a in new[] { r.Http, r.Grpc })
            {
                if (a.Length == 0 || a.EndsWith(":0", StringComparison.Ordinal)) continue;
                if (seen.TryGetValue(a, out string? other)) throw new Failure($"receivers {other} and {r.Name} both listen on {a}");
                seen[a] = r.Name;
            }
    }
}
