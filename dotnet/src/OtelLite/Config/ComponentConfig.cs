using OtelLite.Pipeline;
using OtelLite.Proto;

namespace OtelLite.Config;

public static partial class ConfigLoader
{
    private static IEnumerable<string> Values(YamlNode? node) => node switch
    {
        { IsScalar: true } => [node.Value],
        { IsSeq: true } => node.Seq.Select(x => x.Value),
        _ => [],
    };

    private static string? Auth(YamlNode n)
    {
        if (n.Get("auth") is not { } auth) return null;
        string name = Scalar(auth.Get("authenticator"));
        if (name == "") throw new Failure("auth.authenticator is required");
        return name;
    }

    private static ListenerOptions Listener(YamlNode n, long limit)
    {
        var opts = new ListenerOptions
        {
            Limit = limit, Auth = Auth(n),
            IncludeMetadata = Bool(n.Get("include_metadata"), false, "include_metadata"),
        };
        if (n.Get("tls") is { } t)
        {
            foreach (var (key, _) in t.Map)
                if (key is not ("cert_file" or "key_file" or "client_ca_file" or "min_version" or "max_version"))
                    throw new Failure($"unsupported receiver TLS setting {key}");
            string cert = Scalar(t.Get("cert_file")), keyFile = Scalar(t.Get("key_file"));
            if (cert == "" || keyFile == "") throw new Failure("receiver TLS requires cert_file and key_file");
            string min = Scalar(t.Get("min_version"), "1.2"), max = Scalar(t.Get("max_version"), "1.3");
            if (min is not ("1.2" or "1.3") || max is not ("1.2" or "1.3") || string.CompareOrdinal(min, max) > 0)
                throw new Failure("expected TLS versions 1.2 or 1.3 in ascending order");
            opts.Tls = new ReceiverTls(cert, keyFile, Scalar(t.Get("client_ca_file")), min, max);
        }
        return opts;
    }

    private static ListenerOptions HttpListener(YamlNode settings, long limit)
    {
        var opts = Listener(settings, limit);
        opts.Paths = new();
        for (int i = 0; i < Otlp.SignalCount; i++)
        {
            var signal = (Signal)i;
            string path = Scalar(settings.Get(Otlp.Name(signal) + "_url_path"), Otlp.PathOf(signal));
            if (!path.StartsWith('/') || !opts.Paths.TryAdd(path, signal)) throw new Failure("invalid or duplicate signal path");
        }
        foreach (string name in Values(settings.Get("compression_algorithms")))
        {
            if (!Codecs.FromHttp(name, out var codec) || !Codecs.Available(codec)) throw new Failure("unsupported compression " + name);
            (opts.Codecs ??= []).Add(codec);
        }
        static bool Invalid(string name) => name.Length == 0 || name.Any(c => char.IsControl(c) || c == ':' || char.IsWhiteSpace(c));
        if (settings.Get("response_headers") is { } headers)
            foreach (var (name, value) in headers.Map)
            {
                if (Invalid(name) || value.Value.Any(char.IsControl)) throw new Failure("invalid response header");
                opts.ResponseHeaders += name + ": " + value.Value + "\r\n";
            }
        if (settings.Get("cors") is { } cors)
        {
            opts.Origins = Values(cors.Get("allowed_origins")).ToArray();
            opts.AllowedHeaders = Values(cors.Get("allowed_headers")).ToArray();
            opts.ExposedHeaders = Values(cors.Get("exposed_headers")).ToArray();
            opts.MaxAge = Number(cors.Get("max_age"), 0, "cors.max_age");
            if (opts.AllowedHeaders.Concat(opts.ExposedHeaders).Any(Invalid)) throw new Failure("invalid CORS header");
        }
        return opts;
    }

    private static void QueueSettings(YamlNode n, ExporterConfig e, CollectorOptions opts)
    {
        if (n.Get("sending_queue") is not { } q) return;
        foreach (var (key, _) in q.Map)
            if (key is not ("enabled" or "num_consumers" or "sizer" or "queue_size" or "storage" or "block_on_overflow"))
                throw new Failure($"exporter {e.Name}: unsupported sending_queue setting {key}");
        long workers = Number(q.Get("num_consumers"), e.Consumers, "num_consumers");
        e.QueueSize = Number(q.Get("queue_size"), 1000, "queue_size");
        if (workers is < 1 or > 1024 || e.QueueSize < 1) throw new Failure("invalid num_consumers or queue_size");
        e.Consumers = (int)workers;
        e.QueueSizer = Scalar(q.Get("sizer"), "requests");
        if (e.QueueSizer is not ("requests" or "items" or "bytes")) throw new Failure("invalid sending_queue.sizer");
        e.BlockOnOverflow = Bool(q.Get("block_on_overflow"), false, "block_on_overflow");
        bool enabled = Bool(q.Get("enabled"), true, "sending_queue.enabled");
        if (!enabled)
        {
            e.QueueSize = workers;
            e.QueueSizer = "requests";
            e.BlockOnOverflow = true;
        }
        if (q.Get("storage") is not { } storage) return;
        if (!enabled) throw new Failure("storage requires an enabled queue");
        if (TypeOf(storage.Value) != "file_storage" || !opts.Extensions.TryGetValue(storage.Value, out var file))
            throw new Failure($"exporter {e.Name}: storage {storage.Value} is not enabled");
        string dir = Scalar(file.Get("directory"), "/var/lib/otelcol/file_storage");
        if (dir.Length == 0) throw new Failure("file_storage needs a directory");
        e.Storage = Path.Combine(dir, "exporter_" + e.Name.Replace('/', '_'));
        e.Fsync = Bool(file.Get("fsync"), false, "file_storage.fsync");
    }

    // The shutdown order must keep downstream pipelines alive until all their inputs have drained.
    private static void WireConnectors(Dictionary<string, YamlNode?> connectors, Dictionary<string, YamlNode?> receivers,
        Dictionary<string, YamlNode?> exporters, HashSet<string> usedReceivers, HashSet<string> usedExporters, CollectorOptions o)
    {
        var deps = new Dictionary<string, HashSet<string>>();
        foreach (var (id, n) in connectors)
        {
            if (!usedReceivers.Contains(id) && !usedExporters.Contains(id)) continue;
            string type = TypeOf(id);
            if (type is not ("forward" or "routing" or "count")) throw new Failure($"unknown connector {id}");
            if (receivers.ContainsKey(id) || exporters.ContainsKey(id)) throw new Failure($"ambiguous connector {id}");
            var inputs = o.Pipelines.Where(p => p.Exporters.Contains(id)).ToList();
            var outputs = o.Pipelines.Where(p => p.Receivers.Contains(id)).ToList();
            if (inputs.Count == 0 || outputs.Count == 0) throw new Failure($"connector {id} requires upstream and downstream pipelines");
            if (!inputs.Select(p => type == "count" ? Signal.Metrics : p.Signal).ToHashSet().SetEquals(outputs.Select(p => p.Signal)))
                throw new Failure($"connector {id} has incompatible signals");
            if (type == "routing")
            {
                var targets = Values(n!.Get("default_pipelines")).Concat(
                    (n.Get("table")?.Seq ?? []).SelectMany(row => Values(row.Get("pipelines"))));
                foreach (string target in targets)
                    if (!outputs.Any(p => p.Name == target)) throw new Failure($"connector {id}: invalid target {target}");
            }
            deps[id] = inputs.SelectMany(p => p.Receivers).Where(connectors.ContainsKey).ToHashSet();
        }
        while (deps.Count > 0)
        {
            string? id = deps.FirstOrDefault(kv => kv.Value.Count == 0).Key;
            if (id == null) throw new Failure("cycle in connector pipelines");
            deps.Remove(id);
            foreach (var set in deps.Values) set.Remove(id);
            o.Connectors.Add(id);
            // Match the native collector's bounded connector queues. This is a
            // per-connector concurrency limit, independent of the external exporter.
            int workers = Math.Min(Environment.ProcessorCount, 4);
            o.ExporterList.Add(new ExporterConfig
            {
                Kind = ExporterKind.Connector, Name = id, Consumers = workers, QueueSize = 4 * workers, BlockOnOverflow = true,
                Plugin = new Component(id, connectors[id]!),
            });
        }
    }
}
