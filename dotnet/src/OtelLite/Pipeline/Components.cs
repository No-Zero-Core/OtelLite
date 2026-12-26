using System.Diagnostics;
using System.Text;
using OtelLite.Config;
using OtelLite.Proto;

namespace OtelLite.Pipeline;

public sealed partial class Collector
{
    private void StartComponents()
    {
        foreach (var (id, settings) in _o.Extensions)
            if (id.Split('/')[0] != "file_storage")
                _auth.Add(id, new NativeComponent("extensions", new Component(id, settings)));

        NativeComponent RequireAuth(string id, int capability)
        {
            if (!_auth.TryGetValue(id, out var auth) || (auth.Port & capability) == 0)
                throw new ArgumentException($"authenticator {id} is disabled or does not support this endpoint");
            return auth;
        }
        foreach (var listener in _listeners)
            if (listener.Auth != null) RequireAuth(listener.Auth, 1);
        foreach (Pipe p in _pipes)
        {
            // Share one decoded request across consecutive synchronous processors. A sampler
            // with a timer must still own its callback and resume at the next stage on release.
            var processors = p.Cfg.Processors;
            static bool Holds(Component c) => c.Name == "tail_sampling" || c.Name.StartsWith("tail_sampling/", StringComparison.Ordinal);
            for (int i = 0; i < processors.Count;)
            {
                int first = i++;
                bool sampling = Holds(processors[first]);
                if (!sampling)
                    while (i < processors.Count && !Holds(processors[i])) i++;
                int next = p.Processors.Count + 1;
                Component stage = processors[first];
                if (i - first > 1)
                {
                    var sequence = new YamlNode { Kind = YamlNode.Kinds.Seq };
                    for (int k = first; k < i; k++)
                        sequence.Seq.Add(new YamlNode { Kind = YamlNode.Kinds.Map, Map = { new(processors[k].Name, processors[k].Settings) } });
                    stage = new Component(p.Cfg.Name, sequence);
                }
                p.Processors.Add(new NativeComponent(i - first > 1 ? "processor_chain" : "processors", stage,
                    (_, data, _, metadata) => Continue(p, data, metadata, next, sampling), p.Cfg.Signal));
            }
        }
        foreach (Exporter e in _exporters)
        {
            if (e.Cfg.Auth != null) e.Auth = RequireAuth(e.Cfg.Auth, 2);
            if (e.Cfg.Plugin is { } plugin)
                e.Plugin = e.Cfg.Kind == ExporterKind.Connector
                    ? new NativeComponent("connectors", plugin, Input(e.Cfg.Name, plugin.Name.Split('/')[0] is "forward" or "routing"))
                    : new NativeComponent("exporters", plugin);
            if (e.Cfg.Storage is { } storage)
            {
                e.Disk = new DiskQueue(storage, e.Cfg.Fsync);
                foreach (string path in e.Disk.Pending)
                {
                    try
                    {
                        var (items, bytes) = e.Disk.Inspect(path);
                        Schedule(e, new QueuedBatch(null, path, Weight(e, items, bytes)));
                    }
                    catch (Exception ex) when (ex is InvalidDataException or IOException or UnauthorizedAccessException)
                    {
                        Log($"could not recover {path}, retained: {ex.Message}");
                    }
                }
            }
        }
    }

    private void StartSources()
    {
        foreach (var receiver in _o.ReceiverList)
            if (receiver.Source != null)
                _sources.Add(receiver.Name, new NativeComponent("receivers", receiver.Source, Input(receiver.Name)));
    }

    // Native connectors can return the pinned input to their synchronous
    // callback. Never retain a native pointer or assume a subset owns that input.
    [ThreadStatic] private static Batch? t_connectorBatch;

    private static bool Selected(string? names, string target)
    {
        if (names == null) return true;
        var list = names.AsSpan();
        foreach (var range in list.Split('\n'))
            if (list[range].SequenceEqual(target)) return true;
        return false;
    }

    // Build the routes once. A native producer may emit from a background thread, and a
    // connector may restrict a request to particular downstream pipelines.
    private NativeComponent.Output Input(string name, bool validated = false)
    {
        var routes = Enumerable.Range(0, Otlp.SignalCount)
            .Select(i => _pipes.Where(p => (int)p.Cfg.Signal == i && p.Cfg.Receivers.Contains(name)).ToArray()).ToArray();
        var passThrough = routes.Select(ps => validated && ps.All(p => !p.Cfg.Batch && p.Processors.Count == 0)).ToArray();
        var processFirst = routes.Select(ps => ps.All(p => p.Processors.Count != 0)).ToArray();
        return (signal, data, only, metadata) =>
        {
            var targets = routes[(int)signal];
            int count = targets.Length;
            if (only != null)
            {
                count = 0;
                foreach (var p in targets) if (Selected(only, p.Cfg.Name)) count++;
            }
            // Span equality tests the address and length, not the contents.
            var input = validated ? t_connectorBatch : null;
            if (input != null && (input.Signal != signal || data != input.Memory.Span)) input = null;
            if (count > 0 && passThrough[(int)signal] && input != null && input.Metadata == metadata)
            {
                Interlocked.Increment(ref Stats.Requests);
                Interlocked.Add(ref Stats.ReceivedItems[(int)signal], input.Items);
                foreach (var p in targets)
                {
                    if (!Selected(only, p.Cfg.Name)) continue;
                    input.AddHolders(p.Exporters.Length);
                    foreach (var e in p.Exporters) Enqueue(e, input);
                }
                return true;
            }
            // Connector deliveries are queued. Processor callbacks can nest on
            // this thread and use a separate list so they cannot overwrite ours.
            var resources = t_inputResources ??= new List<ResourceEntry>(4);
            // A processor consumes the whole validated body. Its callback
            // indexes the resulting resources, which can have new offsets.
            long items;
            bool valid;
            if (input != null && processFirst[(int)signal])
            {
                items = input.Items;
                valid = true;
            }
            else valid = validated
                ? Otlp.IndexValidated(signal, data, resources, out items)
                : Otlp.ParseRequest(signal, data, resources, out items, out _);
            if (count == 0 || !valid)
            {
                Interlocked.Increment(ref Stats.Rejected);
                return false;
            }
            if (!_budget.TryReserve((long)data.Length * count, _o.MemoryLimitBytes))
            {
                Interlocked.Increment(ref Stats.Refused);
                return false;
            }
            Interlocked.Increment(ref Stats.Requests);
            Interlocked.Add(ref Stats.ReceivedItems[(int)signal], items);
            foreach (var p in targets)
                if (Selected(only, p.Cfg.Name)) Deliver(p, data, resources, items, metadata, 0);
            return true;
        };
    }

    [ThreadStatic] private static List<ResourceEntry>? t_inputResources;
    [ThreadStatic] private static List<ResourceEntry>? t_finalResources;

    // A transform can change the body size and a sampler can release data much later.
    // The incoming span and resource offsets are never retained across that boundary.
    private bool Continue(Pipe p, ReadOnlySpan<byte> data, string? metadata, int stage, bool sampling)
    {
        var resources = stage == p.Processors.Count
            ? (t_finalResources ??= new List<ResourceEntry>(4))
            : new List<ResourceEntry>();
        // Tail sampling only regroups validated spans. Edits by other processors
        // still go through full schema validation before any downstream stage.
        string? error = null;
        bool valid = sampling
            ? Otlp.IndexValidated(p.Cfg.Signal, data, resources, out long items)
            : Otlp.ParseRequest(p.Cfg.Signal, data, resources, out items, out error);
        if (!valid)
        {
            Log($"{p.Cfg.Name}: processor produced invalid data: {error}");
            return false;
        }
        if (!_budget.TryReserve(data.Length, _o.MemoryLimitBytes))
        {
            Interlocked.Add(ref Stats.DroppedItems, items);
            return false;
        }
        Deliver(p, data, resources, items, metadata, stage);
        return true;
    }

    private void Deliver(Pipe p, ReadOnlySpan<byte> data, List<ResourceEntry> resources, long items, string? metadata, int stage)
    {
        if (stage < p.Processors.Count)
        {
            _budget.Add(-data.Length);
            int rc = p.Processors[stage].Push(p.Cfg.Signal, data, metadata, out string error, out long filtered);
            if (filtered > 0) Interlocked.Add(ref Stats.FilteredItems, filtered);
            if (rc < 0 && error.Length > 0)
            {
                Interlocked.Add(ref Stats.DroppedItems, items);
                Log($"{p.Cfg.Name}: processor failed: {error}");
            }
            return;
        }
        if (!p.Cfg.Batch || p.Cfg.Signal == Signal.Profiles)
        {
            // Profiles carry a request-level dictionary referenced by index by every resource.
            var b = new Batch { Signal = p.Cfg.Signal, Buffer = BatchPool.Rent(data.Length), Length = data.Length, Items = items, Metadata = metadata };
            data.CopyTo(b.Buffer);
            Emit(p, b);
            return;
        }
        Batcher batcher;
        if (p.Cfg.MetadataKeys.Length == 0)
            batcher = p.Shards[ShardIndex(p.Shards.Length)];
        else
        {
            string key = Partition(metadata, p.Cfg.MetadataKeys);
            lock (p.Partitions)
            {
                if (!p.Partitions.TryGetValue(key, out batcher!))
                {
                    if (p.Partitions.Count >= p.Cfg.MetadataLimit)
                    {
                        _budget.Add(-data.Length);
                        Interlocked.Add(ref Stats.DroppedItems, items);
                        return;
                    }
                    batcher = new Batcher(p.Cfg.Signal, p.BatchOptions, b =>
                    {
                        b.Metadata = key;
                        Emit(p, b);
                    }, _budget);
                    p.Partitions.Add(key, batcher);
                }
            }
        }
        batcher.Add(data, resources, Stopwatch.GetTimestamp(), data.Length);
    }

    private static string Partition(string? metadata, string[] keys)
    {
        if (metadata == null) return "";
        var lines = metadata.Split('\n', StringSplitOptions.RemoveEmptyEntries);
        var result = new StringBuilder();
        foreach (string key in keys)
        {
            var values = lines.Where(x => x.StartsWith(key + ":", StringComparison.OrdinalIgnoreCase))
                .Select(x => x[(key.Length + 1)..]);
            string value = string.Join(";", values);
            if (value.Length > 0) result.Append(key).Append(':').Append(value).Append('\n');
        }
        return result.ToString();
    }

    private static string HttpMetadata(ReadOnlySpan<byte> head)
    {
        var result = new StringBuilder();
        foreach (string line in Encoding.UTF8.GetString(head).Split("\r\n").Skip(1))
        {
            if (line.Length == 0) break;
            int colon = line.IndexOf(':');
            if (colon > 0) result.Append(line[..colon].ToLowerInvariant()).Append(':').Append(line[(colon + 1)..].Trim()).Append('\n');
        }
        return result.ToString();
    }

    private bool Authenticate(ListenerOptions listener, string? metadata)
    {
        if (listener.Auth == null || _auth[listener.Auth].Push(0, [], metadata, out _) == 0) return true;
        Interlocked.Increment(ref Stats.Unauthenticated);
        return false;
    }

    private static void AddHeaders(HttpRequestMessage msg, Exporter e, string? metadata)
    {
        foreach (var (name, value) in e.Cfg.Headers) msg.Headers.TryAddWithoutValidation(name, value);
        if (e.Auth == null) return;
        if (e.Auth.Push((Signal)1, [], metadata, out string values) != 0) throw new InvalidOperationException(values);
        foreach (string line in values.Split('\n', StringSplitOptions.RemoveEmptyEntries))
        {
            int colon = line.IndexOf(':');
            if (colon <= 0) throw new FormatException("invalid authentication header");
            msg.Headers.Add(line[..colon], line[(colon + 1)..]);
        }
    }

    private async Task DrainComponents()
    {
        var pending = _o.Connectors.ToHashSet();
        void DrainReady()
        {
            foreach (Pipe p in _pipes)
            {
                if (p.Drained || p.Cfg.Receivers.Any(pending.Contains)) continue;
                foreach (var processor in p.Processors) processor.Dispose();
                foreach (var b in p.Shards) b.Flush();
                foreach (var b in p.Partitions.Values) b.Flush();
                p.Drained = true;
            }
        }
        DrainReady();
        foreach (string id in _o.Connectors)
        {
            var connector = _exporters.First(e => e.Cfg.Name == id);
            connector.ConnectorQueue!.CompleteAdding();
            await Task.WhenAll(connector.Workers);
            connector.Plugin?.Dispose();
            pending.Remove(id);
            DrainReady();
        }
        foreach (var e in _exporters) e.Queue?.Writer.TryComplete();
        await Task.WhenAll(_exporters.SelectMany(e => e.Workers));
        foreach (var e in _exporters)
            if (e.Cfg.Kind != ExporterKind.Connector) e.Plugin?.Dispose();
        foreach (var auth in _auth.Values) auth.Dispose();
    }
}
