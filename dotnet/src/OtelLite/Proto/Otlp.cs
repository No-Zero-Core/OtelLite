using System.Runtime.CompilerServices;

namespace OtelLite.Proto;

public enum Signal { Traces = 0, Metrics = 1, Logs = 2, Profiles = 3 }

/// <summary>One top-level resource_spans / resource_metrics / resource_logs entry of a request.</summary>
public readonly record struct ResourceEntry(int Offset, int Size, long Items);

/// <summary>
/// OTLP schema validation, item counting and splitting, all directly on protobuf bytes.
/// Mirrors cpp/src/otlp.cpp.
/// </summary>
public static class Otlp
{
    public const int SignalCount = 4;
    private const int MaxDepth = 64;

    public static string Name(Signal s) => s switch
    {
        Signal.Traces => "traces",
        Signal.Metrics => "metrics",
        Signal.Profiles => "profiles",
        _ => "logs",
    };

    public static string PathOf(Signal s) => s switch
    {
        Signal.Traces => "/v1/traces",
        Signal.Metrics => "/v1/metrics",
        Signal.Profiles => "/v1development/profiles",
        _ => "/v1/logs",
    };

    public static bool TryGetSignal(string? path, out Signal s)
    {
        switch (path)
        {
            case "/v1/traces": s = Signal.Traces; return true;
            case "/v1/metrics": s = Signal.Metrics; return true;
            case "/v1development/profiles": s = Signal.Profiles; return true;
            case "/v1/logs": s = Signal.Logs; return true;
            default: s = default; return false;
        }
    }

    // ---- schema (opentelemetry-proto v1); unlisted field numbers are unknown fields ----

    private enum Kind : sbyte { None = -1, Varint, I64, I32, Bytes, Id16, Id8, Message, PackedVarint, PackedI64, String }

    private sealed class Msg
    {
        public readonly string Name;
        private readonly Kind[] _kinds = new Kind[17];
        private readonly Msg?[] _msgs = new Msg?[17];

        public Msg(string name)
        {
            Name = name;
            Array.Fill(_kinds, Kind.None);
        }

        public Msg F(uint n, Kind k)
        {
            _kinds[n] = k;
            return this;
        }

        public Msg M(uint n, Msg m)
        {
            _kinds[n] = Kind.Message;
            _msgs[n] = m;
            return this;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public Kind Lookup(uint n, out Msg? m)
        {
            if (n < 17)
            {
                m = _msgs[n];
                return _kinds[n];
            }
            m = null;
            return Kind.None;
        }
    }

    private static readonly Msg AnyValue = new("AnyValue"), ArrayValue = new("ArrayValue"),
        KeyValueList = new("KeyValueList"), KeyValue = new("KeyValue"), Resource = new("Resource"),
        Scope = new("InstrumentationScope"), Status = new("Status"), SpanEvent = new("Span.Event"),
        SpanLink = new("Span.Link"), Span = new("Span"), ScopeSpans = new("ScopeSpans"),
        ResourceSpans = new("ResourceSpans"), LogRecord = new("LogRecord"), ScopeLogs = new("ScopeLogs"),
        ResourceLogs = new("ResourceLogs"), Exemplar = new("Exemplar"), NumberDP = new("NumberDataPoint"),
        HistogramDP = new("HistogramDataPoint"), Buckets = new("Buckets"),
        ExpHistogramDP = new("ExponentialHistogramDataPoint"), ValueAtQuantile = new("ValueAtQuantile"),
        SummaryDP = new("SummaryDataPoint"), Gauge = new("Gauge"), Sum = new("Sum"), Histogram = new("Histogram"),
        ExpHistogram = new("ExponentialHistogram"), Summary = new("Summary"), Metric = new("Metric"),
        ScopeMetrics = new("ScopeMetrics"), ResourceMetrics = new("ResourceMetrics");

    private static readonly Msg ValueType = new("ValueType"),
        Sample = new("Sample"),
        PMapping = new("PMapping"),
        PLine = new("PLine"),
        PLocation = new("PLocation"),
        PFunction = new("PFunction"),
        PLink = new("PLink"),
        PStack = new("PStack"),
        KeyValueAndUnit = new("KeyValueAndUnit"),
        PDictionary = new("PDictionary"),
        Profile = new("Profile"),
        ScopeProfiles = new("ScopeProfiles"),
        ResourceProfiles = new("ResourceProfiles");

    private sealed record SignalSchema(Msg Resource, Msg Scope, Msg Item, bool Metrics);
    private static readonly SignalSchema[] Schemas;

    static Otlp()
    {
        AnyValue.F(1, Kind.String).F(2, Kind.Varint).F(3, Kind.Varint).F(4, Kind.I64).M(5, ArrayValue)
            .M(6, KeyValueList).F(7, Kind.Bytes).F(8, Kind.Varint);
        ArrayValue.M(1, AnyValue);
        KeyValueList.M(1, KeyValue);
        KeyValue.F(1, Kind.String).M(2, AnyValue).F(3, Kind.Varint);
        var entityRef = new Msg("EntityRef").F(1, Kind.String).F(2, Kind.String).F(3, Kind.String).F(4, Kind.String);
        Resource.M(1, KeyValue).F(2, Kind.Varint).M(3, entityRef);
        Scope.F(1, Kind.String).F(2, Kind.String).M(3, KeyValue).F(4, Kind.Varint);

        Status.F(2, Kind.String).F(3, Kind.Varint);
        SpanEvent.F(1, Kind.I64).F(2, Kind.String).M(3, KeyValue).F(4, Kind.Varint);
        SpanLink.F(1, Kind.Id16).F(2, Kind.Id8).F(3, Kind.String).M(4, KeyValue).F(5, Kind.Varint).F(6, Kind.I32);
        Span.F(1, Kind.Id16).F(2, Kind.Id8).F(3, Kind.String).F(4, Kind.Id8).F(5, Kind.String).F(6, Kind.Varint)
            .F(7, Kind.I64).F(8, Kind.I64).M(9, KeyValue).F(10, Kind.Varint).M(11, SpanEvent).F(12, Kind.Varint)
            .M(13, SpanLink).F(14, Kind.Varint).M(15, Status).F(16, Kind.I32);
        ScopeSpans.M(1, Scope).M(2, Span).F(3, Kind.String);
        ResourceSpans.M(1, Resource).M(2, ScopeSpans).F(3, Kind.String);

        LogRecord.F(1, Kind.I64).F(11, Kind.I64).F(2, Kind.Varint).F(3, Kind.String).M(5, AnyValue).M(6, KeyValue)
            .F(7, Kind.Varint).F(8, Kind.I32).F(9, Kind.Id16).F(10, Kind.Id8).F(12, Kind.String);
        ScopeLogs.M(1, Scope).M(2, LogRecord).F(3, Kind.String);
        ResourceLogs.M(1, Resource).M(2, ScopeLogs).F(3, Kind.String);

        Exemplar.M(7, KeyValue).F(2, Kind.I64).F(3, Kind.I64).F(6, Kind.I64).F(4, Kind.Id8).F(5, Kind.Id16);
        NumberDP.M(7, KeyValue).F(2, Kind.I64).F(3, Kind.I64).F(4, Kind.I64).F(6, Kind.I64).M(5, Exemplar)
            .F(8, Kind.Varint);
        HistogramDP.M(9, KeyValue).F(2, Kind.I64).F(3, Kind.I64).F(4, Kind.I64).F(5, Kind.I64)
            .F(6, Kind.PackedI64).F(7, Kind.PackedI64).M(8, Exemplar).F(10, Kind.Varint).F(11, Kind.I64)
            .F(12, Kind.I64);
        Buckets.F(1, Kind.Varint).F(2, Kind.PackedVarint);
        ExpHistogramDP.M(1, KeyValue).F(2, Kind.I64).F(3, Kind.I64).F(4, Kind.I64).F(5, Kind.I64)
            .F(6, Kind.Varint).F(7, Kind.I64).M(8, Buckets).M(9, Buckets).F(10, Kind.Varint).M(11, Exemplar)
            .F(12, Kind.I64).F(13, Kind.I64).F(14, Kind.I64);
        ValueAtQuantile.F(1, Kind.I64).F(2, Kind.I64);
        SummaryDP.M(7, KeyValue).F(2, Kind.I64).F(3, Kind.I64).F(4, Kind.I64).F(5, Kind.I64)
            .M(6, ValueAtQuantile).F(8, Kind.Varint);
        Gauge.M(1, NumberDP);
        Sum.M(1, NumberDP).F(2, Kind.Varint).F(3, Kind.Varint);
        Histogram.M(1, HistogramDP).F(2, Kind.Varint);
        ExpHistogram.M(1, ExpHistogramDP).F(2, Kind.Varint);
        Summary.M(1, SummaryDP);
        Metric.F(1, Kind.String).F(2, Kind.String).F(3, Kind.String).M(5, Gauge).M(7, Sum).M(9, Histogram)
            .M(10, ExpHistogram).M(11, Summary).M(12, KeyValue);
        ScopeMetrics.M(1, Scope).M(2, Metric).F(3, Kind.String);
        ResourceMetrics.M(1, Resource).M(2, ScopeMetrics).F(3, Kind.String);

        ValueType.F(1, Kind.Varint).F(2, Kind.Varint);
        Sample.F(1, Kind.Varint).F(2, Kind.PackedVarint).F(3, Kind.Varint).F(4, Kind.PackedVarint).F(5, Kind.PackedI64);
        PMapping.F(1, Kind.Varint).F(2, Kind.Varint).F(3, Kind.Varint).F(4, Kind.Varint).F(5, Kind.PackedVarint);
        PLine.F(1, Kind.Varint).F(2, Kind.Varint).F(3, Kind.Varint);
        PLocation.F(1, Kind.Varint).F(2, Kind.Varint).M(3, PLine).F(4, Kind.PackedVarint);
        PFunction.F(1, Kind.Varint).F(2, Kind.Varint).F(3, Kind.Varint).F(4, Kind.Varint);
        PLink.F(1, Kind.Id16).F(2, Kind.Id8);
        PStack.F(1, Kind.PackedVarint);
        KeyValueAndUnit.F(1, Kind.Varint).M(2, AnyValue).F(3, Kind.Varint);
        PDictionary.M(1, PMapping).M(2, PLocation).M(3, PFunction).M(4, PLink).F(5, Kind.String).M(6, KeyValueAndUnit).M(7, PStack);
        Profile.M(1, ValueType).M(2, Sample).F(3, Kind.I64).F(4, Kind.Varint).M(5, ValueType).F(6, Kind.Varint).F(7, Kind.Id16).F(8, Kind.Varint).F(9, Kind.String).F(10, Kind.Bytes).F(11, Kind.PackedVarint);
        ScopeProfiles.M(1, Scope).M(2, Profile).F(3, Kind.String);
        ResourceProfiles.M(1, Resource).M(2, ScopeProfiles).F(3, Kind.String);

        Schemas =
        [
            new SignalSchema(ResourceSpans, ScopeSpans, Span, false),
            new SignalSchema(ResourceMetrics, ScopeMetrics, Metric, true),
            new SignalSchema(ResourceLogs, ScopeLogs, LogRecord, false),
            new SignalSchema(ResourceProfiles, ScopeProfiles, Profile, false),
        ];
    }

    // ---- validation ----

    private static bool Fail(ref string? err, string msg, uint field, string what)
    {
        err = $"invalid {msg} (field {field}): {what}";
        return false;
    }

    private static bool Validate(Msg m, ReadOnlySpan<byte> buf, int depth, ref string? err)
    {
        if (depth > MaxDepth) return Fail(ref err, m.Name, 0, "nesting too deep");
        if (m == KeyValue && depth < MaxDepth && IsShortStringAttribute(buf)) return true;
        int pos = 0;
        while (pos < buf.Length)
        {
            if (!Wire.NextField(buf, ref pos, out Field f)) return Fail(ref err, m.Name, f.Number, "malformed protobuf");
            Kind k = m.Lookup(f.Number, out Msg? sub);
            if (k != Kind.None && !CheckField(m, k, sub, buf, f, depth, ref err)) return false;
        }
        return true;
    }

    // KeyValue { key: string, value: AnyValue { string_value: string } }.
    // All tags and lengths here are single ASCII bytes, so they also delimit
    // the two UTF-8 strings in a single validity check. For other encodings
    // (including extra fields), use the general validator and its diagnostics.
    private static bool IsShortStringAttribute(ReadOnlySpan<byte> buf)
    {
        if (buf.Length is < 6 or >= 128 || buf[0] != 0x0a) return false;
        int value = 2 + buf[1];
        return value <= buf.Length - 4 &&
            buf[value] == 0x12 && buf[value + 1] == buf.Length - value - 2 &&
            buf[value + 2] == 0x0a && buf[value + 3] == buf.Length - value - 4 &&
            System.Text.Unicode.Utf8.IsValid(buf);
    }

    private static bool CheckField(Msg owner, Kind kind, Msg? sub, ReadOnlySpan<byte> buf, in Field f, int depth,
        ref string? err)
    {
        switch (kind)
        {
            case Kind.Varint:
                return f.WireType == Wire.Varint || Fail(ref err, owner.Name, f.Number, "expected varint");
            case Kind.I64:
                return f.WireType == Wire.I64 || Fail(ref err, owner.Name, f.Number, "expected 64-bit value");
            case Kind.I32:
                return f.WireType == Wire.I32 || Fail(ref err, owner.Name, f.Number, "expected 32-bit value");
            case Kind.String:
                if (f.WireType != Wire.Len) return Fail(ref err, owner.Name, f.Number, "expected string");
                return System.Text.Unicode.Utf8.IsValid(buf.Slice(f.Data, f.PayloadSize)) || Fail(ref err, owner.Name, f.Number, "invalid UTF-8");
            case Kind.Bytes:
                return f.WireType == Wire.Len || Fail(ref err, owner.Name, f.Number, "expected length-delimited value");
            case Kind.Id16:
                if (f.WireType != Wire.Len) return Fail(ref err, owner.Name, f.Number, "expected bytes");
                return f.Value is 0 or 16 || Fail(ref err, owner.Name, f.Number, "trace id must be 16 bytes");
            case Kind.Id8:
                if (f.WireType != Wire.Len) return Fail(ref err, owner.Name, f.Number, "expected bytes");
                return f.Value is 0 or 8 || Fail(ref err, owner.Name, f.Number, "span id must be 8 bytes");
            case Kind.Message:
                if (f.WireType != Wire.Len) return Fail(ref err, owner.Name, f.Number, "expected message");
                return Validate(sub!, buf.Slice(f.Data, f.PayloadSize), depth + 1, ref err);
            case Kind.PackedI64:
                if (f.WireType == Wire.I64) return true;
                if (f.WireType != Wire.Len || f.Value % 8 != 0)
                    return Fail(ref err, owner.Name, f.Number, "bad packed 64-bit array");
                return true;
            case Kind.PackedVarint:
                if (f.WireType == Wire.Varint) return true;
                if (f.WireType != Wire.Len) return Fail(ref err, owner.Name, f.Number, "bad packed varint array");
                ReadOnlySpan<byte> packed = buf.Slice(f.Data, f.PayloadSize);
                for (int p = 0; p < packed.Length;)
                    if (!Wire.ReadVarint(packed, ref p, out _))
                        return Fail(ref err, owner.Name, f.Number, "bad packed varint array");
                return true;
        }
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool IsMetricData(uint n) => n is 5 or 7 or 9 or 10 or 11;

    /// <summary>Data points in one validated Metric (last oneof member wins).</summary>
    private static long MetricPoints(ReadOnlySpan<byte> m)
    {
        int pos = 0, dataStart = -1, dataLen = 0;
        while (pos < m.Length && Wire.NextField(m, ref pos, out Field f))
            if (IsMetricData(f.Number) && f.WireType == Wire.Len)
            {
                dataStart = f.Data;
                dataLen = f.PayloadSize;
            }
        if (dataStart < 0) return 0;
        ReadOnlySpan<byte> d = m.Slice(dataStart, dataLen);
        long n = 0;
        pos = 0;
        while (pos < d.Length && Wire.NextField(d, ref pos, out Field f))
            if (f.Number == 1 && f.WireType == Wire.Len) n++;
        return n;
    }

    private static long ItemCount(SignalSchema sc, ReadOnlySpan<byte> item)
    {
        if (sc.Metrics) return MetricPoints(item);
        if (sc.Item != Profile) return 1;
        int pos = 0, count = 0;
        while (pos < item.Length && Wire.NextField(item, ref pos, out Field field))
            if (field.Number == 2) count++;
        return count;
    }

    private static long ScopeCount(SignalSchema sc, ReadOnlySpan<byte> scope)
    {
        long n = 0;
        int pos = 0;
        while (pos < scope.Length && Wire.NextField(scope, ref pos, out Field f))
            if (f.Number == 2 && f.WireType == Wire.Len) n += ItemCount(sc, scope.Slice(f.Data, f.PayloadSize));
        return n;
    }

    // Forwarding and routing only copy or select previously validated records.
    // Rebuild batch offsets without walking all nested attributes again.
    internal static bool IndexValidated(Signal s, ReadOnlySpan<byte> data, List<ResourceEntry> resources, out long items)
    {
        resources.Clear();
        items = 0;
        var sc = Schemas[(int)s];
        int pos = 0;
        while (pos < data.Length)
        {
            if (!Wire.NextField(data, ref pos, out var resource)) return false;
            if (resource.Number != 1) continue;
            if (resource.WireType != Wire.Len) return false;
            var entry = data.Slice(resource.Data, resource.PayloadSize);
            int offset = 0;
            long count = 0;
            while (offset < entry.Length)
            {
                if (!Wire.NextField(entry, ref offset, out var scope)) return false;
                if (scope.Number == 2 && scope.WireType == Wire.Len)
                    count += ScopeCount(sc, entry.Slice(scope.Data, scope.PayloadSize));
            }
            resources.Add(new ResourceEntry(resource.Begin, resource.Size, count));
            items += count;
        }
        return true;
    }

    private static bool WalkScope(SignalSchema sc, ReadOnlySpan<byte> buf, ref long items, ref string? err)
    {
        int pos = 0;
        while (pos < buf.Length)
        {
            if (!Wire.NextField(buf, ref pos, out Field f)) return Fail(ref err, sc.Scope.Name, f.Number, "malformed protobuf");
            if (f.Number == 2)
            {
                if (f.WireType != Wire.Len) return Fail(ref err, sc.Scope.Name, 2, "expected message");
                ReadOnlySpan<byte> item = buf.Slice(f.Data, f.PayloadSize);
                if (!Validate(sc.Item, item, 3, ref err)) return false;
                items += ItemCount(sc, item);
            }
            else
            {
                Kind k = sc.Scope.Lookup(f.Number, out Msg? sub);
                if (k != Kind.None && !CheckField(sc.Scope, k, sub, buf, f, 2, ref err)) return false;
            }
        }
        return true;
    }

    private static bool WalkResource(SignalSchema sc, ReadOnlySpan<byte> buf, ref long items, ref string? err)
    {
        int pos = 0;
        while (pos < buf.Length)
        {
            if (!Wire.NextField(buf, ref pos, out Field f)) return Fail(ref err, sc.Resource.Name, f.Number, "malformed protobuf");
            if (f.Number == 2)
            {
                if (f.WireType != Wire.Len) return Fail(ref err, sc.Resource.Name, 2, "expected message");
                if (!WalkScope(sc, buf.Slice(f.Data, f.PayloadSize), ref items, ref err)) return false;
            }
            else
            {
                Kind k = sc.Resource.Lookup(f.Number, out Msg? sub);
                if (k != Kind.None && !CheckField(sc.Resource, k, sub, buf, f, 1, ref err)) return false;
            }
        }
        return true;
    }

    /// <summary>
    /// Validates an Export*ServiceRequest against the OTLP schema at every level, without allocating,
    /// and records its resource entries and item count (spans, metric data points, log records).
    /// </summary>
    public static bool ParseRequest(Signal s, ReadOnlySpan<byte> data, List<ResourceEntry> resources, out long items,
        out string? error)
    {
        resources.Clear();
        items = 0;
        error = null;
        SignalSchema sc = Schemas[(int)s];
        int pos = 0;
        while (pos < data.Length)
        {
            if (!Wire.NextField(data, ref pos, out Field f)) return Fail(ref error, "export request", f.Number, "malformed protobuf");
            if (s == Signal.Profiles && f.Number == 2)
            {
                if (f.WireType != Wire.Len) return Fail(ref error, "dictionary", 2, "expected message");
                if (!Validate(PDictionary, data.Slice(f.Data, f.PayloadSize), 1, ref error)) return false;
            }
            if (f.Number != 1) continue; // unknown top-level field
            if (f.WireType != Wire.Len) return Fail(ref error, "export request", 1, "expected message");
            long n = 0;
            if (!WalkResource(sc, data.Slice(f.Data, f.PayloadSize), ref n, ref error)) return false;
            resources.Add(new ResourceEntry(f.Begin, f.Size, n));
            items += n;
        }
        return true;
    }

    // ---- splitting ----

    private static void PutRaw(ProtoWriter w, ReadOnlySpan<byte> buf, in Field f) => w.Write(buf.Slice(f.Begin, f.Size));

    private static void SplitMetric(ReadOnlySpan<byte> m, long take, ProtoWriter head, ProtoWriter tail)
    {
        int pos = 0, chosen = -1;
        while (pos < m.Length && Wire.NextField(m, ref pos, out Field f))
            if (IsMetricData(f.Number) && f.WireType == Wire.Len) chosen = f.Begin;
        pos = 0;
        while (pos < m.Length && Wire.NextField(m, ref pos, out Field f))
        {
            if (!(IsMetricData(f.Number) && f.WireType == Wire.Len))
            {
                PutRaw(head, m, f);
                PutRaw(tail, m, f);
                continue;
            }
            if (f.Begin != chosen) continue; // superseded oneof member
            var hd = new ProtoWriter();
            var tl = new ProtoWriter();
            ReadOnlySpan<byte> d = m.Slice(f.Data, f.PayloadSize);
            long n = 0;
            int q = 0;
            while (q < d.Length && Wire.NextField(d, ref q, out Field g))
            {
                if (g.Number == 1 && g.WireType == Wire.Len)
                {
                    PutRaw(n < take ? hd : tl, d, g);
                    n++;
                }
                else
                {
                    PutRaw(hd, d, g);
                    PutRaw(tl, d, g);
                }
            }
            head.Message(f.Number, hd);
            tail.Message(f.Number, tl);
        }
    }

    private static void SplitScope(SignalSchema sc, ReadOnlySpan<byte> p, long take, ProtoWriter head, ProtoWriter tail)
    {
        int pos = 0;
        while (pos < p.Length && Wire.NextField(p, ref pos, out Field f))
        {
            if (f.Number != 2 || f.WireType != Wire.Len)
            {
                PutRaw(head, p, f);
                PutRaw(tail, p, f);
                continue;
            }
            ReadOnlySpan<byte> item = p.Slice(f.Data, f.PayloadSize);
            long c = ItemCount(sc, item);
            if (take == 0) PutRaw(tail, p, f);
            else if (c <= take)
            {
                PutRaw(head, p, f);
                take -= c;
            }
            else
            {
                var h = new ProtoWriter();
                var t = new ProtoWriter();
                SplitMetric(item, take, h, t);
                head.Message(2, h);
                tail.Message(2, t);
                take = 0;
            }
        }
    }

    private static void SplitResourcePayload(SignalSchema sc, ReadOnlySpan<byte> p, long take, ProtoWriter head,
        ProtoWriter tail)
    {
        int pos = 0;
        while (pos < p.Length && Wire.NextField(p, ref pos, out Field f))
        {
            if (f.Number != 2 || f.WireType != Wire.Len)
            {
                PutRaw(head, p, f);
                PutRaw(tail, p, f);
                continue;
            }
            ReadOnlySpan<byte> scope = p.Slice(f.Data, f.PayloadSize);
            long c = ScopeCount(sc, scope);
            if (take == 0) PutRaw(tail, p, f);
            else if (c <= take)
            {
                PutRaw(head, p, f);
                take -= c;
            }
            else
            {
                var h = new ProtoWriter();
                var t = new ProtoWriter();
                SplitScope(sc, scope, take, h, t);
                head.Message(2, h);
                tail.Message(2, t);
                take = 0;
            }
        }
    }

    /// <summary>
    /// Splits one validated resource entry (full field bytes) so <paramref name="head"/> gets its first
    /// <paramref name="take"/> items and <paramref name="tail"/> the rest. Requires 0 &lt; take &lt; items.
    /// </summary>
    public static void SplitResource(Signal s, ReadOnlySpan<byte> field, long take, ProtoWriter head, ProtoWriter tail)
    {
        int pos = 0;
        if (!Wire.NextField(field, ref pos, out Field f)) return;
        var h = new ProtoWriter(field.Length / 2 + 64);
        var t = new ProtoWriter(field.Length / 2 + 64);
        SplitResourcePayload(Schemas[(int)s], field.Slice(f.Data, f.PayloadSize), take, h, t);
        head.Message(1, h);
        tail.Message(1, t);
    }

    /// <summary>Every item (span, log record, metric data point) of a validated request, in order.</summary>
    public static List<byte[]> Items(Signal s, ReadOnlySpan<byte> data)
    {
        var items = new List<byte[]>();
        bool metrics = s == Signal.Metrics;
        int p = 0;
        while (p < data.Length && Wire.NextField(data, ref p, out Field rf))
        {
            if (rf.Number != 1) continue;
            ReadOnlySpan<byte> r = data.Slice(rf.Data, rf.PayloadSize);
            int q = 0;
            while (q < r.Length && Wire.NextField(r, ref q, out Field sf))
            {
                if (sf.Number != 2) continue;
                ReadOnlySpan<byte> sc = r.Slice(sf.Data, sf.PayloadSize);
                int i = 0;
                while (i < sc.Length && Wire.NextField(sc, ref i, out Field itf))
                {
                    if (itf.Number != 2) continue;
                    ReadOnlySpan<byte> item = sc.Slice(itf.Data, itf.PayloadSize);
                    if (s == Signal.Profiles)
                    {
                        int offset = 0;
                        while (offset < item.Length && Wire.NextField(item, ref offset, out Field f))
                            if (f.Number == 2) items.Add(item.Slice(f.Data, f.PayloadSize).ToArray());
                        continue;
                    }
                    if (!metrics)
                    {
                        items.Add(item.ToArray());
                        continue;
                    }
                    int m = 0, ds = -1, dl = 0;
                    while (m < item.Length && Wire.NextField(item, ref m, out Field df))
                        if (IsMetricData(df.Number) && df.WireType == Wire.Len)
                        {
                            ds = df.Data;
                            dl = df.PayloadSize;
                        }
                    if (ds < 0) continue;
                    ReadOnlySpan<byte> d = item.Slice(ds, dl);
                    int k = 0;
                    while (k < d.Length && Wire.NextField(d, ref k, out Field pf))
                        if (pf.Number == 1 && pf.WireType == Wire.Len) items.Add(d.Slice(pf.Data, pf.PayloadSize).ToArray());
                }
            }
        }
        return items;
    }

    // ---- debug exporter rendering ----

    private static string Hex(ReadOnlySpan<byte> b) => Convert.ToHexStringLower(b);

    private static string Text(ReadOnlySpan<byte> b) => System.Text.Encoding.UTF8.GetString(b);

    private static void RenderAny(ReadOnlySpan<byte> p, System.Text.StringBuilder sb, int depth)
    {
        if (depth > 8)
        {
            sb.Append("...");
            return;
        }
        int pos = 0;
        while (pos < p.Length && Wire.NextField(p, ref pos, out Field f))
        {
            ReadOnlySpan<byte> v = p.Slice(f.Data, f.End - f.Data);
            switch (f.Number)
            {
                case 1: sb.Append('"').Append(Text(v)).Append('"'); break;
                case 2: sb.Append(f.Value != 0 ? "true" : "false"); break;
                case 3: sb.Append((long)f.Value); break;
                case 4: sb.Append(BitConverter.UInt64BitsToDouble(System.Buffers.Binary.BinaryPrimitives.ReadUInt64LittleEndian(v))); break;
                case 5:
                {
                    sb.Append('[');
                    int q = 0;
                    bool first = true;
                    while (q < v.Length && Wire.NextField(v, ref q, out Field g))
                        if (g.Number == 1)
                        {
                            if (!first) sb.Append(',');
                            first = false;
                            RenderAny(v.Slice(g.Data, g.End - g.Data), sb, depth + 1);
                        }
                    sb.Append(']');
                    break;
                }
                case 6: sb.Append('{'); RenderKvs(v, 1, sb, depth + 1); sb.Append('}'); break;
                case 7: sb.Append("0x").Append(Hex(v[..Math.Min(v.Length, 32)])); break;
            }
        }
    }

    private static void RenderKvs(ReadOnlySpan<byte> p, uint field, System.Text.StringBuilder sb, int depth)
    {
        int pos = 0;
        bool first = true;
        while (pos < p.Length && Wire.NextField(p, ref pos, out Field f))
        {
            if (f.Number != field || f.WireType != Wire.Len) continue;
            if (!first) sb.Append(' ');
            first = false;
            ReadOnlySpan<byte> kv = p.Slice(f.Data, f.End - f.Data);
            int q = 0;
            while (q < kv.Length && Wire.NextField(kv, ref q, out Field g))
            {
                if (g.Number == 1 && g.WireType == Wire.Len) sb.Append(Text(kv.Slice(g.Data, g.End - g.Data))).Append('=');
                else if (g.Number == 2 && g.WireType == Wire.Len) RenderAny(kv.Slice(g.Data, g.End - g.Data), sb, depth + 1);
            }
        }
    }

    /// <summary>Human-readable rendering for the debug exporter: 0 summary, 1 a line per item, 2 ids and attributes.</summary>
    public static string Describe(Signal s, ReadOnlySpan<byte> data, int verbosity)
    {
        long resources = 0, items = 0;
        var lines = new System.Text.StringBuilder();
        string[] itemNames = ["spans", "data points", "log records", "samples"];
        int p = 0;
        while (p < data.Length && Wire.NextField(data, ref p, out Field rf))
        {
            if (rf.Number != 1) continue;
            resources++;
            ReadOnlySpan<byte> r = data.Slice(rf.Data, rf.End - rf.Data);
            int q = 0;
            while (q < r.Length && Wire.NextField(r, ref q, out Field sf))
            {
                if (sf.Number != 2) continue;
                ReadOnlySpan<byte> sc = r.Slice(sf.Data, sf.End - sf.Data);
                int i = 0;
                while (i < sc.Length && Wire.NextField(sc, ref i, out Field itf))
                {
                    if (itf.Number != 2 || itf.WireType != Wire.Len) continue;
                    ReadOnlySpan<byte> item = sc.Slice(itf.Data, itf.End - itf.Data);
                    long count = ItemCount(Schemas[(int)s], item);
                    items += count;
                    if (verbosity < 1) continue;
                    var name = new System.Text.StringBuilder();
                    var attrs = new System.Text.StringBuilder();
                    string extra = "";
                    int m = 0;
                    while (m < item.Length && Wire.NextField(item, ref m, out Field f))
                    {
                        ReadOnlySpan<byte> v = item.Slice(f.Data, f.End - f.Data);
                        if (s == Signal.Traces)
                        {
                            if (f.Number == 5) name.Append(Text(v));
                            else if (verbosity >= 2 && f.Number == 1) extra += " trace_id=" + Hex(v);
                            else if (verbosity >= 2 && f.Number == 2) extra += " span_id=" + Hex(v);
                            else if (verbosity >= 2 && f.Number == 9) RenderKvs(item.Slice(f.Begin, f.End - f.Begin), 9, attrs, 0);
                        }
                        else if (s == Signal.Logs)
                        {
                            if (f.Number == 5 && f.WireType == Wire.Len) RenderAny(v, name, 0);
                            else if (f.Number == 3) extra = " severity=" + Text(v) + extra;
                            else if (verbosity >= 2 && f.Number == 6) RenderKvs(item.Slice(f.Begin, f.End - f.Begin), 6, attrs, 0);
                        }
                        else if (f.Number == 1) name.Append(Text(v));
                    }
                    lines.Append("\n  ");
                    if (s == Signal.Traces) lines.Append("span \"").Append(name).Append('"').Append(extra);
                    else if (s == Signal.Logs) lines.Append("log").Append(extra).Append(" body=").Append(name);
                    else lines.Append("metric \"").Append(name).Append("\" points=").Append(count);
                    if (attrs.Length > 0) lines.Append(" {").Append(attrs).Append('}');
                }
            }
        }
        return $"{Name(s)}: {resources} resources, {items} {itemNames[(int)s]}{lines}";
    }

    /// <summary>google.rpc.Status, the OTLP/HTTP error response body.</summary>
    public static byte[] EncodeStatus(int grpcCode, string message)
    {
        var w = new ProtoWriter(64 + message.Length * 3);
        if (grpcCode != 0) w.UInt(1, (ulong)grpcCode);
        if (message.Length > 0) w.String(2, message);
        return w.ToArray();
    }
}
