using System.Buffers;
using System.Buffers.Binary;
using System.Globalization;
using System.Text;
using System.Text.Json;

namespace OtelLite.Proto;

/// <summary>
/// OTLP/JSON (the protobuf JSON mapping with OTLP's exceptions: hex trace/span ids, integer enums)
/// transcoded to and from protobuf, so the rest of the collector only handles protobuf. As the Go
/// Collector's pdata: lowerCamelCase or snake_case names; unknown fields skipped; 64-bit integers as
/// numbers or strings; enums as integers or names; "NaN"/"Infinity"; base64 bytes. Output uses
/// lowerCamelCase, 64-bit integers as strings and integer enums.
/// </summary>
public static class OtlpJson
{
    private enum T : byte { String, Bytes, Id, Bool, Int32, Enum, Uint32, Int64, Uint64, Sint32, Fixed32, Fixed64, Sfixed64, Double, Message }

    private const byte Rep = 1, Packed = 2, Presence = 4;
    private const int MaxDepth = 64;

    private sealed class Msg
    {
        private static int s_next;
        public F[] Fields = [];
        public readonly int Id = s_next++; // index for per-type state (length-size guesses)
    }

    private const int MsgTypes = 64;

    private sealed class F(string camel, string? snake, uint num, T type, byte flags = 0, Msg? msg = null, string[]? en = null, int idLen = 0)
    {
        public readonly byte[] Camel = Encoding.UTF8.GetBytes(camel);
        public readonly byte[]? Snake = snake == null ? null : Encoding.UTF8.GetBytes(snake);
        public readonly uint Num = num;
        public readonly T Type = type;
        public readonly byte Flags = flags;
        public readonly Msg? Msg = msg;
        public readonly string[]? Enum = en;
        public readonly int IdLen = idLen;
    }

    private static readonly string[] SpanKind =
        ["SPAN_KIND_UNSPECIFIED", "SPAN_KIND_INTERNAL", "SPAN_KIND_SERVER", "SPAN_KIND_CLIENT", "SPAN_KIND_PRODUCER", "SPAN_KIND_CONSUMER"];
    private static readonly string[] StatusCode = ["STATUS_CODE_UNSET", "STATUS_CODE_OK", "STATUS_CODE_ERROR"];
    private static readonly string[] Temporality =
        ["AGGREGATION_TEMPORALITY_UNSPECIFIED", "AGGREGATION_TEMPORALITY_DELTA", "AGGREGATION_TEMPORALITY_CUMULATIVE"];
    private static readonly string[] Severity = BuildSeverity();

    private static string[] BuildSeverity()
    {
        var s = new List<string> { "SEVERITY_NUMBER_UNSPECIFIED" };
        foreach (string level in new[] { "TRACE", "DEBUG", "INFO", "WARN", "ERROR", "FATAL" })
            for (int i = 1; i <= 4; i++) s.Add(i == 1 ? $"SEVERITY_NUMBER_{level}" : $"SEVERITY_NUMBER_{level}{i}");
        return s.ToArray();
    }

    private static readonly Msg AnyValue = new(), ArrayValue = new(), KeyValueList = new(), KeyValue = new(), EntityRef = new(),
        Resource = new(), Scope = new(), Status = new(), Event = new(), Link = new(), Span = new(), ScopeSpans = new(),
        ResourceSpans = new(), TraceRequest = new(), LogRecord = new(), ScopeLogs = new(), ResourceLogs = new(), LogsRequest = new(),
        Exemplar = new(), NumberDP = new(), HistogramDP = new(), Buckets = new(), ExpHistogramDP = new(), Quantile = new(), SummaryDP = new(),
        Gauge = new(), Sum = new(), Histogram = new(), ExpHistogram = new(), Summary = new(), Metric = new(), ScopeMetrics = new(),
        ResourceMetrics = new(), MetricsRequest = new();

    private static readonly Msg ValueType = new(),
        Sample = new(),
        ProfileMapping = new(),
        ProfileLine = new(),
        ProfileLocation = new(),
        ProfileFunction = new(),
        ProfileLink = new(),
        ProfileStack = new(),
        KeyValueAndUnit = new(),
        ProfilesDictionary = new(),
        Profile = new(),
        ScopeProfiles = new(),
        ResourceProfiles = new(),
        ProfilesRequest = new();

    private static F S(string c, string? s, uint n, T t, byte fl = 0) => new(c, s, n, t, fl);
    private static F M(string c, string? s, uint n, Msg m, byte fl = 0) => new(c, s, n, T.Message, fl, m);
    private static F E(string c, string? s, uint n, string[] en) => new(c, s, n, T.Enum, 0, null, en);
    private static F Id(string c, string? s, uint n, int len) => new(c, s, n, T.Id, 0, null, null, len);

    static OtlpJson()
    {
        AnyValue.Fields = [S("stringValue", "string_value", 1, T.String, Presence), S("boolValue", "bool_value", 2, T.Bool, Presence),
            S("intValue", "int_value", 3, T.Int64, Presence), S("doubleValue", "double_value", 4, T.Double, Presence),
            M("arrayValue", "array_value", 5, ArrayValue, Presence), M("kvlistValue", "kvlist_value", 6, KeyValueList, Presence),
            S("bytesValue", "bytes_value", 7, T.Bytes, Presence), S("stringValueStrindex", "string_value_strindex", 8, T.Int32, Presence)];
        ArrayValue.Fields = [M("values", null, 1, AnyValue, Rep)];
        KeyValueList.Fields = [M("values", null, 1, KeyValue, Rep)];
        KeyValue.Fields = [S("key", null, 1, T.String), M("value", null, 2, AnyValue), S("keyStrindex", "key_strindex", 3, T.Int32)];
        EntityRef.Fields = [S("schemaUrl", "schema_url", 1, T.String), S("type", null, 2, T.String),
            S("idKeys", "id_keys", 3, T.String, Rep), S("descriptionKeys", "description_keys", 4, T.String, Rep)];
        Resource.Fields = [M("attributes", null, 1, KeyValue, Rep), S("droppedAttributesCount", "dropped_attributes_count", 2, T.Uint32),
            M("entityRefs", "entity_refs", 3, EntityRef, Rep)];
        Scope.Fields = [S("name", null, 1, T.String), S("version", null, 2, T.String), M("attributes", null, 3, KeyValue, Rep),
            S("droppedAttributesCount", "dropped_attributes_count", 4, T.Uint32)];

        Status.Fields = [S("message", null, 2, T.String), E("code", null, 3, StatusCode)];
        Event.Fields = [S("timeUnixNano", "time_unix_nano", 1, T.Fixed64), S("name", null, 2, T.String), M("attributes", null, 3, KeyValue, Rep),
            S("droppedAttributesCount", "dropped_attributes_count", 4, T.Uint32)];
        Link.Fields = [Id("traceId", "trace_id", 1, 16), Id("spanId", "span_id", 2, 8), S("traceState", "trace_state", 3, T.String),
            M("attributes", null, 4, KeyValue, Rep), S("droppedAttributesCount", "dropped_attributes_count", 5, T.Uint32),
            S("flags", null, 6, T.Fixed32)];
        Span.Fields = [Id("traceId", "trace_id", 1, 16), Id("spanId", "span_id", 2, 8), S("traceState", "trace_state", 3, T.String),
            Id("parentSpanId", "parent_span_id", 4, 8), S("flags", null, 16, T.Fixed32), S("name", null, 5, T.String),
            E("kind", null, 6, SpanKind), S("startTimeUnixNano", "start_time_unix_nano", 7, T.Fixed64),
            S("endTimeUnixNano", "end_time_unix_nano", 8, T.Fixed64), M("attributes", null, 9, KeyValue, Rep),
            S("droppedAttributesCount", "dropped_attributes_count", 10, T.Uint32), M("events", null, 11, Event, Rep),
            S("droppedEventsCount", "dropped_events_count", 12, T.Uint32), M("links", null, 13, Link, Rep),
            S("droppedLinksCount", "dropped_links_count", 14, T.Uint32), M("status", null, 15, Status)];
        ScopeSpans.Fields = [M("scope", null, 1, Scope), M("spans", null, 2, Span, Rep), S("schemaUrl", "schema_url", 3, T.String)];
        ResourceSpans.Fields = [M("resource", null, 1, Resource), M("scopeSpans", "scope_spans", 2, ScopeSpans, Rep),
            S("schemaUrl", "schema_url", 3, T.String)];
        TraceRequest.Fields = [M("resourceSpans", "resource_spans", 1, ResourceSpans, Rep)];

        LogRecord.Fields = [S("timeUnixNano", "time_unix_nano", 1, T.Fixed64), S("observedTimeUnixNano", "observed_time_unix_nano", 11, T.Fixed64),
            E("severityNumber", "severity_number", 2, Severity), S("severityText", "severity_text", 3, T.String),
            M("body", null, 5, AnyValue), M("attributes", null, 6, KeyValue, Rep),
            S("droppedAttributesCount", "dropped_attributes_count", 7, T.Uint32), S("flags", null, 8, T.Fixed32),
            Id("traceId", "trace_id", 9, 16), Id("spanId", "span_id", 10, 8), S("eventName", "event_name", 12, T.String)];
        ScopeLogs.Fields = [M("scope", null, 1, Scope), M("logRecords", "log_records", 2, LogRecord, Rep), S("schemaUrl", "schema_url", 3, T.String)];
        ResourceLogs.Fields = [M("resource", null, 1, Resource), M("scopeLogs", "scope_logs", 2, ScopeLogs, Rep),
            S("schemaUrl", "schema_url", 3, T.String)];
        LogsRequest.Fields = [M("resourceLogs", "resource_logs", 1, ResourceLogs, Rep)];

        Exemplar.Fields = [M("filteredAttributes", "filtered_attributes", 7, KeyValue, Rep), S("timeUnixNano", "time_unix_nano", 2, T.Fixed64),
            S("asDouble", "as_double", 3, T.Double, Presence), S("asInt", "as_int", 6, T.Sfixed64, Presence),
            Id("spanId", "span_id", 4, 8), Id("traceId", "trace_id", 5, 16)];
        NumberDP.Fields = [M("attributes", null, 7, KeyValue, Rep), S("startTimeUnixNano", "start_time_unix_nano", 2, T.Fixed64),
            S("timeUnixNano", "time_unix_nano", 3, T.Fixed64), S("asDouble", "as_double", 4, T.Double, Presence),
            S("asInt", "as_int", 6, T.Sfixed64, Presence), M("exemplars", null, 5, Exemplar, Rep), S("flags", null, 8, T.Uint32)];
        HistogramDP.Fields = [M("attributes", null, 9, KeyValue, Rep), S("startTimeUnixNano", "start_time_unix_nano", 2, T.Fixed64),
            S("timeUnixNano", "time_unix_nano", 3, T.Fixed64), S("count", null, 4, T.Fixed64), S("sum", null, 5, T.Double, Presence),
            S("bucketCounts", "bucket_counts", 6, T.Fixed64, Rep | Packed), S("explicitBounds", "explicit_bounds", 7, T.Double, Rep | Packed),
            M("exemplars", null, 8, Exemplar, Rep), S("flags", null, 10, T.Uint32), S("min", null, 11, T.Double, Presence),
            S("max", null, 12, T.Double, Presence)];
        Buckets.Fields = [S("offset", null, 1, T.Sint32), S("bucketCounts", "bucket_counts", 2, T.Uint64, Rep | Packed)];
        ExpHistogramDP.Fields = [M("attributes", null, 1, KeyValue, Rep), S("startTimeUnixNano", "start_time_unix_nano", 2, T.Fixed64),
            S("timeUnixNano", "time_unix_nano", 3, T.Fixed64), S("count", null, 4, T.Fixed64), S("sum", null, 5, T.Double, Presence),
            S("scale", null, 6, T.Sint32), S("zeroCount", "zero_count", 7, T.Fixed64), M("positive", null, 8, Buckets),
            M("negative", null, 9, Buckets), S("flags", null, 10, T.Uint32), M("exemplars", null, 11, Exemplar, Rep),
            S("min", null, 12, T.Double, Presence), S("max", null, 13, T.Double, Presence), S("zeroThreshold", "zero_threshold", 14, T.Double)];
        Quantile.Fields = [S("quantile", null, 1, T.Double), S("value", null, 2, T.Double)];
        SummaryDP.Fields = [M("attributes", null, 7, KeyValue, Rep), S("startTimeUnixNano", "start_time_unix_nano", 2, T.Fixed64),
            S("timeUnixNano", "time_unix_nano", 3, T.Fixed64), S("count", null, 4, T.Fixed64), S("sum", null, 5, T.Double),
            M("quantileValues", "quantile_values", 6, Quantile, Rep), S("flags", null, 8, T.Uint32)];
        Gauge.Fields = [M("dataPoints", "data_points", 1, NumberDP, Rep)];
        Sum.Fields = [M("dataPoints", "data_points", 1, NumberDP, Rep), E("aggregationTemporality", "aggregation_temporality", 2, Temporality),
            S("isMonotonic", "is_monotonic", 3, T.Bool)];
        Histogram.Fields = [M("dataPoints", "data_points", 1, HistogramDP, Rep), E("aggregationTemporality", "aggregation_temporality", 2, Temporality)];
        ExpHistogram.Fields = [M("dataPoints", "data_points", 1, ExpHistogramDP, Rep),
            E("aggregationTemporality", "aggregation_temporality", 2, Temporality)];
        Summary.Fields = [M("dataPoints", "data_points", 1, SummaryDP, Rep)];
        Metric.Fields = [S("name", null, 1, T.String), S("description", null, 2, T.String), S("unit", null, 3, T.String),
            M("gauge", null, 5, Gauge, Presence), M("sum", null, 7, Sum, Presence), M("histogram", null, 9, Histogram, Presence),
            M("exponentialHistogram", "exponential_histogram", 10, ExpHistogram, Presence), M("summary", null, 11, Summary, Presence),
            M("metadata", null, 12, KeyValue, Rep)];
        ScopeMetrics.Fields = [M("scope", null, 1, Scope), M("metrics", null, 2, Metric, Rep), S("schemaUrl", "schema_url", 3, T.String)];
        ResourceMetrics.Fields = [M("resource", null, 1, Resource), M("scopeMetrics", "scope_metrics", 2, ScopeMetrics, Rep),
            S("schemaUrl", "schema_url", 3, T.String)];
        MetricsRequest.Fields = [M("resourceMetrics", "resource_metrics", 1, ResourceMetrics, Rep)];
        ValueType.Fields = [S("typeStrindex", "type_strindex", 1, T.Int32), S("unitStrindex", "unit_strindex", 2, T.Int32)];
        Sample.Fields = [S("stackIndex", "stack_index", 1, T.Int32), S("attributeIndices", "attribute_indices", 2, T.Int32, Rep | Packed),
            S("linkIndex", "link_index", 3, T.Int32), S("values", null, 4, T.Int64, Rep | Packed),
            S("timestampsUnixNano", "timestamps_unix_nano", 5, T.Fixed64, Rep | Packed)];
        ProfileMapping.Fields = [S("memoryStart", "memory_start", 1, T.Uint64), S("memoryLimit", "memory_limit", 2, T.Uint64),
            S("fileOffset", "file_offset", 3, T.Uint64), S("filenameStrindex", "filename_strindex", 4, T.Int32),
            S("attributeIndices", "attribute_indices", 5, T.Int32, Rep | Packed)];
        ProfileLine.Fields = [S("functionIndex", "function_index", 1, T.Int32), S("line", null, 2, T.Int64), S("column", null, 3, T.Int64)];
        ProfileLocation.Fields = [S("mappingIndex", "mapping_index", 1, T.Int32), S("address", null, 2, T.Uint64),
            M("lines", null, 3, ProfileLine, Rep), S("attributeIndices", "attribute_indices", 4, T.Int32, Rep | Packed)];
        ProfileFunction.Fields = [S("nameStrindex", "name_strindex", 1, T.Int32), S("systemNameStrindex", "system_name_strindex", 2, T.Int32),
            S("filenameStrindex", "filename_strindex", 3, T.Int32), S("startLine", "start_line", 4, T.Int64)];
        ProfileLink.Fields = [Id("traceId", "trace_id", 1, 16), Id("spanId", "span_id", 2, 8)];
        ProfileStack.Fields = [S("locationIndices", "location_indices", 1, T.Int32, Rep | Packed)];
        KeyValueAndUnit.Fields = [S("keyStrindex", "key_strindex", 1, T.Int32), M("value", null, 2, AnyValue),
            S("unitStrindex", "unit_strindex", 3, T.Int32)];
        ProfilesDictionary.Fields = [M("mappingTable", "mapping_table", 1, ProfileMapping, Rep),
            M("locationTable", "location_table", 2, ProfileLocation, Rep), M("functionTable", "function_table", 3, ProfileFunction, Rep),
            M("linkTable", "link_table", 4, ProfileLink, Rep), S("stringTable", "string_table", 5, T.String, Rep),
            M("attributeTable", "attribute_table", 6, KeyValueAndUnit, Rep), M("stackTable", "stack_table", 7, ProfileStack, Rep)];
        Profile.Fields = [M("sampleType", "sample_type", 1, ValueType), M("samples", null, 2, Sample, Rep),
            S("timeUnixNano", "time_unix_nano", 3, T.Fixed64), S("durationNano", "duration_nano", 4, T.Uint64),
            M("periodType", "period_type", 5, ValueType), S("period", null, 6, T.Int64), Id("profileId", "profile_id", 7, 16),
            S("droppedAttributesCount", "dropped_attributes_count", 8, T.Uint32),
            S("originalPayloadFormat", "original_payload_format", 9, T.String), S("originalPayload", "original_payload", 10, T.Bytes),
            S("attributeIndices", "attribute_indices", 11, T.Int32, Rep | Packed)];
        ScopeProfiles.Fields = [M("scope", null, 1, Scope), M("profiles", null, 2, Profile, Rep), S("schemaUrl", "schema_url", 3, T.String)];
        ResourceProfiles.Fields = [M("resource", null, 1, Resource), M("scopeProfiles", "scope_profiles", 2, ScopeProfiles, Rep),
            S("schemaUrl", "schema_url", 3, T.String)];
        ProfilesRequest.Fields = [M("resourceProfiles", "resource_profiles", 1, ResourceProfiles, Rep),
            M("dictionary", null, 2, ProfilesDictionary)];
    }

    private static Msg RequestMsg(Signal s) => s switch { Signal.Traces => TraceRequest, Signal.Metrics => MetricsRequest, Signal.Profiles => ProfilesRequest, _ => LogsRequest };

    private static int WireOf(T t) => t switch
    {
        T.String or T.Bytes or T.Id or T.Message => Wire.Len,
        T.Fixed32 => Wire.I32,
        T.Fixed64 or T.Sfixed64 or T.Double => Wire.I64,
        _ => Wire.Varint,
    };

    private sealed class Failure(string message) : Exception(message);

    /// <summary>A growable output over pooled arrays.</summary>
    private sealed class Out
    {
        public byte[] Buf;
        public int Len;
        public Out(int capacity) => Buf = ArrayPool<byte>.Shared.Rent(Math.Max(capacity, 256));

        public void Ensure(int n)
        {
            if (Len + n <= Buf.Length) return;
            byte[] nb = ArrayPool<byte>.Shared.Rent((int)Math.Min(Math.Max(Buf.Length * 2L, (long)Len + n), Array.MaxLength));
            Buf.AsSpan(0, Len).CopyTo(nb);
            ArrayPool<byte>.Shared.Return(Buf);
            Buf = nb;
        }

        public void Byte(byte b)
        {
            Ensure(1);
            Buf[Len++] = b;
        }

        public void Write(ReadOnlySpan<byte> s)
        {
            Ensure(s.Length);
            s.CopyTo(Buf.AsSpan(Len));
            Len += s.Length;
        }

        public void Varint(ulong v)
        {
            Ensure(10);
            while (v >= 0x80)
            {
                Buf[Len++] = (byte)(v | 0x80);
                v >>= 7;
            }
            Buf[Len++] = (byte)v;
        }

        public void Tag(uint num, int wire) => Varint(((ulong)num << 3) | (uint)wire);

        public void Le(ulong v, int bytes)
        {
            Ensure(8);
            for (int i = 0; i < bytes; i++) Buf[Len++] = (byte)(v >> (8 * i));
        }

        // A length-delimited section. Its length is only known once it ends, so the placeholder is
        // sized like the previous section of the same type needed, and the contents move only when
        // that guess was wrong.
        public (int At, int Room, int Type) BeginLen(int type, byte[] guesses)
        {
            int room = guesses[type];
            Ensure(room);
            int at = Len;
            Len += room;
            return (at, room, type);
        }

        public void EndLen((int At, int Room, int Type) sec, byte[] guesses)
        {
            int at = sec.At;
            int len = Len - at - sec.Room;
            int vs = 1;
            for (uint v = (uint)len; v >= 0x80; v >>= 7) vs++;
            if (vs != sec.Room)
            {
                if (vs > sec.Room) Ensure(vs - sec.Room);
                Buf.AsSpan(at + sec.Room, len).CopyTo(Buf.AsSpan(at + vs));
                Len += vs - sec.Room;
                guesses[sec.Type] = (byte)vs;
            }
            uint x = (uint)len;
            int p = at;
            while (x >= 0x80)
            {
                Buf[p++] = (byte)(x | 0x80);
                x >>= 7;
            }
            Buf[p] = (byte)x;
        }

        public void Ascii(string s)
        {
            Ensure(s.Length);
            for (int i = 0; i < s.Length; i++) Buf[Len++] = (byte)s[i];
        }

        public void Return()
        {
            if (Buf.Length > 0) ArrayPool<byte>.Shared.Return(Buf);
            Buf = [];
        }
    }

    // ---------------------------------------------------------------------------------------------
    // JSON -> protobuf
    // ---------------------------------------------------------------------------------------------

    /// <summary>An Export*ServiceRequest in JSON -> protobuf, into a pooled buffer (return it to ArrayPool).</summary>
    public static bool TryToProto(Signal s, ReadOnlySpan<byte> json, long maxOut, out byte[] output, out int written, out string? error)
    {
        var o = new Out(json.Length / 2 + 64);
        try
        {
            var r = new Utf8JsonReader(json, new JsonReaderOptions { MaxDepth = 4 * MaxDepth + 16 });
            if (!r.Read() || r.TokenType != JsonTokenType.StartObject) throw new Failure("expected an object");
            var p = new Parser(o, maxOut);
            p.Object(ref r, RequestMsg(s), 0);
            if (r.Read()) throw new Failure("unexpected data after the JSON object");
            (output, written, error) = (o.Buf, o.Len, null);
            return true;
        }
        catch (Exception e) when (e is Failure or JsonException or InvalidOperationException or FormatException)
        {
            o.Return();
            (output, written) = ([], 0);
            string where = e is JsonException je && je.BytePositionInLine is long pos ? $" at offset {pos}" : "";
            error = "invalid OTLP/JSON: " + (e is Failure ? e.Message : (e.Message.Split(". ")[0])) + where;
            return false;
        }
    }

    [ThreadStatic] private static byte[]? t_guesses;

    private sealed class Parser(Out o, long maxOut)
    {
        private byte[] _scratch = new byte[256];
        private readonly byte[] _guess = t_guesses ??= Enumerable.Repeat((byte)1, MsgTypes + 1).ToArray();

        private void SizeOk()
        {
            if (o.Len > maxOut) throw new Failure("decoded request exceeds the size limit");
        }

        // The current string token's unescaped UTF-8.
        private ReadOnlySpan<byte> Str(ref Utf8JsonReader r)
        {
            if (r.TokenType != JsonTokenType.String && r.TokenType != JsonTokenType.PropertyName) throw new Failure("expected a string");
            if (!r.ValueIsEscaped) return r.ValueSpan;
            int max = r.ValueSpan.Length;
            if (_scratch.Length < max) _scratch = new byte[Math.Max(max, _scratch.Length * 2)];
            int n = r.CopyString(_scratch);
            return _scratch.AsSpan(0, n);
        }

        // Producers write fields in schema order, so the field after the previous match is tried first.
        private static F? Lookup(Msg m, ReadOnlySpan<byte> key, ref int hint)
        {
            F[] fs = m.Fields;
            if ((uint)hint < (uint)fs.Length && key.SequenceEqual(fs[hint].Camel)) return fs[hint++];
            for (int i = 0; i < fs.Length; i++)
                if (key.SequenceEqual(fs[i].Camel) || (fs[i].Snake != null && key.SequenceEqual(fs[i].Snake)))
                {
                    hint = i + 1;
                    return fs[i];
                }
            return null;
        }

        // r is on StartObject.
        public void Object(ref Utf8JsonReader r, Msg m, int depth)
        {
            if (depth > MaxDepth) throw new Failure("nesting too deep");
            if (r.TokenType != JsonTokenType.StartObject) throw new Failure("expected an object");
            int hint = 0;
            while (true)
            {
                if (!r.Read()) throw new Failure("unexpected end of input");
                if (r.TokenType == JsonTokenType.EndObject) return;
                F? f = Lookup(m, Str(ref r), ref hint);
                if (!r.Read()) throw new Failure("unexpected end of input");
                if (f == null) r.Skip(); // unknown fields are ignored, as in Go
                else Value(ref r, f, depth);
            }
        }

        private void Value(ref Utf8JsonReader r, F f, int depth)
        {
            if (r.TokenType == JsonTokenType.Null) return;
            if ((f.Flags & Rep) == 0)
            {
                Single(ref r, f, depth, false);
                SizeOk();
                return;
            }
            if (r.TokenType != JsonTokenType.StartArray) throw new Failure("expected an array");
            int before = o.Len;
            (int, int, int) packed = default;
            if ((f.Flags & Packed) != 0)
            {
                o.Tag(f.Num, Wire.Len);
                packed = o.BeginLen(MsgTypes, _guess);
            }
            bool any = false;
            while (true)
            {
                if (!r.Read()) throw new Failure("unexpected end of input");
                if (r.TokenType == JsonTokenType.EndArray) break;
                if (r.TokenType == JsonTokenType.Null) continue;
                any = true;
                if ((f.Flags & Packed) != 0) PackedElement(ref r, f);
                else Single(ref r, f, depth, true);
                SizeOk();
            }
            if ((f.Flags & Packed) != 0)
            {
                if (!any) o.Len = before; // empty: no field at all
                else o.EndLen(packed, _guess);
            }
        }

        private ReadOnlySpan<byte> IntToken(ref Utf8JsonReader r)
        {
            if (r.TokenType == JsonTokenType.String)
            {
                ReadOnlySpan<byte> s = Str(ref r);
                return s.Length > 0 && s[0] == '+' ? s[1..] : s;
            }
            if (r.TokenType != JsonTokenType.Number) throw new Failure("expected an integer");
            ReadOnlySpan<byte> v = r.ValueSpan;
            if (v.IndexOfAny((byte)'.', (byte)'e', (byte)'E') >= 0) throw new Failure("expected an integer");
            return v;
        }

        private long ReadI64(ref Utf8JsonReader r, long lo, long hi)
        {
            if (!long.TryParse(IntToken(ref r), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long v) || v < lo || v > hi)
                throw new Failure("invalid or out-of-range integer");
            return v;
        }

        private ulong ReadU64(ref Utf8JsonReader r, ulong hi)
        {
            if (!ulong.TryParse(IntToken(ref r), NumberStyles.None, CultureInfo.InvariantCulture, out ulong v) || v > hi)
                throw new Failure("invalid or out-of-range unsigned integer");
            return v;
        }

        private double ReadDouble(ref Utf8JsonReader r)
        {
            if (r.TokenType == JsonTokenType.String)
            {
                ReadOnlySpan<byte> s = Str(ref r);
                if (s.SequenceEqual("NaN"u8)) return double.NaN;
                if (s.SequenceEqual("Infinity"u8)) return double.PositiveInfinity;
                if (s.SequenceEqual("-Infinity"u8)) return double.NegativeInfinity;
                if (s.Length > 0 && double.TryParse(s, NumberStyles.Float, CultureInfo.InvariantCulture, out double ds)) return ds;
                throw new Failure("invalid number");
            }
            if (r.TokenType != JsonTokenType.Number) throw new Failure("expected a number");
            if (r.TryGetDouble(out double d)) return d;
            // out of double range: +-infinity (or 0 for underflow), as strtod does
            return double.Parse(r.ValueSpan, NumberStyles.Float, CultureInfo.InvariantCulture);
        }

        private long ReadEnum(ref Utf8JsonReader r, string[] names)
        {
            if (r.TokenType == JsonTokenType.String)
            {
                ReadOnlySpan<byte> s = Str(ref r);
                for (int i = 0; i < names.Length; i++)
                    if (Encoding.ASCII.GetByteCount(names[i]) == s.Length && System.Text.Ascii.Equals(s, names[i])) return i;
                throw new Failure("unknown enum value");
            }
            return ReadI64(ref r, int.MinValue, int.MaxValue);
        }

        private void PackedElement(ref Utf8JsonReader r, F f)
        {
            switch (f.Type)
            {
                case T.Fixed64: o.Le(ReadU64(ref r, ulong.MaxValue), 8); break;
                case T.Double: o.Le(BitConverter.DoubleToUInt64Bits(ReadDouble(ref r)), 8); break;
                case T.Uint64: o.Varint(ReadU64(ref r, ulong.MaxValue)); break;
                case T.Int32: o.Varint((ulong)ReadI64(ref r, int.MinValue, int.MaxValue)); break;
                case T.Int64: o.Varint((ulong)ReadI64(ref r, long.MinValue, long.MaxValue)); break;
                default: throw new Failure("unsupported packed field");
            }
        }

        // Proto3 leaves zero values out unless the field tracks presence (oneof / optional) or this is
        // an element of a repeated field.
        private void Single(ref Utf8JsonReader r, F f, int depth, bool keepZero)
        {
            keepZero |= (f.Flags & Presence) != 0;
            switch (f.Type)
            {
                case T.Message:
                {
                    o.Tag(f.Num, Wire.Len);
                    var sec = o.BeginLen(f.Msg!.Id, _guess);
                    Object(ref r, f.Msg!, depth + 1);
                    o.EndLen(sec, _guess);
                    return;
                }
                case T.String:
                {
                    ReadOnlySpan<byte> s = Str(ref r);
                    if (s.IsEmpty && !keepZero) return;
                    o.Tag(f.Num, Wire.Len);
                    o.Varint((ulong)s.Length);
                    o.Write(s);
                    return;
                }
                case T.Bytes:
                {
                    byte[] b = Base64Decode(Str(ref r));
                    if (b.Length == 0 && !keepZero) return;
                    o.Tag(f.Num, Wire.Len);
                    o.Varint((ulong)b.Length);
                    o.Write(b);
                    return;
                }
                case T.Id:
                {
                    ReadOnlySpan<byte> s = Str(ref r);
                    if (s.IsEmpty) return; // absent
                    if (s.Length != 2 * f.IdLen) throw new Failure(f.IdLen == 16 ? "trace id must be 32 hex digits" : "span id must be 16 hex digits");
                    Span<byte> id = stackalloc byte[16];
                    for (int i = 0; i < f.IdLen; i++)
                    {
                        int hi = Hex(s[2 * i]), lo = Hex(s[2 * i + 1]);
                        if (hi < 0 || lo < 0) throw new Failure("invalid hex in an id");
                        id[i] = (byte)(hi << 4 | lo);
                    }
                    o.Tag(f.Num, Wire.Len);
                    o.Varint((ulong)f.IdLen);
                    o.Write(id[..f.IdLen]);
                    return;
                }
                case T.Bool:
                {
                    bool b = r.TokenType switch
                    {
                        JsonTokenType.True => true,
                        JsonTokenType.False => false,
                        _ => throw new Failure("expected true or false"),
                    };
                    if (!b && !keepZero) return;
                    o.Tag(f.Num, Wire.Varint);
                    o.Varint(b ? 1u : 0u);
                    return;
                }
                case T.Int32 or T.Enum:
                {
                    long v = f.Type == T.Enum ? ReadEnum(ref r, f.Enum!) : ReadI64(ref r, int.MinValue, int.MaxValue);
                    if (v == 0 && !keepZero) return;
                    o.Tag(f.Num, Wire.Varint);
                    o.Varint((ulong)v); // negative int32: sign-extended, as protobuf does
                    return;
                }
                case T.Sint32:
                {
                    int v = (int)ReadI64(ref r, int.MinValue, int.MaxValue);
                    if (v == 0 && !keepZero) return;
                    o.Tag(f.Num, Wire.Varint);
                    o.Varint((uint)((v << 1) ^ (v >> 31)));
                    return;
                }
                case T.Uint32 or T.Fixed32:
                {
                    ulong v = ReadU64(ref r, uint.MaxValue);
                    if (v == 0 && !keepZero) return;
                    if (f.Type == T.Uint32)
                    {
                        o.Tag(f.Num, Wire.Varint);
                        o.Varint(v);
                    }
                    else
                    {
                        o.Tag(f.Num, Wire.I32);
                        o.Le(v, 4);
                    }
                    return;
                }
                case T.Int64 or T.Sfixed64:
                {
                    long v = ReadI64(ref r, long.MinValue, long.MaxValue);
                    if (v == 0 && !keepZero) return;
                    if (f.Type == T.Int64)
                    {
                        o.Tag(f.Num, Wire.Varint);
                        o.Varint((ulong)v);
                    }
                    else
                    {
                        o.Tag(f.Num, Wire.I64);
                        o.Le((ulong)v, 8);
                    }
                    return;
                }
                case T.Uint64 or T.Fixed64:
                {
                    ulong v = ReadU64(ref r, ulong.MaxValue);
                    if (v == 0 && !keepZero) return;
                    if (f.Type == T.Uint64)
                    {
                        o.Tag(f.Num, Wire.Varint);
                        o.Varint(v);
                    }
                    else
                    {
                        o.Tag(f.Num, Wire.I64);
                        o.Le(v, 8);
                    }
                    return;
                }
                case T.Double:
                {
                    ulong bits = BitConverter.DoubleToUInt64Bits(ReadDouble(ref r));
                    if (bits == 0 && !keepZero) return; // +0.0 only; -0.0 is kept
                    o.Tag(f.Num, Wire.I64);
                    o.Le(bits, 8);
                    return;
                }
            }
            throw new Failure("unsupported field type");
        }

        private static int Hex(byte c) => c switch
        {
            >= (byte)'0' and <= (byte)'9' => c - '0',
            >= (byte)'a' and <= (byte)'f' => c - 'a' + 10,
            >= (byte)'A' and <= (byte)'F' => c - 'A' + 10,
            _ => -1,
        };

        // Base64, standard or URL-safe alphabet, padding optional.
        private static byte[] Base64Decode(ReadOnlySpan<byte> s)
        {
            while (s.Length > 0 && s[^1] == '=') s = s[..^1];
            if (s.Length % 4 == 1) throw new Failure("invalid base64");
            var outp = new byte[s.Length * 3 / 4];
            int n = 0, bits = 0;
            uint acc = 0;
            foreach (byte ch in s)
            {
                int v = ch switch
                {
                    >= (byte)'A' and <= (byte)'Z' => ch - 'A',
                    >= (byte)'a' and <= (byte)'z' => ch - 'a' + 26,
                    >= (byte)'0' and <= (byte)'9' => ch - '0' + 52,
                    (byte)'+' or (byte)'-' => 62,
                    (byte)'/' or (byte)'_' => 63,
                    _ => -1,
                };
                if (v < 0) throw new Failure("invalid base64");
                acc = (acc << 6) | (uint)v;
                bits += 6;
                if (bits >= 8)
                {
                    bits -= 8;
                    outp[n++] = (byte)(acc >> bits);
                }
            }
            return n == outp.Length ? outp : outp[..n];
        }
    }

    // ---------------------------------------------------------------------------------------------
    // protobuf -> JSON
    // ---------------------------------------------------------------------------------------------

    /// <summary>A protobuf Export*ServiceRequest (a request or a batch) -> JSON, into a pooled buffer.</summary>
    public static bool TryToJson(Signal s, ReadOnlySpan<byte> pb, out byte[] output, out int written, out string? error)
    {
        var o = new Out(pb.Length * 2 + 64);
        try
        {
            new Encoder(o).Message(RequestMsg(s), pb, 0);
            (output, written, error) = (o.Buf, o.Len, null);
            return true;
        }
        catch (Failure e)
        {
            o.Return();
            (output, written, error) = ([], 0, "cannot encode as JSON: " + e.Message);
            return false;
        }
    }

    private readonly struct Entry(int field, int wire, int data, int len, ulong v)
    {
        public readonly int Field = field, Wire = wire, Data = data, Len = len;
        public readonly ulong V = v;
    }

    [ThreadStatic] private static List<Entry>[]? t_pool;

    private sealed class Encoder(Out o)
    {
        private readonly List<Entry>[] _pool = t_pool ??= Enumerable.Range(0, MaxDepth + 2).Select(_ => new List<Entry>()).ToArray();
        private static readonly byte[] HexDigits = "0123456789abcdef"u8.ToArray();
        private static readonly byte[] B64 = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"u8.ToArray();

        public void Message(Msg m, ReadOnlySpan<byte> p, int depth)
        {
            if (depth > MaxDepth) throw new Failure("nesting too deep");
            List<Entry> es = _pool[depth];
            es.Clear();
            int pos = 0;
            while (pos < p.Length)
            {
                if (!OtelLite.Proto.Wire.NextField(p, ref pos, out Field fld)) throw new Failure("malformed protobuf");
                for (int i = 0; i < m.Fields.Length; i++)
                    if (m.Fields[i].Num == fld.Number)
                    {
                        es.Add(new Entry(i, fld.WireType, fld.Data, fld.WireType == OtelLite.Proto.Wire.Len ? (int)fld.Value : 0, fld.Value));
                        break;
                    } // fields not in the schema are dropped: JSON cannot carry unknown fields
            }
            o.Byte((byte)'{');
            bool first = true;
            for (int fi = 0; fi < m.Fields.Length; fi++)
            {
                F f = m.Fields[fi];
                int last = -1, count = 0;
                for (int k = 0; k < es.Count; k++)
                    if (es[k].Field == fi)
                    {
                        last = k;
                        count++;
                    }
                if (count == 0) continue;
                if (!first) o.Byte((byte)',');
                first = false;
                o.Byte((byte)'"');
                o.Write(f.Camel);
                o.Write("\":"u8);
                if ((f.Flags & Rep) == 0)
                {
                    Value(f, es[last], p, depth); // a repeated singular field: the last one wins
                    continue;
                }
                o.Byte((byte)'[');
                bool f1 = true;
                for (int k = 0; k < es.Count; k++)
                {
                    Entry e = es[k];
                    if (e.Field != fi) continue;
                    if ((f.Flags & Packed) != 0 && e.Wire == OtelLite.Proto.Wire.Len)
                    {
                        PackedValues(f, p.Slice(e.Data, e.Len), ref f1);
                        continue;
                    }
                    if (!f1) o.Byte((byte)',');
                    f1 = false;
                    Value(f, e, p, depth);
                }
                o.Byte((byte)']');
            }
            o.Byte((byte)'}');
        }

        private void Number(long v, bool quoted)
        {
            o.Ensure(24);
            if (quoted) o.Buf[o.Len++] = (byte)'"';
            v.TryFormat(o.Buf.AsSpan(o.Len), out int n, default, CultureInfo.InvariantCulture);
            o.Len += n;
            if (quoted) o.Buf[o.Len++] = (byte)'"';
        }

        private void UNumber(ulong v, bool quoted)
        {
            o.Ensure(24);
            if (quoted) o.Buf[o.Len++] = (byte)'"';
            v.TryFormat(o.Buf.AsSpan(o.Len), out int n, default, CultureInfo.InvariantCulture);
            o.Len += n;
            if (quoted) o.Buf[o.Len++] = (byte)'"';
        }

        private void Dbl(double d)
        {
            if (double.IsNaN(d)) o.Write("\"NaN\""u8);
            else if (double.IsPositiveInfinity(d)) o.Write("\"Infinity\""u8);
            else if (double.IsNegativeInfinity(d)) o.Write("\"-Infinity\""u8);
            else
            {
                o.Ensure(32);
                d.TryFormat(o.Buf.AsSpan(o.Len), out int n, "R", CultureInfo.InvariantCulture);
                o.Len += n;
            }
        }

        // A JSON string; invalid UTF-8 becomes U+FFFD so the output is always valid JSON.
        private void Str(ReadOnlySpan<byte> s)
        {
            o.Ensure(s.Length + 2);
            o.Buf[o.Len++] = (byte)'"';
            int i = 0;
            while (i < s.Length)
            {
                int run = i;
                while (i < s.Length && s[i] >= 0x20 && s[i] < 0x80 && s[i] != '"' && s[i] != '\\') i++;
                if (i > run) o.Write(s[run..i]);
                if (i >= s.Length) break;
                byte c = s[i];
                if (c < 0x80)
                {
                    i++;
                    switch (c)
                    {
                        case (byte)'"': o.Write("\\\""u8); break;
                        case (byte)'\\': o.Write("\\\\"u8); break;
                        case (byte)'\n': o.Write("\\n"u8); break;
                        case (byte)'\r': o.Write("\\r"u8); break;
                        case (byte)'\t': o.Write("\\t"u8); break;
                        case (byte)'\b': o.Write("\\b"u8); break;
                        case (byte)'\f': o.Write("\\f"u8); break;
                        default:
                            o.Write("\\u00"u8);
                            o.Byte(HexDigits[c >> 4]);
                            o.Byte(HexDigits[c & 15]);
                            break;
                    }
                    continue;
                }
                int len = Utf8Len(s[i..]);
                if (len == 0)
                {
                    o.Write("\\ufffd"u8);
                    i++;
                }
                else
                {
                    o.Write(s.Slice(i, len));
                    i += len;
                }
            }
            o.Byte((byte)'"');
        }

        private static int Utf8Len(ReadOnlySpan<byte> p)
        {
            byte c = p[0];
            int n;
            uint cp;
            if (c is >= 0xC2 and <= 0xDF) (n, cp) = (2, c & 0x1Fu);
            else if (c is >= 0xE0 and <= 0xEF) (n, cp) = (3, c & 0x0Fu);
            else if (c is >= 0xF0 and <= 0xF4) (n, cp) = (4, c & 0x07u);
            else return 0;
            if (p.Length < n) return 0;
            for (int i = 1; i < n; i++)
            {
                if ((p[i] & 0xC0) != 0x80) return 0;
                cp = (cp << 6) | (p[i] & 0x3Fu);
            }
            if ((n == 3 && (cp < 0x800 || cp is >= 0xD800 and <= 0xDFFF)) || (n == 4 && cp is < 0x10000 or > 0x10FFFF)) return 0;
            return n;
        }

        private void Base64(ReadOnlySpan<byte> s)
        {
            o.Ensure((s.Length + 2) / 3 * 4 + 2);
            o.Buf[o.Len++] = (byte)'"';
            int i = 0;
            for (; i + 3 <= s.Length; i += 3)
            {
                uint v = (uint)s[i] << 16 | (uint)s[i + 1] << 8 | s[i + 2];
                o.Buf[o.Len++] = B64[v >> 18];
                o.Buf[o.Len++] = B64[(v >> 12) & 63];
                o.Buf[o.Len++] = B64[(v >> 6) & 63];
                o.Buf[o.Len++] = B64[v & 63];
            }
            if (i < s.Length)
            {
                uint v = (uint)s[i] << 16;
                if (i + 1 < s.Length) v |= (uint)s[i + 1] << 8;
                o.Buf[o.Len++] = B64[v >> 18];
                o.Buf[o.Len++] = B64[(v >> 12) & 63];
                o.Buf[o.Len++] = i + 1 < s.Length ? B64[(v >> 6) & 63] : (byte)'=';
                o.Buf[o.Len++] = (byte)'=';
            }
            o.Buf[o.Len++] = (byte)'"';
        }

        private void Value(F f, Entry e, ReadOnlySpan<byte> p, int depth)
        {
            if (e.Wire != WireOf(f.Type)) throw new Failure("unexpected wire type for a known field");
            switch (f.Type)
            {
                case T.Message: Message(f.Msg!, p.Slice(e.Data, e.Len), depth + 1); return;
                case T.String: Str(p.Slice(e.Data, e.Len)); return;
                case T.Bytes: Base64(p.Slice(e.Data, e.Len)); return;
                case T.Id:
                    o.Ensure(e.Len * 2 + 2);
                    o.Buf[o.Len++] = (byte)'"';
                    foreach (byte b in p.Slice(e.Data, e.Len))
                    {
                        o.Buf[o.Len++] = HexDigits[b >> 4];
                        o.Buf[o.Len++] = HexDigits[b & 15];
                    }
                    o.Buf[o.Len++] = (byte)'"';
                    return;
                case T.Bool: o.Write(e.V != 0 ? "true"u8 : "false"u8); return;
                case T.Int32 or T.Enum: Number((int)e.V, false); return;
                case T.Uint32: UNumber((uint)e.V, false); return;
                case T.Int64: Number((long)e.V, true); return;
                case T.Uint64: UNumber(e.V, true); return;
                case T.Sint32:
                {
                    uint z = (uint)e.V;
                    Number((int)((z >> 1) ^ (0u - (z & 1))), false);
                    return;
                }
                case T.Fixed32: UNumber(BinaryPrimitives.ReadUInt32LittleEndian(p[e.Data..]), false); return;
                case T.Fixed64: UNumber(BinaryPrimitives.ReadUInt64LittleEndian(p[e.Data..]), true); return;
                case T.Sfixed64: Number(BinaryPrimitives.ReadInt64LittleEndian(p[e.Data..]), true); return;
                case T.Double: Dbl(BitConverter.UInt64BitsToDouble(BinaryPrimitives.ReadUInt64LittleEndian(p[e.Data..]))); return;
            }
            throw new Failure("unsupported field type");
        }

        private void PackedValues(F f, ReadOnlySpan<byte> p, ref bool first)
        {
            int pos = 0;
            while (pos < p.Length)
            {
                if (!first) o.Byte((byte)',');
                first = false;
                if (f.Type is T.Uint64 or T.Int32 or T.Int64)
                {
                    if (!OtelLite.Proto.Wire.ReadVarint(p, ref pos, out ulong v)) throw new Failure("malformed packed field");
                    if (f.Type == T.Int32) Number((int)v, false);
                    else if (f.Type == T.Int64) Number((long)v, true);
                    else UNumber(v, true);
                    continue;
                }
                if (p.Length - pos < 8) throw new Failure("malformed packed field");
                ulong bits = BinaryPrimitives.ReadUInt64LittleEndian(p[pos..]);
                pos += 8;
                if (f.Type == T.Fixed64) UNumber(bits, true);
                else Dbl(BitConverter.UInt64BitsToDouble(bits));
            }
        }
    }

    /// <summary>{"code":N,"message":"..."}: a google.rpc.Status for JSON error responses.</summary>
    public static byte[] ErrorStatus(int grpcCode, string message)
    {
        var sb = new StringBuilder(32 + message.Length);
        sb.Append("{\"code\":").Append(grpcCode.ToString(CultureInfo.InvariantCulture)).Append(",\"message\":\"");
        foreach (char c in message)
        {
            if (c is '"' or '\\') sb.Append('\\').Append(c);
            else if (c < 0x20) sb.Append("\\u").Append(((int)c).ToString("x4", CultureInfo.InvariantCulture));
            else sb.Append(c);
        }
        return Encoding.UTF8.GetBytes(sb.Append("\"}").ToString());
    }
}
