using System.Diagnostics;
using System.IO.Compression;
using System.Net.Http.Headers;
using System.Net.Sockets;
using System.Text;
using OtelLite.Pipeline;
using OtelLite.Proto;

namespace OtelLite.Tests;

/// <summary>Unit and end-to-end tests. Run: dotnet run -c Release -- [name-filter]</summary>
public static class Tests
{
    private sealed class CheckFailed(string message) : Exception(message);

    private static int s_failures;

    private static void Check(bool cond, string what)
    {
        if (cond) return;
        Interlocked.Increment(ref s_failures);
        Console.Error.WriteLine($"    CHECK failed: {what}");
    }

    private static void Eq<T>(T actual, T expected, string what)
    {
        if (EqualityComparer<T>.Default.Equals(actual, expected)) return;
        Interlocked.Increment(ref s_failures);
        Console.Error.WriteLine($"    CHECK failed: {what}: got {actual}, want {expected}");
    }

    private static void Require(bool cond, string what)
    {
        if (cond) return;
        Interlocked.Increment(ref s_failures);
        throw new CheckFailed(what);
    }

    private static bool Parses(Signal s, byte[] b, out long items, out string? err)
    {
        var r = new List<ResourceEntry>();
        return Otlp.ParseRequest(s, b, r, out items, out err);
    }

    private static bool Parses(Signal s, byte[] b) => Parses(s, b, out _, out _);

    private static bool SameItems(List<byte[]> a, List<byte[]> b) =>
        a.Count == b.Count && a.Zip(b).All(p => p.First.AsSpan().SequenceEqual(p.Second));

    private static byte[] WrapSpan(ProtoWriter span)
    {
        var ss = new ProtoWriter();
        ss.Message(2, span);
        var rs = new ProtoWriter();
        rs.Message(2, ss);
        var req = new ProtoWriter();
        req.Message(1, rs);
        return req.ToArray();
    }

    private static ProtoWriter ValidSpan()
    {
        var sp = new ProtoWriter();
        sp.Bytes(1, new byte[16]);
        sp.Bytes(2, new byte[8]);
        sp.String(5, "op");
        return sp;
    }

    // ---- protobuf + OTLP ------------------------------------------------------------------------

    private static void VarintRoundtripAndBounds()
    {
        foreach (ulong v in new ulong[] { 0, 1, 127, 128, 300, 16383, 16384, (1UL << 35) + 7, ulong.MaxValue })
        {
            var w = new ProtoWriter();
            w.Varint(v);
            int pos = 0;
            Check(Wire.ReadVarint(w.Span, ref pos, out ulong got) && got == v && pos == w.Length, $"varint {v}");
        }
        byte[] eleven = [.. Enumerable.Repeat((byte)0x80, 10), 0];
        int p = 0;
        Check(!Wire.ReadVarint(eleven, ref p, out _), "11-byte varint rejected");
        byte[] overflow = [.. Enumerable.Repeat((byte)0xFF, 9), 0x02];
        p = 0;
        Check(!Wire.ReadVarint(overflow, ref p, out _), "overflowing varint rejected");
    }

    private static void MalformedFieldsRejected()
    {
        foreach (byte[] bad in new byte[][] { [0x0A, 0x05, (byte)'a'], [0x0B], [0x00, 0x01], [0x09, 1, 2, 3], [0x0E] })
        {
            int p = 0;
            Check(!Wire.NextField(bad, ref p, out _), $"rejects {Convert.ToHexString(bad)}");
        }
    }

    private static void StringAttributes()
    {
        static bool Accepts(params byte[] attribute)
        {
            var span = ValidSpan();
            span.Bytes(9, attribute);
            return Parses(Signal.Traces, WrapSpan(span));
        }

        Check(Accepts(10, 0, 18, 2, 10, 0), "empty key and string");
        Check(Accepts(10, 2, 0xc3, 0xa9, 18, 5, 10, 3, 0xed, 0x95, 0x9c), "Unicode key and string");
        Check(!Accepts(10, 1, 0xc3, 18, 3, 10, 1, 65), "UTF-8 ends at the key boundary");
        Check(!Accepts(10, 1, 65, 18, 3, 10, 1, 0xff), "invalid UTF-8 in the string");
        Check(!Accepts(10, 1, 65, 18, 3, 10, 2, 65), "truncated string");
        Check(!Accepts(10, 1, 65, 18, 4, 10, 1, 65), "truncated AnyValue");
        Check(Accepts(18, 3, 10, 1, 65, 10, 0, 24, 1), "reordered fields and key index");
        Check(Accepts(10, 1, 65, 18, 2, 24, 7), "integer attribute");
    }

    private static void CountsAllSignals()
    {
        Check(Parses(Signal.Traces, Gen.Traces(1, 100), out long n, out _) && n == 100, "100 spans");
        Check(Parses(Signal.Traces, Gen.Traces(2, 101, 3, 2), out n, out _) && n == 101, "101 spans over 3x2");
        Check(Parses(Signal.Logs, Gen.Logs(3, 250, 2, 3), out n, out _) && n == 250, "250 logs");
        Check(Parses(Signal.Metrics, Gen.Metrics(4, 333, 2, 2), out n, out _) && n == 333, "333 data points");
        Check(Parses(Signal.Traces, [], out n, out _) && n == 0, "empty request");
        var res = new List<ResourceEntry>();
        byte[] req = Gen.Traces(5, 30, 3, 1);
        Require(Otlp.ParseRequest(Signal.Traces, req, res, out _, out _), "parse");
        Eq(res.Sum(r => r.Size), req.Length, "resource entries tile the request");
    }

    private static void InvalidRequestsRejected()
    {
        byte[] req = Gen.Traces(5, 10);
        Check(!Parses(Signal.Traces, req[..^5]), "truncated");
        var badName = ValidSpan();
        badName.UInt(5, 7);
        Check(!Parses(Signal.Traces, WrapSpan(badName), out _, out string? err) && err!.Contains("Span"), "name as varint");
        var shortId = new ProtoWriter();
        shortId.Bytes(1, new byte[15]);
        Check(!Parses(Signal.Traces, WrapSpan(shortId), out _, out err) && err!.Contains("16 bytes"), "15-byte trace id");
        Check(!Parses(Signal.Traces, [0xFF, 0xFF, 0xFF]), "garbage");
        Check(!Parses(Signal.Logs, [0x08, 0x01]), "resource_logs as varint");

        byte[] Nested(int depth)
        {
            var any = new ProtoWriter();
            any.String(1, "leaf");
            for (int i = 0; i < depth; i++)
            {
                var arr = new ProtoWriter();
                arr.Message(1, any);
                var outer = new ProtoWriter();
                outer.Message(5, arr);
                any = outer;
            }
            var kv = new ProtoWriter();
            kv.String(1, "k");
            kv.Message(2, any);
            var sp = ValidSpan();
            sp.Message(9, kv);
            return WrapSpan(sp);
        }
        Check(Parses(Signal.Traces, Nested(10)), "nesting 10 ok");
        Check(!Parses(Signal.Traces, Nested(200)), "nesting 200 rejected");
    }

    private static void SplitTracesEverywhere()
    {
        byte[] req = Gen.Traces(6, 23, 3, 2);
        var res = new List<ResourceEntry>();
        Require(Otlp.ParseRequest(Signal.Traces, req, res, out _, out _), "parse");
        int splits = 0;
        foreach (ResourceEntry e in res)
        {
            byte[] whole = req.AsSpan(e.Offset, e.Size).ToArray();
            List<byte[]> expect = Otlp.Items(Signal.Traces, whole);
            for (long take = 1; take < e.Items; take++)
            {
                var head = new ProtoWriter();
                var tail = new ProtoWriter();
                Otlp.SplitResource(Signal.Traces, whole, take, head, tail);
                Check(Parses(Signal.Traces, head.ToArray(), out long h, out _) && h == take, $"head {take}");
                Check(Parses(Signal.Traces, tail.ToArray(), out long t, out _) && t == e.Items - take, $"tail {take}");
                var got = Otlp.Items(Signal.Traces, head.ToArray());
                got.AddRange(Otlp.Items(Signal.Traces, tail.ToArray()));
                Check(SameItems(got, expect), $"order preserved at {take}");
                splits++;
            }
        }
        Check(splits > 10, "enough split points");
    }

    private static void SplitMetricsInsideAMetric()
    {
        byte[] req = Gen.Metrics(7, 40);
        List<byte[]> expect = Otlp.Items(Signal.Metrics, req);
        Require(expect.Count == 40, "40 points");
        for (long take = 1; take < 40; take++)
        {
            var head = new ProtoWriter();
            var tail = new ProtoWriter();
            Otlp.SplitResource(Signal.Metrics, req, take, head, tail);
            Check(Parses(Signal.Metrics, head.ToArray(), out long h, out _) && h == take, $"head {take}");
            Check(Parses(Signal.Metrics, tail.ToArray(), out long t, out _) && t == 40 - take, $"tail {take}");
            var got = Otlp.Items(Signal.Metrics, head.ToArray());
            got.AddRange(Otlp.Items(Signal.Metrics, tail.ToArray()));
            Check(SameItems(got, expect), $"order preserved at {take}");
        }
    }

    // ---- batching -------------------------------------------------------------------------------

    private sealed class BatchHarness
    {
        public readonly List<Batch> Out = [];
        public readonly MemoryBudget Budget = new();
        public readonly List<byte[]> Sent = [];
        public readonly Batcher B;

        public BatchHarness(long size, long max, int timeoutMs) =>
            B = new Batcher(Signal.Traces, new BatchOptions { SendBatchSize = size, SendBatchMaxSize = max, Timeout = TimeSpan.FromMilliseconds(timeoutMs) },
                b => Out.Add(b), Budget);

        public void Add(int spans, ulong seed, long now = 0)
        {
            byte[] req = Gen.Traces(seed, spans, 2);
            var res = new List<ResourceEntry>();
            if (!Otlp.ParseRequest(Signal.Traces, req, res, out _, out _)) throw new InvalidOperationException("bad request");
            Sent.AddRange(Otlp.Items(Signal.Traces, req));
            B.Add(req, res, now);
        }

        public List<byte[]> Emitted() => Out.SelectMany(b => Otlp.Items(Signal.Traces, b.Memory.Span)).ToList();
        public long EmittedBytes => Out.Sum(b => (long)b.Length);
    }

    private static void BatchPoolSizes()
    {
        const int mb = 1 << 20;
        byte[] body = new byte[4 * mb + 1];
        foreach (var (length, capacity) in new[] { (1, 4096), (4097, 8192), (mb - 1, mb),
            (mb, mb), (mb + 1, 2 * mb), (4 * mb + 1, 5 * mb) })
        {
            int emitted = 0;
            var batcher = new Batcher(Signal.Traces, new BatchOptions { SendBatchSize = 1 }, batch =>
            {
                Eq(batch.Buffer.Length, capacity, "pooled capacity");
                Eq(batch.Length, length, "payload length");
                Eq(batch.Memory.Span[^1], (byte)42, "last byte copied");
                batch.Release();
                emitted++;
            }, null);
            body[length - 1] = 42;
            for (int i = 0; i < 2; i++)
                batcher.Add(body.AsSpan(0, length), [new ResourceEntry(0, length, 1)], 0);
            Eq(emitted, 2, "initial and repeated batches");
        }
    }

    private static void BatchGrowthAndReuse()
    {
        const int chunk = 80 * 1024;
        var budget = new MemoryBudget();
        int emitted = 0;
        var batcher = new Batcher(Signal.Logs, new BatchOptions { SendBatchSize = 64 * 64 }, batch =>
        {
            Eq(batch.Length, 64 * chunk, "batch byte count");
            Eq(batch.Items, 64 * 64L, "batch record count");
            for (int i = 0; i < 64; i++)
                Eq(batch.Memory.Span[i * chunk], (byte)(i + emitted), "record data after growth");
            batch.Share(1, budget);
            batch.Done();
            emitted++;
        }, budget);
        var payload = new byte[chunk];
        for (int round = 0; round < 3; round++)
        {
            for (int i = 0; i < 64; i++)
            {
                payload[0] = (byte)(i + round);
                batcher.Add(payload, [new ResourceEntry(0, chunk, 64)], 0);
            }
            Eq(budget.Bytes, 0L, "budget after last export");
        }
        Eq(emitted, 3, "all batches emitted");
    }

    private static void BatcherSizeTrigger()
    {
        var h = new BatchHarness(100, 0, 1000);
        for (int i = 0; i < 3; i++) h.Add(30, (ulong)i);
        Eq(h.Out.Count, 0, "nothing before 100");
        h.Add(30, 9);
        Require(h.Out.Count == 1, "one batch");
        Eq(h.Out[0].Items, 120L, "batch items");
        Check(Parses(Signal.Traces, h.Out[0].Memory.ToArray(), out long n, out _) && n == 120, "batch parses");
        Check(SameItems(h.Emitted(), h.Sent), "order preserved");
        Eq(h.Budget.Bytes, h.EmittedBytes, "budget equals emitted bytes");
    }

    private static void BatcherMaxSize()
    {
        var h = new BatchHarness(100, 100, 1000);
        for (int i = 0; i < 7; i++) h.Add(45, (ulong)(i + 10));
        h.B.Flush();
        Eq(string.Join(",", h.Out.Select(b => b.Items)), "100,100,100,15", "batch sizes");
        foreach (Batch b in h.Out) Check(Parses(Signal.Traces, b.Memory.ToArray(), out long n, out _) && n == b.Items, "batch parses");
        Check(SameItems(h.Emitted(), h.Sent), "order preserved");
        Eq(h.Budget.Bytes, h.EmittedBytes, "budget equals emitted bytes");
    }

    private static void BatcherTimeout()
    {
        var h = new BatchHarness(1000, 0, 200);
        long ms = Stopwatch.Frequency / 1000;
        h.Add(10, 1, 0);
        h.B.Tick(100 * ms);
        Eq(h.Out.Count, 0, "not yet");
        h.Add(10, 2, 150 * ms);
        h.B.Tick(250 * ms);
        Require(h.Out.Count == 1, "flushed after timeout");
        Eq(h.Out[0].Items, 20L, "items");
    }

    private static void GzipRoundtripAndLimits()
    {
        byte[] req = Gen.Traces(8, 200);
        byte[] z = Compression.Gzip(req);
        Check(z.Length < req.Length / 2, "compresses");
        Require(Compression.TryInflate(z, z.Length, 64 << 20, out byte[] o, out int n, out _), "inflates");
        Check(o.AsSpan(0, n).SequenceEqual(req), "roundtrip");
        Check(!Compression.TryInflate(z, z.Length, req.Length - 1, out _, out _, out _), "bomb guard");
        byte[] junk = Enumerable.Repeat((byte)0x42, 100).ToArray();
        Check(!Compression.TryInflate(junk, junk.Length, 64 << 20, out _, out _, out _), "junk rejected");
    }

    private static void CodecsRoundTripAndLimits()
    {
        byte[] req = Gen.Traces(42, 300, 2, 2);
        foreach (Codec c in new[] { Codec.Gzip, Codec.Zlib, Codec.Zstd, Codec.Snappy, Codec.SnappyFramed, Codec.Lz4 })
        {
            if (!Codecs.Available(c))
            {
                Console.Error.WriteLine($"    note: {Codecs.Name(c)} library not found; skipped");
                continue;
            }
            Require(Codecs.TryCompress(c, req, 0, out byte[] z, out int zn), $"{Codecs.Name(c)} compresses");
            byte[] zc = z.AsSpan(0, zn).ToArray();
            Check(zn < req.Length, $"{Codecs.Name(c)} is smaller");
            Require(Codecs.TryDecompress(c, zc, 64 << 20, out byte[] o, out int n, out string? err), $"{Codecs.Name(c)} decompresses: {err}");
            Check(o.AsSpan(0, n).SequenceEqual(req), $"{Codecs.Name(c)} round trip");
            Check(!Codecs.TryDecompress(c, zc, req.Length - 1, out _, out _, out err) && err!.Contains("size limit"), $"{Codecs.Name(c)} bomb guard");
            Check(!Codecs.TryDecompress(c, zc.AsMemory(0, zc.Length / 2), 64 << 20, out _, out _, out _), $"{Codecs.Name(c)} truncated");
            Require(Codecs.TryCompress(c, ReadOnlySpan<byte>.Empty, 0, out byte[] e0, out int e0n), $"{Codecs.Name(c)} empty");
            Require(Codecs.TryDecompress(c, e0.AsMemory(0, e0n), 64 << 20, out _, out int e1n, out err), $"{Codecs.Name(c)} empty back: {err}");
            Eq(e1n, 0, $"{Codecs.Name(c)} empty length");
        }
        {
            // gzip with two members back to back decodes both (as Go does); garbage after a member is an error
            byte[] a = Gen.Logs(1, 20), b2 = Gen.Logs(2, 30);
            Codecs.TryCompress(Codec.Gzip, a, 0, out byte[] za, out int zan);
            Codecs.TryCompress(Codec.Gzip, b2, 0, out byte[] zb, out int zbn);
            byte[] two = [.. za.AsSpan(0, zan), .. zb.AsSpan(0, zbn)];
            Require(Codecs.TryDecompress(Codec.Gzip, two, 64 << 20, out byte[] o, out int n, out string? err), $"two gzip members: {err}");
            Check(o.AsSpan(0, n).SequenceEqual([.. a, .. b2]), "both members decoded");
            byte[] junk = [.. za.AsSpan(0, zan), (byte)'x', (byte)'y'];
            Check(!Codecs.TryDecompress(Codec.Gzip, junk, 64 << 20, out _, out _, out _), "garbage after a gzip member");
        }
        if (Codecs.Available(Codec.SnappyFramed))
        {
            byte[] big = Gen.Logs(7, 3000);
            Require(Codecs.TryCompress(Codec.SnappyFramed, big, 0, out byte[] z, out int zn), "framed");
            byte[] zc = z.AsSpan(0, zn).ToArray();
            Require(Codecs.TryDecompress(Codec.Snappy, zc, 64 << 20, out byte[] o, out int n, out _), "HTTP snappy accepts framed");
            Check(o.AsSpan(0, n).SequenceEqual(big), "framed round trip, several chunks");
            zc[14] ^= 0x40;
            Check(!Codecs.TryDecompress(Codec.SnappyFramed, zc, 64 << 20, out _, out _, out string? err) && err!.Contains("checksum"), "CRC-32C catches corruption");
        }
        Eq(Codecs.Crc32C(new byte[32]), 0x8A9136AAu, "CRC-32C of 32 zero bytes (RFC 3720)");
        Eq(Codecs.Crc32C("123456789"u8), 0xE3069283u, "CRC-32C of 123456789");
        Check(Codecs.FromGrpc("snappy", out Codec g) && g == Codec.SnappyFramed, "gRPC snappy is framed");
        Check(Codecs.FromHttp("snappy", out Codec h) && h == Codec.Snappy, "HTTP snappy is the block format");
        Check(!Codecs.FromHttp("br", out _), "unknown encoding");
        Check(!Codecs.FromConfig("lz4", true, out _), "lz4 is not a gRPC codec");
    }

    private static string Utf8(byte[] b, int n) => System.Text.Encoding.UTF8.GetString(b, 0, n);

    private static void JsonRoundTripsEverySignal()
    {
        foreach (Signal s in new[] { Signal.Traces, Signal.Metrics, Signal.Logs })
            foreach (ulong seed in new ulong[] { 1, 2, 3 })
            {
                byte[] req = Gen.Request(s, seed, 40 + (int)seed * 7, (int)seed, 2);
                Require(OtlpJson.TryToJson(s, req, out byte[] j1, out int j1n, out string? err), $"to JSON: {err}");
                Require(OtlpJson.TryToProto(s, j1.AsSpan(0, j1n), 64 << 20, out byte[] p1, out int p1n, out err), $"to proto: {err}");
                Require(OtlpJson.TryToJson(s, p1.AsSpan(0, p1n), out byte[] j2, out int j2n, out err), "to JSON again");
                Check(j1.AsSpan(0, j1n).SequenceEqual(j2.AsSpan(0, j2n)), $"{s} JSON is a fixpoint");
                Require(Otlp.ParseRequest(s, req, new List<ResourceEntry>(), out long a, out _), "original validates");
                Require(Otlp.ParseRequest(s, p1.AsSpan(0, p1n), new List<ResourceEntry>(), out long b, out err), $"transcoded validates: {err}");
                Eq(b, a, $"{s} items");
            }
        byte[] t = Gen.Traces(9, 2);
        Require(OtlpJson.TryToJson(Signal.Traces, t, out byte[] j, out int jn, out _), "spans to JSON");
        string js = Utf8(j, jn);
        Check(js.StartsWith("{\"resourceSpans\":[{\"resource\":{\"attributes\":[{\"key\":", StringComparison.Ordinal), "camelCase layout");
        Check(js.Contains("\"traceId\":\"") && js.Contains("\"startTimeUnixNano\":\""), "hex ids, 64-bit integers as strings");
    }

    private static void JsonAcceptsWhatGoAccepts()
    {
        string text = """
            {"resource_spans": [{"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "caf\u00e9 \ud83d\ude00\n"}}]},
              "scopeSpans": [{"scope": {"name": "lib"}, "spans": [{
                "trace_id": "5B8EFFF798038103D269B633813FC60C", "spanId": "eee19b7ec3c1b174", "parentSpanId": "",
                "name": "GET /", "kind": "SPAN_KIND_SERVER", "start_time_unix_nano": 1544712660000000000,
                "endTimeUnixNano": "1544712661000000000", "flags": 257,
                "attributes": [{"key": "b", "value": {"boolValue": true}}, {"key": "i", "value": {"intValue": "-42"}},
                  {"key": "d", "value": {"doubleValue": "NaN"}}, {"key": "z", "value": {"bytesValue": "AQID"}},
                  {"key": "a", "value": {"arrayValue": {"values": [{"intValue": 1}, {"stringValue": ""}, {"kvlistValue": {"values": []}}]}}},
                  {"key": "n", "value": null}],
                "events": [], "status": {"code": 2, "message": "boom"},
                "someFutureField": {"nested": [1, 2.5e3, "x", true, null, {"k": []}]}}]}]}]}
            """;
        Require(OtlpJson.TryToProto(Signal.Traces, System.Text.Encoding.UTF8.GetBytes(text), 1 << 20, out byte[] pb, out int pn, out string? err), $"parses: {err}");
        Require(Otlp.ParseRequest(Signal.Traces, pb.AsSpan(0, pn), new List<ResourceEntry>(), out long items, out err), $"validates: {err}");
        Eq(items, 1L, "one span");
        Require(OtlpJson.TryToJson(Signal.Traces, pb.AsSpan(0, pn), out byte[] j, out int jn, out _), "back to JSON");
        string o = Utf8(j, jn);
        foreach (string want in new[] { "\"traceId\":\"5b8efff798038103d269b633813fc60c\"", "\"kind\":2", "\"startTimeUnixNano\":\"1544712660000000000\"",
                     "\"flags\":257", "\"boolValue\":true", "\"intValue\":\"-42\"", "\"doubleValue\":\"NaN\"", "\"bytesValue\":\"AQID\"",
                     "{\"stringValue\":\"\"}", "\"kvlistValue\":{}", "\"status\":{\"message\":\"boom\",\"code\":2}", "café 😀\\n" })
            Check(o.Contains(want), $"output has {want}: {o}");
        Check(!o.Contains("parentSpanId") && !o.Contains("someFutureField") && !o.Contains("\"events\""), "absent and unknown fields are left out");
        string m = """
            {"resourceMetrics":[{"scopeMetrics":[{"metrics":[
              {"name":"h","histogram":{"aggregationTemporality":"AGGREGATION_TEMPORALITY_DELTA","dataPoints":[
                {"count":"3","sum":0,"bucketCounts":["1",2,"0"],"explicitBounds":[1.5,"Infinity"],"min":-0.5}]}},
              {"name":"e","exponentialHistogram":{"dataPoints":[{"scale":-3,"positive":{"offset":-2,"bucketCounts":[4,5]}}]}},
              {"name":"g","gauge":{"dataPoints":[{"asInt":"-7"},{"asDouble":0}]}}]}]}]}
            """;
        Require(OtlpJson.TryToProto(Signal.Metrics, System.Text.Encoding.UTF8.GetBytes(m), 1 << 20, out pb, out pn, out err), $"metrics parse: {err}");
        Require(Otlp.ParseRequest(Signal.Metrics, pb.AsSpan(0, pn), new List<ResourceEntry>(), out items, out err), $"metrics validate: {err}");
        Eq(items, 4L, "four data points");
        Require(OtlpJson.TryToJson(Signal.Metrics, pb.AsSpan(0, pn), out j, out jn, out _), "metrics back to JSON");
        string mo = Utf8(j, jn);
        foreach (string want in new[] { "\"aggregationTemporality\":1", "\"bucketCounts\":[\"1\",\"2\",\"0\"]", "\"explicitBounds\":[1.5,\"Infinity\"]",
                     "\"sum\":0", "\"min\":-0.5", "\"scale\":-3", "\"offset\":-2", "\"asInt\":\"-7\"", "\"asDouble\":0" })
            Check(mo.Contains(want), $"metrics output has {want}: {mo}");
    }

    private static void JsonRejectsInvalidInput()
    {
        string ErrorOf(Signal s, string t, long max = 1 << 20) =>
            OtlpJson.TryToProto(s, System.Text.Encoding.UTF8.GetBytes(t), max, out _, out _, out string? e) ? "(ok)" : e!;
        const string Pre = "{\"resourceSpans\":[{\"scopeSpans\":[{\"spans\":[{", Post = "}]}]}]}";
        Check(ErrorOf(Signal.Traces, Pre + "\"traceId\":\"abcd\"" + Post).Contains("32 hex digits"), "trace id length");
        Check(ErrorOf(Signal.Traces, Pre + "\"spanId\":\"zzzzzzzzzzzzzzzz\"" + Post).Contains("invalid hex"), "span id hex");
        Check(ErrorOf(Signal.Traces, Pre + "\"kind\":\"SPAN_KIND_NOPE\"" + Post).Contains("unknown enum"), "enum name");
        Check(ErrorOf(Signal.Traces, Pre + "\"droppedAttributesCount\":-1" + Post).Contains("unsigned"), "negative unsigned");
        Check(ErrorOf(Signal.Traces, Pre + "\"droppedAttributesCount\":4294967296" + Post).Contains("out-of-range"), "uint32 range");
        Check(ErrorOf(Signal.Traces, Pre + "\"startTimeUnixNano\":1.5" + Post).Contains("integer"), "fraction in an integer");
        Check(ErrorOf(Signal.Traces, Pre + "\"name\":5" + Post).Contains("expected a string"), "wrong type");
        Check(ErrorOf(Signal.Traces, Pre + "\"attributes\":{}" + Post).Contains("expected an array"), "object for an array");
        Check(ErrorOf(Signal.Traces, "{\"resourceSpans\":[]") != "(ok)", "truncated");
        Check(ErrorOf(Signal.Traces, "{\"resourceSpans\":[]} x") != "(ok)", "trailing data");
        Check(ErrorOf(Signal.Traces, "[]").Contains("expected an object"), "not an object");
        Check(ErrorOf(Signal.Logs, "{\"resourceLogs\":[{\"scopeLogs\":[{\"logRecords\":[{\"body\":{\"bytesValue\":\"!!\"}}]}]}]}").Contains("base64"), "base64");
        string deep = "{\"resourceLogs\":[{\"scopeLogs\":[{\"logRecords\":[{\"body\":" + string.Concat(Enumerable.Repeat("{\"arrayValue\":{\"values\":[", 80));
        Check(ErrorOf(Signal.Logs, deep).Contains("nesting too deep"), "nesting limit");
        Check(ErrorOf(Signal.Metrics, "{\"resourceMetrics\":[{\"scopeMetrics\":[{\"metrics\":[{\"name\":\"" + new string('x', 5000) + "\"}]}]}]}", 1000)
            .Contains("size limit"), "output size limit");
        Eq(System.Text.Encoding.UTF8.GetString(OtlpJson.ErrorStatus(3, "bad \"x\"\n")), "{\"code\":3,\"message\":\"bad \\\"x\\\"\\u000a\"}", "JSON status");
    }

    private static async Task E2EJsonZstdSnappy()
    {
        if (!Codecs.Available(Codec.Zstd) || !Codecs.Available(Codec.SnappyFramed)) return;
        for (int round = 0; round < 3; round++)
        {
            // round 0: OTLP/HTTP, JSON + zstd out; 1: OTLP/HTTP, protobuf + snappy out; 2: OTLP/gRPC + zstd out
            int rr = round;
            var sink = new TestSink();
            await using var p = await Pipeline.Start(sink, o =>
            {
                o.ExportCompression = rr == 1 ? Codec.Snappy : Codec.Zstd;
                o.ExportJson = rr == 0;
            });
            if (round == 2)
            {
                await p.Col.DisposeAsync();
                p.Col = new Collector(new CollectorOptions
                {
                    Listen = "127.0.0.1:0", GrpcListen = "127.0.0.1:0", Endpoint = $"127.0.0.1:{sink.GrpcPort}", GrpcExport = true,
                    ExportCompression = Codec.Zstd, Shards = 2, Exporters = 2, RetryInitialMs = 20, ShutdownTimeoutMs = 3000,
                    Batch = new BatchOptions { SendBatchSize = 500, SendBatchMaxSize = 1000, Timeout = TimeSpan.FromMilliseconds(50) },
                });
                await p.Col.StartAsync();
            }
            using HttpClient c = p.Client();
            using var g = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{p.Col.GrpcPort}") };
            long sent = 0;
            Codec[] codecs = [Codec.None, Codec.Gzip, Codec.Zstd, Codec.Snappy, Codec.SnappyFramed, Codec.Lz4];
            for (int i = 0; i < 12; i++)
            {
                byte[] body = Gen.Traces((ulong)(round * 100 + i), 50, 2, 1);
                sent += 50;
                if (i % 4 == 3) // gRPC in, zstd or snappy (framed)
                {
                    Codec gc = i % 8 == 3 ? Codec.Zstd : Codec.SnappyFramed;
                    Require(Codecs.TryCompress(gc, body, 0, out byte[] gz, out int gzn), "compress for gRPC");
                    var (st, _) = await GrpcCall(g, Http2.Grpc.ExportPath(Signal.Traces), gz.AsSpan(0, gzn).ToArray(), encoding: Codecs.GrpcName(gc));
                    Eq(st, 0, $"gRPC with {Codecs.Name(gc)}");
                    continue;
                }
                bool json = i % 2 == 0;
                Codec codec = codecs[i % 6];
                byte[] payload = body;
                if (json)
                {
                    Require(OtlpJson.TryToJson(Signal.Traces, body, out byte[] jb, out int jn, out _), "to JSON");
                    payload = jb.AsSpan(0, jn).ToArray();
                }
                Require(Codecs.TryCompress(codec, payload, 0, out byte[] z, out int zn), "compress");
                using var r = await Post(c, "/v1/traces", z.AsSpan(0, zn).ToArray(), json ? "application/json" : "application/x-protobuf",
                    codec == Codec.None ? null : Codecs.HttpName(codec));
                Eq((int)r.StatusCode, 200, $"HTTP {(json ? "JSON" : "protobuf")} with {Codecs.Name(codec)}");
                if (json) Eq(await r.Content.ReadAsStringAsync(), "{}", "JSON success body");
            }
            await p.Col.DisposeAsync();
            Eq(Interlocked.Read(ref sink.Items[0]), sent, $"round {round}: every span delivered");
            Eq(Interlocked.Read(ref sink.Invalid), 0L, $"round {round}: nothing invalid");
            long reqs = Interlocked.Read(ref sink.Ok);
            Check(reqs > 0, "exports happened");
            if (round == 0) Check(sink.Json == reqs && sink.ByCodec[(int)Codec.Zstd] == reqs, "exported JSON + zstd");
            if (round == 1) Check(sink.Json == 0 && sink.ByCodec[(int)Codec.Snappy] == reqs, "exported protobuf + snappy");
            if (round == 2) Check(sink.ByCodec[(int)Codec.Zstd] == reqs, "exported gRPC + zstd");
            p.Col = new Collector(new CollectorOptions { Listen = "127.0.0.1:0", GrpcListen = "", Endpoint = "http://127.0.0.1:1" });
        }
    }

    // ---- end to end -----------------------------------------------------------------------------

    private sealed class Pipeline : IAsyncDisposable
    {
        public readonly TestSink Sink;
        public Collector Col = null!;

        private Pipeline(TestSink sink) => Sink = sink;

        public static async Task<Pipeline> Start(TestSink? sink = null, Action<CollectorOptions>? tweak = null)
        {
            var p = new Pipeline(sink ?? new TestSink());
            await p.Sink.StartAsync();
            var o = new CollectorOptions
            {
                Listen = "127.0.0.1:0",
                GrpcListen = "127.0.0.1:0",
                Endpoint = $"http://127.0.0.1:{p.Sink.Port}",
                Shards = 3,
                Exporters = 2,
                Batch = new BatchOptions { SendBatchSize = 500, SendBatchMaxSize = 1000, Timeout = TimeSpan.FromMilliseconds(50) },
                RetryInitialMs = 20,
                ShutdownTimeoutMs = 3000,
            };
            tweak?.Invoke(o);
            p.Col = new Collector(o);
            await p.Col.StartAsync();
            return p;
        }

        public HttpClient Client() => new() { BaseAddress = new Uri($"http://127.0.0.1:{Col.Port}") };

        public async ValueTask DisposeAsync()
        {
            await Col.DisposeAsync();
            await Sink.DisposeAsync();
        }
    }

    private static async Task<HttpResponseMessage> Post(HttpClient c, string path, byte[] body, string contentType = "application/x-protobuf",
        string? encoding = null)
    {
        var content = new ByteArrayContent(body);
        content.Headers.ContentType = new MediaTypeHeaderValue(contentType);
        if (encoding != null) content.Headers.ContentEncoding.Add(encoding);
        return await c.PostAsync(path, content);
    }

    private static async Task E2EDeliversEverything()
    {
        await using var p = await Pipeline.Start();
        int failures = 0;
        await Task.WhenAll(Enumerable.Range(0, 4).Select(t => Task.Run(async () =>
        {
            using HttpClient c = p.Client();
            for (int i = 0; i < 25; i++)
            {
                var s = (Signal)(i % 3);
                byte[] body = Gen.Request(s, (ulong)(t * 1000 + i), 100, 2, 2);
                bool gzip = i % 2 == 0;
                if (gzip) body = Compression.Gzip(body);
                using var r = await Post(c, Otlp.PathOf(s), body, encoding: gzip ? "gzip" : null);
                if ((int)r.StatusCode != 200) Interlocked.Increment(ref failures);
            }
        })));
        Eq(failures, 0, "all accepted");
        await p.Col.StopAsync();
        Eq(p.Sink.Items[0], 3600L, "traces delivered");
        Eq(p.Sink.Items[1], 3200L, "metric points delivered");
        Eq(p.Sink.Items[2], 3200L, "logs delivered");
        Eq(p.Sink.Invalid, 0L, "sink saw no invalid requests");
        Check(p.Sink.MaxItems <= 1000, "send_batch_max_size honoured");
        Eq(p.Col.Stats.DroppedItems, 0L, "nothing dropped");
        Eq(p.Col.MemoryInUse, 0L, "memory budget back to zero");
    }

    private static async Task E2EErrorStatuses()
    {
        await using var p = await Pipeline.Start(tweak: o => o.MaxBodyBytes = 64 * 1024);
        using HttpClient c = p.Client();
        byte[] ok = Gen.Traces(1, 10);
        Eq((int)(await Post(c, "/v1/nope", ok)).StatusCode, 404, "unknown path");
        Eq((int)(await c.GetAsync("/v1/traces")).StatusCode, 405, "GET");
        Eq((int)(await Post(c, "/v1/traces", ok, "text/plain")).StatusCode, 415, "unsupported content type");
        using (var rj = await Post(c, "/v1/traces", ok, "application/json")) // protobuf bytes labelled as JSON
        {
            Eq((int)rj.StatusCode, 400, "invalid JSON");
            string jb = await rj.Content.ReadAsStringAsync();
            Check(jb.Contains("\"code\":3") && jb.Contains("invalid OTLP/JSON"), $"JSON error body: {jb}");
        }
        Eq((int)(await Post(c, "/v1/traces", ok, encoding: "br")).StatusCode, 415, "brotli");
        using var bad = await Post(c, "/v1/traces", [0xFF, 0xFF, 0xFF]);
        Eq((int)bad.StatusCode, 400, "garbage");
        Check(Encoding.UTF8.GetString(await bad.Content.ReadAsByteArrayAsync()).Contains("malformed"), "status message");
        Eq((int)(await Post(c, "/v1/traces", Gen.Traces(2, 1000))).StatusCode, 413, "too large");
        Eq((int)(await Post(c, "/v1/traces", ok)).StatusCode, 200, "still serving");
    }

    private static async Task E2EMemoryLimit503()
    {
        await using var p = await Pipeline.Start(tweak: o =>
        {
            o.MemoryLimitBytes = 100 * 1024;
            o.Batch = new BatchOptions { SendBatchSize = 100000, Timeout = TimeSpan.FromMinutes(1) };
            o.Shards = 1;
            o.AdmissionWaitMs = 0; // memory never frees here, so refuse at once
        });
        using HttpClient c = p.Client();
        byte[] req = Gen.Traces(3, 100);
        int ok = 0, refused = 0;
        for (int i = 0; i < 8; i++)
        {
            using var r = await Post(c, "/v1/traces", req);
            if ((int)r.StatusCode == 200) ok++;
            if ((int)r.StatusCode == 503 && r.Headers.RetryAfter?.Delta == TimeSpan.FromSeconds(1)) refused++;
        }
        Check(ok >= 2, $"some accepted ({ok})");
        Eq(ok + refused, 8, "the rest refused with Retry-After");
        Check(p.Col.MemoryInUse <= 100 * 1024, "stays under the limit");
        await p.Col.StopAsync();
        Eq(p.Sink.Items[0], ok * 100L, "accepted data delivered");
    }

    private static async Task E2EBackpressureWaitsForMemory()
    {
        await using var p = await Pipeline.Start(new TestSink { DelayMs = 60 }, o =>
        {
            o.MemoryLimitBytes = 100 * 1024;
            o.Batch = new BatchOptions { SendBatchSize = 100, Timeout = TimeSpan.FromMilliseconds(10) };
            o.Exporters = 1;
            o.AdmissionWaitMs = 3000;
        });
        int ok = 0, other = 0;
        long peak = 0;
        await Task.WhenAll(Enumerable.Range(0, 3).Select(t => Task.Run(async () =>
        {
            using HttpClient c = p.Client();
            for (int i = 0; i < 4; i++)
            {
                using var r = await Post(c, "/v1/traces", Gen.Traces((ulong)(t * 10 + i), 100));
                if ((int)r.StatusCode == 200) Interlocked.Increment(ref ok);
                else Interlocked.Increment(ref other);
                long m = p.Col.MemoryInUse, cur;
                while (m > (cur = Interlocked.Read(ref peak)) && Interlocked.CompareExchange(ref peak, m, cur) != cur)
                {
                }
            }
        })));
        Eq(ok, 12, "all accepted: requests waited for memory rather than bouncing");
        Eq(other, 0, "no refusals");
        Check(peak <= 100 * 1024, "stayed under the limit");
        Eq(p.Col.Stats.Refused, 0L, "refused counter");
        await p.Col.StopAsync();
        Eq(p.Sink.Items[0], 1200L, "all delivered");
    }

    private static async Task E2ERetriesUntilRecovery()
    {
        await using var p = await Pipeline.Start(new TestSink { FailFirst = 3 },
            o => o.Batch = new BatchOptions { SendBatchSize = 100, Timeout = TimeSpan.FromMilliseconds(10) });
        using HttpClient c = p.Client();
        for (int i = 0; i < 5; i++) Eq((int)(await Post(c, "/v1/logs", Gen.Logs((ulong)i, 100))).StatusCode, 200, "accepted");
        for (int i = 0; i < 200 && Interlocked.Read(ref p.Sink.Items[2]) < 500; i++) await Task.Delay(10);
        await p.Col.StopAsync();
        Eq(p.Sink.Items[2], 500L, "all logs delivered");
        Eq(p.Sink.Failed, 3L, "3 failed attempts");
        Check(p.Col.Stats.Retries >= 3, "retried");
        Eq(p.Col.Stats.DroppedItems, 0L, "nothing dropped");
    }

    private static async Task E2EPermanentErrorsDropped()
    {
        await using var p = await Pipeline.Start(new TestSink { FailFirst = 1000000, FailStatus = 400 },
            o => o.Batch = new BatchOptions { SendBatchSize = 100, Timeout = TimeSpan.FromMilliseconds(10) });
        using HttpClient c = p.Client();
        Eq((int)(await Post(c, "/v1/traces", Gen.Traces(1, 250))).StatusCode, 200, "accepted");
        await p.Col.StopAsync();
        Eq(p.Col.Stats.DroppedItems, 250L, "dropped");
        Eq(p.Col.Stats.Retries, 0L, "not retried");
    }

    private static async Task E2EChunkedPipelinedExpectContinue()
    {
        await using var p = await Pipeline.Start();
        byte[] body = Gen.Traces(4, 20);
        using var tcp = new TcpClient();
        await tcp.ConnectAsync("127.0.0.1", p.Col.Port);
        NetworkStream ns = tcp.GetStream();
        ns.ReadTimeout = 5000;
        var head = Encoding.ASCII;
        using var msg = new MemoryStream();
        msg.Write(head.GetBytes("POST /v1/traces HTTP/1.1\r\nHost: x\r\nContent-Type: application/x-protobuf\r\nTransfer-Encoding: chunked\r\n\r\n"));
        msg.Write(head.GetBytes("a\r\n"));
        msg.Write(body, 0, 10);
        msg.Write(head.GetBytes($"\r\n{body.Length - 10:x}\r\n"));
        msg.Write(body, 10, body.Length - 10);
        msg.Write(head.GetBytes("\r\n0\r\n\r\n"));
        msg.Write(head.GetBytes($"POST /v1/traces HTTP/1.1\r\nHost: x\r\nContent-Type: application/x-protobuf\r\nContent-Length: {body.Length}\r\n\r\n"));
        msg.Write(body);
        await ns.WriteAsync(msg.ToArray());
        string got = await ReadUntil(ns, "HTTP/1.1 200 OK", 2);
        Eq(CountOf(got, "HTTP/1.1 200 OK"), 2, "two pipelined responses");
        await ns.WriteAsync(head.GetBytes(
            $"POST /v1/traces HTTP/1.1\r\nHost: x\r\nContent-Type: application/x-protobuf\r\nExpect: 100-continue\r\nContent-Length: {body.Length}\r\n\r\n"));
        string cont = await ReadUntil(ns, "100 Continue", 1);
        Check(cont.Contains("HTTP/1.1 100 Continue"), "interim 100 Continue");
        await ns.WriteAsync(body);
        Check((await ReadUntil(ns, "HTTP/1.1 200 OK", 1)).Contains("200 OK"), "200 after body");
        await p.Col.StopAsync();
        Eq(p.Sink.Items[0], 60L, "all three delivered");
    }

    private static async Task E2EByteAtATimeClient()
    {
        await using var p = await Pipeline.Start();
        byte[] body = Gen.Metrics(9, 12);
        byte[] msg = [.. Encoding.ASCII.GetBytes($"POST /v1/metrics HTTP/1.1\r\nHost: x\r\nContent-Type: application/x-protobuf\r\nContent-Length: {body.Length}\r\n\r\n"), .. body];
        using var tcp = new TcpClient { NoDelay = true };
        await tcp.ConnectAsync("127.0.0.1", p.Col.Port);
        NetworkStream ns = tcp.GetStream();
        foreach (byte b in msg) await ns.WriteAsync(new[] { b });
        Check((await ReadUntil(ns, "HTTP/1.1 200 OK", 1)).Contains("200 OK"), "200 after a byte-at-a-time request");
        await p.Col.StopAsync();
        Eq(p.Sink.Items[1], 12L, "delivered");
    }

    private static async Task E2EGarbageHttpGets400AndClose()
    {
        await using var p = await Pipeline.Start();
        using var tcp = new TcpClient();
        await tcp.ConnectAsync("127.0.0.1", p.Col.Port);
        NetworkStream ns = tcp.GetStream();
        await ns.WriteAsync(Encoding.ASCII.GetBytes("THIS IS NOT HTTP\r\n\r\n"));
        string got = await ReadUntil(ns, "\r\n\r\n", 1);
        Check(got.Contains("400 Bad Request"), "400");
        Check(got.Contains("Connection: close"), "connection closed");
    }

    private static async Task E2ELargeBodyGrowsBuffer()
    {
        await using var p = await Pipeline.Start(tweak: o => o.Batch = new BatchOptions { SendBatchSize = 100000, Timeout = TimeSpan.FromMilliseconds(20) });
        using HttpClient c = p.Client();
        byte[] big = Gen.Traces(11, 5000); // ~1.5 MB: well past the server's initial 64 KiB buffer
        Check(big.Length > 1 << 20, "body over 1 MiB");
        Eq((int)(await Post(c, "/v1/traces", big)).StatusCode, 200, "accepted");
        Eq((int)(await Post(c, "/v1/traces", Gen.Traces(12, 10))).StatusCode, 200, "small request after a large one");
        await p.Col.StopAsync();
        Eq(p.Sink.Items[0], 5010L, "delivered");
    }

    // ---- HPACK and OTLP/gRPC ----------------------------------------------------------------------

    private static byte[] Hex(string h) => Convert.FromHexString(h.Replace(" ", ""));

    private static string HeadersStr(List<(string Name, string Value)> hs) => string.Concat(hs.Select(h => $"{h.Name}: {h.Value}\n"));

    private static void HpackRfc7541Vectors()
    {
        var sb = new StringBuilder();
        Check(Http2.Hpack.HuffmanDecode(Hex("f1e3c2e5f23a6ba0ab90f4ff"), sb) && sb.ToString() == "www.example.com", "C.4.1 Huffman");
        var d = new Http2.Hpack.Decoder();
        var hs = new List<(string, string)>();
        Require(d.Decode(Hex("828684410f7777772e6578616d706c652e636f6d"), hs), "C.3.1");
        Eq(HeadersStr(hs), ":method: GET\n:scheme: http\n:path: /\n:authority: www.example.com\n", "C.3.1 headers");
        Eq(d.TableSize, 57, "C.3.1 table size");
        hs.Clear();
        Require(d.Decode(Hex("828684be58086e6f2d6361636865"), hs), "C.3.2");
        Eq(HeadersStr(hs), ":method: GET\n:scheme: http\n:path: /\n:authority: www.example.com\ncache-control: no-cache\n", "C.3.2 headers");
        hs.Clear();
        Require(d.Decode(Hex("828785bf400a637573746f6d2d6b65790c637573746f6d2d76616c7565"), hs), "C.3.3");
        Eq(HeadersStr(hs), ":method: GET\n:scheme: https\n:path: /index.html\n:authority: www.example.com\ncustom-key: custom-value\n", "C.3.3 headers");
        Eq(d.TableSize, 164, "C.3.3 table size");
        Check(new Http2.Hpack.Decoder().Decode(Hex("3fe11f"), hs), "size update to 4096 allowed");
        Check(!new Http2.Hpack.Decoder().Decode(Hex("3fe21f"), hs), "size update to 4097 refused");
        Check(!new Http2.Hpack.Decoder().Decode(Hex("80"), hs), "index 0 refused");
    }

    /// <summary>A unary OTLP/gRPC call with HttpClient over HTTP/2 cleartext; returns the gRPC status and message.</summary>
    private static async Task<(int Status, string? Message)> GrpcCall(HttpClient c, string path, byte[] message, bool gzip = false,
        string? encoding = null)
    {
        encoding ??= gzip ? "gzip" : null;
        byte[] framed = new byte[5 + message.Length];
        framed[0] = (byte)(encoding != null ? 1 : 0);
        System.Buffers.Binary.BinaryPrimitives.WriteUInt32BigEndian(framed.AsSpan(1), (uint)message.Length);
        message.CopyTo(framed, 5);
        var content = new ByteArrayContent(framed);
        content.Headers.ContentType = new MediaTypeHeaderValue("application/grpc");
        using var req = new HttpRequestMessage(HttpMethod.Post, path)
        {
            Content = content, Version = System.Net.HttpVersion.Version20, VersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
        req.Headers.TE.Add(new TransferCodingWithQualityHeaderValue("trailers"));
        if (encoding != null) req.Headers.Add("grpc-encoding", encoding);
        using HttpResponseMessage resp = await c.SendAsync(req);
        await resp.Content.ReadAsByteArrayAsync();
        string? Get(System.Net.Http.Headers.HttpHeaders h, string n) => h.TryGetValues(n, out var v) ? v.First() : null;
        string? st = Get(resp.TrailingHeaders, "grpc-status") ?? Get(resp.Headers, "grpc-status");
        string? msg = Get(resp.TrailingHeaders, "grpc-message") ?? Get(resp.Headers, "grpc-message");
        return (int.Parse(st ?? "2"), msg == null ? null : Http2.Grpc.PercentDecode(msg));
    }

    private static async Task GrpcDeliversEverything()
    {
        await using var p = await Pipeline.Start();
        int failures = 0;
        await Task.WhenAll(Enumerable.Range(0, 4).Select(t => Task.Run(async () =>
        {
            using var c = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{p.Col.GrpcPort}") };
            for (int i = 0; i < 25; i++)
            {
                var s = (Signal)(i % 3);
                byte[] body = Gen.Request(s, (ulong)(t * 1000 + i), 100, 2, 2);
                bool gz = i % 2 == 0;
                if (gz) body = Compression.Gzip(body);
                var (st, m) = await GrpcCall(c, Http2.Grpc.ExportPath(s), body, gz);
                if (st != 0)
                {
                    Console.Error.WriteLine($"    grpc status {st} {m}");
                    Interlocked.Increment(ref failures);
                }
            }
        })));
        Eq(failures, 0, "all calls OK");
        // A 1 MB+ message, sent to the HTTP port (HTTP/2 is detected there too).
        using var c2 = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{p.Col.Port}") };
        byte[] big = Gen.Traces(77, 4000);
        Check(big.Length > 1_000_000, "big message");
        Eq((await GrpcCall(c2, Http2.Grpc.ExportPath(Signal.Traces), big)).Status, 0, "big message OK");
        await p.Col.StopAsync();
        Eq(p.Sink.Items[0], 3600L + 4000, "traces delivered");
        Eq(p.Sink.Items[1], 3200L, "metric points delivered");
        Eq(p.Sink.Items[2], 3200L, "logs delivered");
        Eq(p.Sink.Invalid, 0L, "nothing invalid");
    }

    private static async Task GrpcErrorStatuses()
    {
        await using var p = await Pipeline.Start(tweak: o =>
        {
            o.MemoryLimitBytes = 100 * 1024;
            o.AdmissionWaitMs = 0;
            o.Batch = new BatchOptions { SendBatchSize = 100000, Timeout = TimeSpan.FromMinutes(1) };
            o.Shards = 1;
        });
        using var c = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{p.Col.GrpcPort}") };
        byte[] ok = Gen.Traces(1, 10);
        Eq((await GrpcCall(c, "/opentelemetry.proto.collector.trace.v1.TraceService/Nope", ok)).Status, 12, "unknown method");
        var (st, msg) = await GrpcCall(c, Http2.Grpc.ExportPath(Signal.Traces), [0xFF, 0xFF, 0xFF]);
        Eq(st, 3, "invalid argument");
        Check(msg?.Contains("malformed") == true, "grpc-message round-trips");
        Eq((await GrpcCall(c, Http2.Grpc.ExportPath(Signal.Traces), ok)).Status, 0, "ok");
        byte[] big = Gen.Traces(2, 400);
        int unavailable = 0;
        for (int i = 0; i < 6; i++)
            if ((await GrpcCall(c, Http2.Grpc.ExportPath(Signal.Traces), big)).Status == 14) unavailable++;
        Check(unavailable >= 4, $"memory limit -> UNAVAILABLE ({unavailable})");
    }

    private static async Task GrpcExportWithRetries()
    {
        var sink = new TestSink { FailFirst = 3 };
        await using var p = await Pipeline.Start(sink, o =>
        {
            o.GrpcExport = true;
            o.Endpoint = $"127.0.0.1:{sink.GrpcPort}";
            o.Batch = new BatchOptions { SendBatchSize = 100, Timeout = TimeSpan.FromMilliseconds(10) };
        });
        using HttpClient c = p.Client();
        for (int i = 0; i < 5; i++) Eq((int)(await Post(c, "/v1/metrics", Gen.Metrics((ulong)i, 100))).StatusCode, 200, "accepted");
        for (int i = 0; i < 300 && Interlocked.Read(ref p.Sink.Items[1]) < 500; i++) await Task.Delay(10);
        await p.Col.StopAsync();
        Eq(p.Sink.Items[1], 500L, "all delivered over gRPC");
        Eq(p.Sink.Failed, 3L, "3 UNAVAILABLE answers");
        Check(p.Col.Stats.Retries >= 3, "retried");
        Eq(p.Col.Stats.DroppedItems, 0L, "nothing dropped");
    }

    private static void BatcherMaxBytes()
    {
        var out_ = new List<Batch>();
        var budget = new MemoryBudget();
        var b = new Batcher(Signal.Traces, new BatchOptions { SendBatchSize = 8192, MaxBytes = 100 * 1024, Timeout = TimeSpan.FromSeconds(1) },
            x => out_.Add(x), budget);
        var sent = new List<byte[]>();
        for (int i = 0; i < 12; i++)
        {
            byte[] req = Gen.Traces((ulong)(i + 50), 300, 2);
            var res = new List<ResourceEntry>();
            Require(Otlp.ParseRequest(Signal.Traces, req, res, out _, out _), "parse");
            sent.AddRange(Otlp.Items(Signal.Traces, req));
            b.Add(req, res, 0);
        }
        b.Flush();
        Check(out_.Count >= 5, $"several batches ({out_.Count})");
        foreach (Batch x in out_) Check(x.Length <= 100 * 1024, $"batch of {x.Length} bytes within the cap");
        Check(SameItems(out_.SelectMany(x => Otlp.Items(Signal.Traces, x.Memory.Span)).ToList(), sent), "order and content preserved");
        Eq(budget.Bytes, out_.Sum(x => (long)x.Length), "budget");
    }

    // ---- YAML and configuration --------------------------------------------------------------------

    private static void YamlSubset()
    {
        Environment.SetEnvironmentVariable("OTL_TEST_ENDPOINT", "10.0.0.9:4317");
        Environment.SetEnvironmentVariable("OTL_TEST_MISSING", null);
        const string text = """
            # a comment
            receivers:
              otlp:
                protocols:
                  grpc:
                    endpoint: ${env:OTL_TEST_ENDPOINT}
                  http:   # trailing comment
                    endpoint: "0.0.0.0:4318"
            service:
              pipelines:
                traces:
                  receivers: [otlp, "otlp/2"]
                  exporters:
                    - debug
                    - otlp_http
            list_of_maps:
              - name: a
                value: 'it''s'
              - name: b
                value: ${OTL_TEST_MISSING:-fallback}
            empty: {}
            nothing:
            price: $$5
            """;
        Config.YamlNode root = Config.Yaml.Parse(text);
        Eq(root.Get("receivers")!.Get("otlp")!.Get("protocols")!.Get("grpc")!.Get("endpoint")!.Value, "10.0.0.9:4317", "env expansion");
        Eq(root.Get("receivers")!.Get("otlp")!.Get("protocols")!.Get("http")!.Get("endpoint")!.Value, "0.0.0.0:4318", "quoted + comment");
        var tr = root.Get("service")!.Get("pipelines")!.Get("traces")!;
        Eq(tr.Get("receivers")!.Seq.Count, 2, "flow sequence");
        Eq(tr.Get("receivers")!.Seq[1].Value, "otlp/2", "quoted item");
        Eq(tr.Get("exporters")!.Seq[1].Value, "otlp_http", "block sequence");
        var lom = root.Get("list_of_maps")!;
        Eq(lom.Seq[0].Get("value")!.Value, "it's", "single-quote escape");
        Eq(lom.Seq[1].Get("value")!.Value, "fallback", "env default");
        Check(root.Get("empty")!.IsMap && root.Get("empty")!.Map.Count == 0, "empty flow map");
        Eq(root.Get("nothing")!.Kind, Config.YamlNode.Kinds.Null, "null");
        Eq(root.Get("price")!.Value, "$5", "$$ escape");
        foreach (string bad in new[] { "a:\n\tb: 1\n", "a: 1\na: 2\n", "a:\n    b: 1\n  c: 2\n", "a: [1, 2\n" })
        {
            bool threw = false;
            try
            {
                Config.Yaml.Parse(bad);
            }
            catch (Config.YamlException)
            {
                threw = true;
            }
            Check(threw, $"rejects {bad.Replace("\n", "\\n")}");
        }
        Check(Config.ConfigLoader.TryParseDuration("1m30s", out TimeSpan d) && d == TimeSpan.FromSeconds(90), "1m30s");
        Check(Config.ConfigLoader.TryParseDuration("200ms", out d) && d == TimeSpan.FromMilliseconds(200), "200ms");
        Check(!Config.ConfigLoader.TryParseDuration("5", out _), "unitless rejected");
    }

    private static void ConfigLoadsGoConfig()
    {
        const string text = """
            receivers:
              otlp:
                protocols:
                  grpc:
                    endpoint: 0.0.0.0:4317
                  http:
                    endpoint: localhost:4318
              otlp/internal:
                protocols:
                  http:
                    endpoint: :14318
            processors:
              memory_limiter:
                check_interval: 1s
                limit_mib: 256
              batch:
                send_batch_size: 1000
                send_batch_max_size: 2000
                timeout: 1s
            exporters:
              otlphttp/backend:
                endpoint: http://backend:4318/otlp
                headers:
                  authorization: Bearer abc123
                compression: none
                retry_on_failure:
                  initial_interval: 1s
                  max_elapsed_time: 30s
                sending_queue:
                  num_consumers: 4
              otlp/peer:
                endpoint: peer:4317
                tls:
                  insecure: true
              debug:
                verbosity: detailed
            extensions:
              health_check: {}
            service:
              extensions: [health_check]
              pipelines:
                traces:
                  receivers: [otlp, otlp/internal]
                  processors: [memory_limiter, batch]
                  exporters: [otlphttp/backend, otlp/peer]
                logs:
                  receivers: [otlp]
                  exporters: [debug]
            """;
        var o = new CollectorOptions();
        Config.ConfigResult r = Config.ConfigLoader.Load(text, o);
        Require(r.Ok, r.Error);
        Eq(o.MemoryLimitBytes, 256L << 20, "memory_limiter");
        Eq(o.ReceiverList.Count, 2, "receivers");
        Eq(o.ReceiverList[0].Grpc, "0.0.0.0:4317", "grpc endpoint");
        Eq(o.ReceiverList[0].Http, "127.0.0.1:4318", "localhost mapped");
        Eq(o.ReceiverList[1].Http, "0.0.0.0:14318", ":port mapped");
        ExporterConfig be = o.ExporterList.Single(e => e.Name == "otlphttp/backend");
        Check(be.Kind == ExporterKind.OtlpHttp && be.Compression == Codec.None && be.Consumers == 4, "otlphttp settings");
        Eq(be.RetryInitialMs, 1000, "initial_interval");
        Eq(be.RetryMaxElapsedMs, 30000, "max_elapsed_time");
        Eq(be.Headers.Single().Value, "Bearer abc123", "headers");
        ExporterConfig peer = o.ExporterList.Single(e => e.Name == "otlp/peer");
        Check(peer.Kind == ExporterKind.OtlpGrpc && peer.Compression == Codec.Gzip, "otlp is gRPC, gzip by default like Go");
        Check(o.ExporterList.Single(e => e.Name == "debug").Verbosity == 2, "debug verbosity");
        Eq(o.Pipelines.Count, 2, "pipelines");
        Check(o.Pipelines[0].Batch && o.Pipelines[0].BatchOptions.SendBatchSize == 1000 && o.Pipelines[0].BatchOptions.SendBatchMaxSize == 2000, "batch settings");
        Eq(o.Pipelines[0].BatchOptions.Timeout, TimeSpan.FromSeconds(1), "batch timeout");
        Check(!o.Pipelines[1].Batch, "logs pipeline unbatched");
        Eq(o.HealthListen, "127.0.0.1:13133", "health_check extension, Go's default endpoint");

        string ErrorOf(string t)
        {
            var c = new CollectorOptions();
            var cr = Config.ConfigLoader.Load(t, c);
            return cr.Ok ? "(ok)" : cr.Error;
        }
        const string Base = "receivers:\n  otlp:\n    protocols:\n      http:\n";
        Check(ErrorOf(Base + "exporters:\n  kafka:\n    brokers: [x]\nservice:\n  pipelines:\n    traces:\n      receivers: [otlp]\n      exporters: [kafka]\n").Contains("'kafka' is not supported"), "unknown exporter type");
        Check(ErrorOf(Base + "exporters:\n  debug:\nservice:\n  pipelines:\n    traces:\n      receivers: [otlp]\n      exporters: [nope]\n").Contains("nope, which is not defined"), "undefined exporter");
        Check(ErrorOf(Base + "processors:\n  unknown_processor:\nexporters:\n  debug:\nservice:\n  pipelines:\n    traces:\n      receivers: [otlp]\n      processors: [unknown_processor]\n      exporters: [debug]\n").Contains("'unknown_processor' is not supported"), "unknown processor");
        Check(ErrorOf("receivers:\n  otlp:\n    protocols:\n      grpc:\n        tls: {cert_file: a.pem}\nexporters:\n  debug:\nservice:\n  pipelines:\n    traces:\n      receivers: [otlp]\n      exporters: [debug]\n").Contains("cert_file and key_file"), "incomplete receiver TLS is rejected");
    }

    private static async Task ExporterTlsFilesCheckedAtStart()
    {
        var o = new CollectorOptions { Shards = 1 };
        var cr = Config.ConfigLoader.Load(
            "receivers:\n  otlp:\n    protocols:\n      http: {endpoint: 127.0.0.1:0}\n" +
            "exporters:\n  otlp_grpc:\n    endpoint: 127.0.0.1:1\n    tls: {ca_file: /nonexistent/ca.pem}\n" +
            "service:\n  pipelines:\n    traces: {receivers: [otlp], exporters: [otlp_grpc]}\n", o);
        Require(cr.Ok, cr.Error);
        string? error = null;
        try
        {
            await using var col = new Collector(o);
            await col.StartAsync();
        }
        catch (ArgumentException e) { error = e.Message; }
        Check(error != null, "a missing CA file fails at startup");
        Check(error != null && error.Contains("otlp_grpc") && error.Contains("/nonexistent/ca.pem"), $"error names the exporter and file: {error}");
    }

    private static async Task ForwardSharesBatch()
    {
        const string text = """
            receivers:
              otlp: {protocols: {http: {endpoint: "127.0.0.1:0"}}}
            connectors: {forward: {}}
            exporters: {nop/a: {}, nop/b: {}, nop/c: {}}
            service:
              pipelines:
                traces/in: {receivers: [otlp], exporters: [forward]}
                traces/one: {receivers: [forward], exporters: [nop/a, nop/b]}
                traces/two: {receivers: [forward], exporters: [nop/c]}
            """;
        var o = new CollectorOptions();
        var cr = Config.ConfigLoader.Load(text, o);
        Require(cr.Ok, cr.Error);
        byte[] body = Gen.Traces(1, 100);
        o.MemoryLimitBytes = body.Length; // exactly one copy can be in flight
        await using var col = new Collector(o);
        await col.StartAsync();
        using var client = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{col.Port}") };
        using var result = await Post(client, "/v1/traces", body);
        Eq((int)result.StatusCode, 200, "accepted");
        await col.StopAsync();
        foreach (string name in new[] { "forward", "nop/a", "nop/b", "nop/c" })
            Eq(col.ExportedBy(name, Signal.Traces), 100L, name);
        Eq(col.Stats.Refused, 0L, "no duplicate reservation");
        Eq(col.Stats.DroppedItems, 0L, "no drops");
        Eq(col.MemoryInUse, 0L, "last holder returned the buffer");
    }

    private static async Task ConfigFanOutRoutingAndHeaders()
    {
        await using var a = new TestSink();
        await using var b = new TestSink();
        await a.StartAsync();
        await b.StartAsync();
        string text = $"""
            receivers:
              otlp:
                protocols:
                  http:
                    endpoint: 127.0.0.1:0
                  grpc:
                    endpoint: 127.0.0.1:0
              otlp/side:
                protocols:
                  http:
                    endpoint: 127.0.0.1:0
            processors:
              batch:
                send_batch_size: 200
                timeout: 20ms
            exporters:
              otlp_http/a:
                endpoint: http://127.0.0.1:{a.Port}
                compression: none
                headers:
                  x-test: "yes"
              otlp_grpc/b:
                endpoint: 127.0.0.1:{b.GrpcPort}
                tls:
                  insecure: true
                headers:
                  x-test: "yes"
              nop:
              debug:
            service:
              pipelines:
                traces:
                  receivers: [otlp]
                  processors: [batch]
                  exporters: [otlp_http/a, otlp_grpc/b]
                logs:
                  receivers: [otlp]
                  exporters: [otlp_http/a]
                metrics:
                  receivers: [otlp]
                  processors: [batch]
                  exporters: [nop, debug]
                traces/side:
                  receivers: [otlp/side]
                  exporters: [otlp_grpc/b]
            """;
        var o = new CollectorOptions { Shards = 2 };
        var cr = Config.ConfigLoader.Load(text, o);
        Require(cr.Ok, cr.Error);
        await using var col = new Collector(o);
        await col.StartAsync();
        Eq(col.Ports.Count, 3, "three listeners");
        using var main = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{col.Ports[0]}") };
        using var grpcClient = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{col.Ports[1]}") };
        using var side = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{col.Ports[2]}") };
        Eq((int)(await Post(side, "/v1/metrics", Gen.Metrics(1, 5))).StatusCode, 404, "unrouted HTTP");
        Eq((await GrpcCall(side, Http2.Grpc.ExportPath(Signal.Metrics), Gen.Metrics(1, 5))).Status, 12, "unrouted gRPC");
        Eq(col.Stats.ReceivedItems[1], 0L, "unrouted data not accepted");
        for (int i = 0; i < 5; i++)
        {
            Eq((int)(await Post(main, "/v1/traces", Gen.Traces((ulong)i, 100))).StatusCode, 200, "traces");
            Eq((await GrpcCall(grpcClient, Http2.Grpc.ExportPath(Signal.Logs), Gen.Logs((ulong)i, 100))).Status, 0, "logs over gRPC");
            Eq((int)(await Post(main, "/v1/metrics", Gen.Metrics((ulong)i, 100))).StatusCode, 200, "metrics");
            Eq((int)(await Post(side, "/v1/traces", Gen.Traces((ulong)i, 100))).StatusCode, 200, "side traces");
        }
        await col.StopAsync();
        Eq(a.Items[0], 500L, "traces fanned out to a");
        Eq(b.Items[0], 1000L, "traces fanned out to b, plus traces/side");
        Eq(a.Items[2], 500L, "logs to a only");
        Eq(b.Items[2], 0L, "no logs to b");
        Eq(a.Items[1] + b.Items[1], 0L, "metrics to nop and debug only");
        Eq(col.ExportedBy("nop", Signal.Metrics), 500L, "nop counted");
        Eq(col.ExportedBy("debug", Signal.Metrics), 500L, "debug counted");
        Check(a.Requests > 0 && a.Tagged == a.Requests, $"OTLP/HTTP header on every request ({a.Tagged}/{a.Requests})");
        Check(b.Requests > 0 && b.Tagged == b.Requests, $"gRPC metadata on every call ({b.Tagged}/{b.Requests})");
        Eq(a.Invalid + b.Invalid, 0L, "nothing invalid");
        Eq(col.MemoryInUse, 0L, "shared batches released");
    }

    private static async Task HealthAndMetrics()
    {
        await using var p = await Pipeline.Start(tweak: o =>
        {
            o.HealthListen = "127.0.0.1:0";
            o.MetricsListen = "127.0.0.1:0";
            o.Batch = new BatchOptions { SendBatchSize = 100, Timeout = TimeSpan.FromMilliseconds(10) };
        });
        using var health = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{p.Col.AdminPort(0)}") };
        using var metrics = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{p.Col.AdminPort(1)}") };
        using var h = await health.GetAsync("/");
        Eq((int)h.StatusCode, 200, "health");
        Check((await h.Content.ReadAsStringAsync()).Contains("Server available"), "health body");
        using HttpClient c = p.Client();
        Eq((int)(await Post(c, "/v1/traces", Gen.Traces(1, 250))).StatusCode, 200, "accepted");
        for (int i = 0; i < 200 && Interlocked.Read(ref p.Sink.Items[0]) < 250; i++) await Task.Delay(5);
        string text = await metrics.GetStringAsync("/metrics");
        Check(text.Contains("otelcol_receiver_accepted_spans_total 250"), "accepted counter");
        Check(text.Contains("otelcol_exporter_sent_spans_total{exporter=\"otlp_http\"} 250"), "sent counter");
        Check(text.Contains("# TYPE otelcol_exporter_queue_size gauge"), "queue gauge");
        Eq((int)(await health.GetAsync("/nope")).StatusCode, 404, "unknown path");
    }

    private static void DebugRenderer()
    {
        byte[] t = Gen.Traces(1, 3);
        Eq(Otlp.Describe(Signal.Traces, t, 0), "traces: 1 resources, 3 spans", "basic");
        string detailed = Otlp.Describe(Signal.Traces, t, 2);
        Check(detailed.Contains("span \"GET /api/v1/users/{id}\" trace_id="), "span line");
        Check(detailed.Contains("http.request.method=\"GET\""), "attributes");
        Check(Otlp.Describe(Signal.Logs, Gen.Logs(2, 1), 1).Contains("severity="), "log line");
    }

    private static int CountOf(string s, string m)
    {
        int n = 0;
        for (int i = s.IndexOf(m, StringComparison.Ordinal); i >= 0; i = s.IndexOf(m, i + 1, StringComparison.Ordinal)) n++;
        return n;
    }

    private static async Task<string> ReadUntil(NetworkStream ns, string marker, int count)
    {
        var sb = new StringBuilder();
        byte[] buf = new byte[4096];
        using var cts = new CancellationTokenSource(5000);
        while (CountOf(sb.ToString(), marker) < count)
        {
            int n;
            try
            {
                n = await ns.ReadAsync(buf, cts.Token);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            if (n <= 0) break;
            sb.Append(Encoding.Latin1.GetString(buf, 0, n));
        }
        return sb.ToString();
    }

    // ---- runner ---------------------------------------------------------------------------------

    public static async Task<int> Main(string[] args)
    {
        if (args is ["--bench"])
        {
            Microbench.Run();
            return 0;
        }
        var tests = new (string Name, Func<Task> Run)[]
        {
            ("varint_roundtrip_and_bounds", () => { VarintRoundtripAndBounds(); return Task.CompletedTask; }),
            ("string_attribute_validation", () => { StringAttributes(); return Task.CompletedTask; }),
            ("forward_shares_batch", ForwardSharesBatch),
            ("batch_pool_sizes", () => { BatchPoolSizes(); return Task.CompletedTask; }),
            ("field_parsing_rejects_malformed_bytes", () => { MalformedFieldsRejected(); return Task.CompletedTask; }),
            ("all_signals_are_validated_and_counted", () => { CountsAllSignals(); return Task.CompletedTask; }),
            ("invalid_requests_are_rejected", () => { InvalidRequestsRejected(); return Task.CompletedTask; }),
            ("split_traces_at_every_position", () => { SplitTracesEverywhere(); return Task.CompletedTask; }),
            ("split_metrics_inside_a_metric", () => { SplitMetricsInsideAMetric(); return Task.CompletedTask; }),
            ("batch_growth_and_reuse", () => { BatchGrowthAndReuse(); return Task.CompletedTask; }),
            ("batcher_emits_when_size_reached", () => { BatcherSizeTrigger(); return Task.CompletedTask; }),
            ("batcher_respects_max_size", () => { BatcherMaxSize(); return Task.CompletedTask; }),
            ("batcher_flushes_on_timeout", () => { BatcherTimeout(); return Task.CompletedTask; }),
            ("gzip_roundtrip_and_limits", () => { GzipRoundtripAndLimits(); return Task.CompletedTask; }),
            ("codecs_round_trip_and_enforce_limits", () => { CodecsRoundTripAndLimits(); return Task.CompletedTask; }),
            ("json_round_trips_every_signal", () => { JsonRoundTripsEverySignal(); return Task.CompletedTask; }),
            ("json_accepts_what_go_accepts", () => { JsonAcceptsWhatGoAccepts(); return Task.CompletedTask; }),
            ("json_rejects_invalid_input", () => { JsonRejectsInvalidInput(); return Task.CompletedTask; }),
            ("e2e_json_zstd_snappy_over_http_and_grpc", E2EJsonZstdSnappy),
            ("e2e_pipeline_delivers_every_item", E2EDeliversEverything),
            ("e2e_error_statuses", E2EErrorStatuses),
            ("e2e_memory_limit_refuses_with_503", E2EMemoryLimit503),
            ("e2e_backpressure_waits_for_memory_instead_of_refusing", E2EBackpressureWaitsForMemory),
            ("e2e_retries_until_backend_recovers", E2ERetriesUntilRecovery),
            ("e2e_permanent_errors_are_dropped_not_retried", E2EPermanentErrorsDropped),
            ("e2e_chunked_pipelined_and_expect_continue", E2EChunkedPipelinedExpectContinue),
            ("e2e_byte_at_a_time_client", E2EByteAtATimeClient),
            ("e2e_garbage_http_gets_400_and_close", E2EGarbageHttpGets400AndClose),
            ("e2e_large_body_grows_buffer", E2ELargeBodyGrowsBuffer),
            ("batcher_respects_max_bytes", () => { BatcherMaxBytes(); return Task.CompletedTask; }),
            ("hpack_rfc7541_vectors", () => { HpackRfc7541Vectors(); return Task.CompletedTask; }),
            ("grpc_e2e_pipeline_delivers_every_item", GrpcDeliversEverything),
            ("grpc_error_statuses", GrpcErrorStatuses),
            ("grpc_export_with_retries", GrpcExportWithRetries),
            ("yaml_subset_and_durations", () => { YamlSubset(); return Task.CompletedTask; }),
            ("config_loads_a_go_collector_config", () => { ConfigLoadsGoConfig(); return Task.CompletedTask; }),
            ("e2e_config_fan_out_routing_and_headers", ConfigFanOutRoutingAndHeaders),
            ("debug_exporter_renders_items", () => { DebugRenderer(); return Task.CompletedTask; }),
            ("e2e_health_and_prometheus_metrics", HealthAndMetrics),
            ("exporter_tls_files_are_checked_at_start", ExporterTlsFilesCheckedAtStart),
        };
        string? filter = args.Length > 0 ? args[0] : null;
        int run = 0, failed = 0;
        foreach (var (name, fn) in tests)
        {
            if (filter != null && !name.Contains(filter)) continue;
            run++;
            int before = s_failures;
            var sw = Stopwatch.StartNew();
            try
            {
                await fn();
            }
            catch (CheckFailed e)
            {
                Console.Error.WriteLine($"    REQUIRE failed: {e.Message}");
            }
            catch (Exception e)
            {
                Interlocked.Increment(ref s_failures);
                Console.Error.WriteLine($"    exception: {e}");
            }
            bool ok = s_failures == before;
            if (!ok) failed++;
            Console.WriteLine($"{(ok ? "PASS" : "FAIL")} {name,-48} {sw.Elapsed.TotalMilliseconds,8:F1} ms");
        }
        Console.WriteLine($"\n{run} tests, {run - failed} passed, {failed} failed");
        return failed == 0 ? 0 : 1;
    }
}
