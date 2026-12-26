using OtelLite.Proto;

namespace OtelLite.Tests;

/// <summary>Realistic OTLP request generator (a port of cpp/src/gen.cpp).</summary>
public static class Gen
{
    private const string Schema = "https://opentelemetry.io/schemas/1.27.0";
    private const ulong BaseTime = 1764000000000000000UL;

    private sealed class Rng(ulong seed)
    {
        private ulong _s = seed * 0x9E3779B97F4A7C15UL + 0x2545F4914F6CDD1DUL;

        public ulong Next()
        {
            _s ^= _s << 13;
            _s ^= _s >> 7;
            _s ^= _s << 17;
            return _s;
        }

        public byte[] Bytes(int n)
        {
            var b = new byte[n];
            for (int i = 0; i < n; i++) b[i] = (byte)Next();
            return b;
        }
    }

    private static void KvStr(ProtoWriter w, uint field, string k, string v)
    {
        var any = new ProtoWriter();
        any.String(1, v);
        var kv = new ProtoWriter();
        kv.String(1, k);
        kv.Message(2, any);
        w.Message(field, kv);
    }

    private static void KvInt(ProtoWriter w, uint field, string k, long v)
    {
        var any = new ProtoWriter();
        any.UInt(3, (ulong)v);
        var kv = new ProtoWriter();
        kv.String(1, k);
        kv.Message(2, any);
        w.Message(field, kv);
    }

    private static ProtoWriter Resource(int r)
    {
        var res = new ProtoWriter();
        KvStr(res, 1, "service.name", $"checkout-{r}");
        KvStr(res, 1, "service.version", "1.24.3");
        KvStr(res, 1, "deployment.environment.name", "production");
        KvStr(res, 1, "host.name", $"ip-10-0-{r % 250}-17.ec2.internal");
        KvStr(res, 1, "telemetry.sdk.language", "dotnet");
        return res;
    }

    private static ProtoWriter Scope(int s)
    {
        var sc = new ProtoWriter();
        sc.String(1, s == 0 ? "Microsoft.AspNetCore" : "System.Net.Http");
        sc.String(2, "10.0.0");
        return sc;
    }

    private static ProtoWriter Span(Rng rng, ulong i)
    {
        ulong start = BaseTime + i * 1000003;
        var sp = new ProtoWriter();
        sp.Bytes(1, rng.Bytes(16));
        sp.Bytes(2, rng.Bytes(8));
        sp.Bytes(4, rng.Bytes(8));
        sp.String(5, "GET /api/v1/users/{id}");
        sp.UInt(6, 2);
        sp.Fixed64(7, start);
        sp.Fixed64(8, start + 1000000 + rng.Next() % 50000000);
        KvStr(sp, 9, "http.request.method", "GET");
        KvStr(sp, 9, "url.path", $"/api/v1/users/{rng.Next() % 100000}");
        KvStr(sp, 9, "http.route", "/api/v1/users/{id}");
        KvInt(sp, 9, "http.response.status_code", i % 50 == 0 ? 500 : 200);
        KvStr(sp, 9, "server.address", "api.example.com");
        if (i % 10 == 0)
        {
            var ev = new ProtoWriter();
            ev.Fixed64(1, start + 500000);
            ev.String(2, "cache.miss");
            sp.Message(11, ev);
        }
        sp.Fixed32(16, 0x101);
        return sp;
    }

    private static ProtoWriter LogRecord(Rng rng, ulong i)
    {
        ulong t = BaseTime + i * 1000003;
        var lr = new ProtoWriter();
        lr.Fixed64(1, t);
        lr.Fixed64(11, t + 1500);
        lr.UInt(2, 9);
        lr.String(3, "INFO");
        var body = new ProtoWriter();
        body.String(1, $"Completed request GET /api/v1/users/{rng.Next() % 100000} status=200 duration_ms={rng.Next() % 900}");
        lr.Message(5, body);
        KvStr(lr, 6, "logger.name", "Checkout.RequestLogger");
        KvInt(lr, 6, "code.lineno", 214);
        lr.Bytes(9, rng.Bytes(16));
        lr.Bytes(10, rng.Bytes(8));
        return lr;
    }

    private static ProtoWriter Metric(Rng rng, int kind, int points, ulong i)
    {
        string[] names = ["process.cpu.utilization", "http.server.request.count", "http.server.duration", "rpc.server.duration"];
        uint[] fields = [5, 7, 9, 11];
        ulong t = BaseTime + i * 1000003;
        var m = new ProtoWriter();
        m.String(1, names[kind]);
        m.String(3, kind == 0 ? "1" : "ms");
        var data = new ProtoWriter();
        for (int j = 0; j < points; j++)
        {
            var dp = new ProtoWriter();
            uint attrField = kind == 2 ? 9u : 7u;
            KvStr(dp, attrField, "http.route", $"/api/v1/route{j}");
            dp.Fixed64(2, t - 60000000000UL);
            dp.Fixed64(3, t);
            switch (kind)
            {
                case 0: dp.Double(4, (rng.Next() % 1000) / 1000.0); break;
                case 1: dp.Fixed64(6, rng.Next() % 100000); break;
                case 2:
                    dp.Fixed64(4, 1000);
                    dp.Double(5, 12345.5);
                    var counts = new ProtoWriter();
                    for (int b = 0; b < 5; b++) counts.Write(BitConverter.GetBytes(rng.Next() % 300));
                    dp.Message(6, counts);
                    var bounds = new ProtoWriter();
                    foreach (double e in new[] { 10.0, 50, 100, 500 }) bounds.Write(BitConverter.GetBytes(e));
                    dp.Message(7, bounds);
                    break;
                default:
                    dp.Fixed64(4, 750);
                    dp.Double(5, 9000.0);
                    var q = new ProtoWriter();
                    q.Double(1, 0.99);
                    q.Double(2, 99.0);
                    dp.Message(6, q);
                    break;
            }
            data.Message(1, dp);
        }
        if (kind is 1 or 2) data.UInt(2, 2); // cumulative
        if (kind == 1) data.UInt(3, 1);       // monotonic
        m.Message(fields[kind], data);
        return m;
    }

    private static byte[] Build(int items, int resources, int scopes, Action<ProtoWriter, int> addItems)
    {
        int buckets = resources * scopes, bucket = 0;
        var req = new ProtoWriter();
        for (int r = 0; r < resources; r++)
        {
            var rs = new ProtoWriter();
            rs.Message(1, Resource(r));
            for (int s = 0; s < scopes; s++, bucket++)
            {
                int n = items / buckets + (bucket < items % buckets ? 1 : 0);
                var ss = new ProtoWriter();
                ss.Message(1, Scope(s));
                addItems(ss, n);
                ss.String(3, Schema);
                rs.Message(2, ss);
            }
            rs.String(3, Schema);
            req.Message(1, rs);
        }
        return req.ToArray();
    }

    public static byte[] Traces(ulong seed, int spans, int resources = 1, int scopes = 1)
    {
        var rng = new Rng(seed);
        ulong i = 0;
        return Build(spans, resources, scopes, (ss, n) =>
        {
            for (int k = 0; k < n; k++) ss.Message(2, Span(rng, i++));
        });
    }

    public static byte[] Logs(ulong seed, int records, int resources = 1, int scopes = 1)
    {
        var rng = new Rng(seed);
        ulong i = 0;
        return Build(records, resources, scopes, (ss, n) =>
        {
            for (int k = 0; k < n; k++) ss.Message(2, LogRecord(rng, i++));
        });
    }

    public static byte[] Metrics(ulong seed, int points, int resources = 1, int scopes = 1)
    {
        var rng = new Rng(seed);
        ulong i = 0;
        int kind = 0;
        return Build(points, resources, scopes, (ss, n) =>
        {
            while (n > 0)
            {
                int k = Math.Min(n, 4);
                ss.Message(2, Metric(rng, kind, k, i++));
                kind = (kind + 1) % 4;
                n -= k;
            }
        });
    }

    public static byte[] Request(Signal s, ulong seed, int items, int resources = 1, int scopes = 1) => s switch
    {
        Signal.Traces => Traces(seed, items, resources, scopes),
        Signal.Metrics => Metrics(seed, items, resources, scopes),
        _ => Logs(seed, items, resources, scopes),
    };
}
