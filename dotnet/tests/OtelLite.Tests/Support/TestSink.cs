using System.IO.Compression;
using System.Net;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using OtelLite.Proto;

namespace OtelLite.Tests;

/// <summary>In-process fake OTLP backend: fully validates what it receives, counts items, can fail on purpose.</summary>
public sealed class TestSink : IAsyncDisposable
{
    private WebApplication? _app;
    private int _failLeft;
    public int FailStatus { get; init; } = 503;
    public int FailFirst { get; init; }
    public int DelayMs { get; init; }
    public long Requests, Ok, Failed, Invalid, MaxItems, Tagged, Json;
    /// <summary>Requests per compression, indexed by <see cref="Codec"/>.</summary>
    public readonly long[] ByCodec = new long[7];
    public readonly long[] Items = new long[Otlp.SignalCount];
    public int Port { get; private set; }
    /// <summary>OTLP/gRPC endpoint (Kestrel's HTTP/2, an independent implementation to test the exporter against).</summary>
    public int GrpcPort { get; private set; }

    public async Task StartAsync()
    {
        _failLeft = FailFirst;
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { Args = [] });
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(k =>
        {
            k.Limits.MaxRequestBodySize = 256L << 20;
            k.Listen(IPAddress.Loopback, 0, lo => lo.Protocols = HttpProtocols.Http1);
            k.Listen(IPAddress.Loopback, 0, lo => lo.Protocols = HttpProtocols.Http2);
        });
        _app = builder.Build();
        _app.Run(Handle);
        await _app.StartAsync();
        var ports = _app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses
            .Select(a => new Uri(a).Port).ToArray();
        (Port, GrpcPort) = (ports[0], ports[1]);
    }

    private async Task Handle(HttpContext ctx)
    {
        if (ctx.Request.Protocol == "HTTP/2")
        {
            await HandleGrpc(ctx);
            return;
        }
        if (!Otlp.TryGetSignal(ctx.Request.Path.Value, out Signal s))
        {
            ctx.Response.StatusCode = 404;
            return;
        }
        Interlocked.Increment(ref Requests);
        if (ctx.Request.Headers["x-test"] == "yes") Interlocked.Increment(ref Tagged);
        if (DelayMs > 0) await Task.Delay(DelayMs);
        using var ms = new MemoryStream();
        await ctx.Request.Body.CopyToAsync(ms);
        if (Volatile.Read(ref _failLeft) > 0 && Interlocked.Decrement(ref _failLeft) >= 0)
        {
            Interlocked.Increment(ref Failed);
            ctx.Response.StatusCode = FailStatus;
            return;
        }
        byte[] body = ms.ToArray();
        string? enc = ctx.Request.Headers.ContentEncoding.ToString();
        if (!Codecs.FromHttp(enc, out Codec codec) || !Decode(codec, ref body))
        {
            Interlocked.Increment(ref Invalid);
            ctx.Response.StatusCode = 400;
            return;
        }
        Interlocked.Increment(ref ByCodec[(int)codec]);
        bool json = (ctx.Request.ContentType ?? "").StartsWith("application/json", StringComparison.OrdinalIgnoreCase);
        if (json)
        {
            Interlocked.Increment(ref Json);
            if (!OtlpJson.TryToProto(s, body, 256L << 20, out byte[] pb, out int pn, out string? jerr))
            {
                Interlocked.Increment(ref Invalid);
                Console.Error.WriteLine($"sink: invalid JSON: {jerr}");
                ctx.Response.StatusCode = 400;
                return;
            }
            body = pb.AsSpan(0, pn).ToArray();
            System.Buffers.ArrayPool<byte>.Shared.Return(pb);
        }
        var resources = new List<ResourceEntry>();
        if (!Otlp.ParseRequest(s, body, resources, out long items, out string? err))
        {
            Interlocked.Increment(ref Invalid);
            Console.Error.WriteLine($"sink: invalid request: {err}");
            ctx.Response.StatusCode = 400;
            return;
        }
        Interlocked.Increment(ref Ok);
        Interlocked.Add(ref Items[(int)s], items);
        long cur;
        while (items > (cur = Interlocked.Read(ref MaxItems)) && Interlocked.CompareExchange(ref MaxItems, items, cur) != cur)
        {
        }
        ctx.Response.ContentType = json ? "application/json" : "application/x-protobuf";
        if (json) await ctx.Response.Body.WriteAsync("{}"u8.ToArray());
    }

    private static bool Decode(Codec codec, ref byte[] body)
    {
        if (codec == Codec.None) return true;
        if (!Codecs.TryDecompress(codec, body, 256L << 20, out byte[] o, out int n, out string? err))
        {
            Console.Error.WriteLine($"sink: undecodable {Codecs.Name(codec)} body: {err}");
            return false;
        }
        body = o.AsSpan(0, n).ToArray();
        System.Buffers.ArrayPool<byte>.Shared.Return(o);
        return true;
    }

    private async Task HandleGrpc(HttpContext ctx)
    {
        ctx.Response.ContentType = "application/grpc";
        if (!OtelLite.Http2.Grpc.TryGetSignal(ctx.Request.Path.Value ?? "", out Signal s))
        {
            ctx.Response.AppendTrailer("grpc-status", "12");
            return;
        }
        Interlocked.Increment(ref Requests);
        if (ctx.Request.Headers["x-test"] == "yes") Interlocked.Increment(ref Tagged);
        using var ms = new MemoryStream();
        await ctx.Request.Body.CopyToAsync(ms);
        if (Volatile.Read(ref _failLeft) > 0 && Interlocked.Decrement(ref _failLeft) >= 0)
        {
            Interlocked.Increment(ref Failed);
            ctx.Response.AppendTrailer("grpc-status", FailStatus == 400 ? "3" : "14");
            return;
        }
        byte[] framed = ms.ToArray();
        byte[] body = framed.AsSpan(5).ToArray();
        Codec gcodec = Codec.None;
        if (framed[0] == 1 && (!Codecs.FromGrpc(ctx.Request.Headers["grpc-encoding"].ToString(), out gcodec) || !Decode(gcodec, ref body)))
        {
            Interlocked.Increment(ref Invalid);
            ctx.Response.AppendTrailer("grpc-status", "3");
            return;
        }
        Interlocked.Increment(ref ByCodec[(int)gcodec]);
        if (!Otlp.ParseRequest(s, body, new List<ResourceEntry>(), out long items, out string? err))
        {
            Interlocked.Increment(ref Invalid);
            Console.Error.WriteLine($"sink: invalid gRPC request: {err}");
            ctx.Response.AppendTrailer("grpc-status", "3");
            return;
        }
        Interlocked.Increment(ref Ok);
        Interlocked.Add(ref Items[(int)s], items);
        long cur;
        while (items > (cur = Interlocked.Read(ref MaxItems)) && Interlocked.CompareExchange(ref MaxItems, items, cur) != cur)
        {
        }
        await ctx.Response.Body.WriteAsync(new byte[5]); // empty Export*ServiceResponse
        ctx.Response.AppendTrailer("grpc-status", "0");
    }

    public async ValueTask DisposeAsync()
    {
        if (_app != null)
        {
            await _app.StopAsync();
            await _app.DisposeAsync();
        }
    }
}
