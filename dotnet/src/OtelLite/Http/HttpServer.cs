using System.Net.Security;
using System.Security.Authentication;
using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;

namespace OtelLite.Http;

public enum HttpMethod : byte { Other, Get, Post, Options }

/// <summary>A request as the handler sees it. Valid only until the handler's task completes.</summary>
public sealed class Request
{
    public HttpMethod Method;
    internal string? Peer;
    public string Path = "/";
    public string? ContentType;
    public string? ContentEncoding;
    public ReadOnlyMemory<byte> Body;
    /// <summary>Index of the address it arrived on (0 = primary, then AlsoListen).</summary>
    public int Listener;
    /// <summary>The request line and headers, for handlers that need other headers.</summary>
    public ReadOnlyMemory<byte> RawHead;
}

public sealed class Response
{
    public int Status = 200;
    public string? ContentType;
    public ReadOnlyMemory<byte> Body;
    public string? ExtraHeaders; // complete "Name: value\r\n" lines

    internal void Reset()
    {
        Status = 200;
        ContentType = null;
        Body = default;
        ExtraHeaders = null;
    }
}

public delegate ValueTask RequestHandler(Request request, Response response);

public sealed class HttpServerOptions
{
    public IPEndPoint Endpoint { get; set; } = new(IPAddress.Loopback, 4318);
    /// <summary>More addresses served by the same server (e.g. the OTLP/gRPC port).</summary>
    public List<IPEndPoint> AlsoListen { get; set; } = [];
    internal List<SslServerAuthenticationOptions?> Tls { get; } = [];
    internal List<long> Limits { get; } = [];
    internal bool CapturePeer;
    internal List<bool> CaptureMetadata { get; } = [];
    public long MaxBodyBytes { get; set; } = 20L << 20;
    public int MaxHeadBytes { get; set; } = 64 * 1024;
    public TimeSpan IdleTimeout { get; set; } = TimeSpan.FromSeconds(120);
}

/// <summary>
/// Minimal HTTP/1.1 server on raw sockets, built for OTLP/HTTP (a port of cpp/src/http_server.cpp).
/// <list type="bullet">
/// <item>Kestrel reads sockets in 4 KiB blocks (about 10 syscalls for a 38 KB OTLP request) and cost
/// 62 us of CPU per request in the benchmark. This server waits for data with a zero-byte read (no
/// buffer held while idle), then reads the request in one large receive.</item>
/// <item>Known paths, content types and encodings map to cached strings and the 200 response is
/// precomputed, so the hot path does not allocate.</item>
/// <item>Supports keep-alive, pipelining, chunked bodies, Expect: 100-continue, lingering close
/// after errors, idle timeouts and graceful stop.</item>
/// </list>
/// </summary>
public sealed class HttpServer : IAsyncDisposable
{
    private const int InitialBuffer = 64 * 1024;
    private static readonly TimeSpan LingerTime = TimeSpan.FromSeconds(2);

    private readonly HttpServerOptions _o;
    private readonly RequestHandler _handler;
    private readonly ConcurrentDictionary<Connection, byte> _conns = new();
    private readonly List<Socket> _listeners = [];
    private readonly List<Task> _acceptLoops = [];
    private volatile bool _stopping;

    public HttpServer(HttpServerOptions options, RequestHandler handler)
    {
        _o = options;
        _handler = handler;
    }

    public int Port { get; private set; }
    /// <summary>Bound ports: the primary endpoint first, then AlsoListen.</summary>
    public List<int> Ports { get; } = [];
    public int ConnectionCount => _conns.Count;
    /// <summary>Enables HTTP/2 (h2c) for gRPC: connections that open with the HTTP/2 preface go here.</summary>
    public Http2.GrpcHandler? Grpc { get; set; }

    public void Start()
    {
        foreach (IPEndPoint ep in new[] { _o.Endpoint }.Concat(_o.AlsoListen))
        {
            var s = new Socket(ep.AddressFamily, SocketType.Stream, ProtocolType.Tcp);
            s.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, true);
            s.Bind(ep);
            s.Listen(4096);
            _listeners.Add(s);
            Ports.Add(((IPEndPoint)s.LocalEndPoint!).Port);
        }
        Port = Ports[0];
        for (int i = 0; i < _listeners.Count; i++)
        {
            int index = i;
            _acceptLoops.Add(Task.Run(() => AcceptLoop(_listeners[index], index)));
        }
    }

    private async Task AcceptLoop(Socket listener, int index)
    {
        while (!_stopping)
        {
            Socket s;
            try
            {
                s = await listener.AcceptAsync();
            }
            catch (Exception) when (_stopping)
            {
                return;
            }
            catch (SocketException e) when (e.SocketErrorCode is SocketError.TooManyOpenSockets or SocketError.NoBufferSpaceAvailable)
            {
                await Task.Delay(50);
                continue;
            }
            s.NoDelay = true;
            var c = new Connection(this, s, index);
            _conns.TryAdd(c, 0);
            c.Task = c.RunAsync();
        }
    }

    /// <summary>Closes connections idle past the timeout. Call about once a second.</summary>
    public void Sweep()
    {
        long now = Stopwatch.GetTimestamp();
        long idle = (long)(_o.IdleTimeout.TotalSeconds * Stopwatch.Frequency);
        foreach (Connection c in _conns.Keys)
            if (!c.Busy && now - Volatile.Read(ref c.LastActive) > idle) c.Abort();
    }

    /// <summary>Stops accepting, lets in-flight requests finish, then closes every connection.</summary>
    public async Task StopAsync(TimeSpan timeout)
    {
        if (_stopping) return;
        _stopping = true;
        foreach (Socket l in _listeners) l.Dispose();
        await Task.WhenAll(_acceptLoops);
        foreach (Connection c in _conns.Keys)
            if (!c.Busy) c.Abort(); // waiting for the next request: nothing in flight
        Task all = Task.WhenAll(_conns.Keys.Select(c => c.Task ?? Task.CompletedTask));
        if (await Task.WhenAny(all, Task.Delay(timeout)) != all)
            foreach (Connection c in _conns.Keys) c.Abort();
        await all.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
    }

    public async ValueTask DisposeAsync() => await StopAsync(TimeSpan.FromSeconds(5));

    // ---- one connection ----

    private sealed class Connection(HttpServer server, Socket socket, int listener)
    {
        private readonly Request _req = new();
        private SslStream? _tls;
        private long MaxBody => listener < server._o.Limits.Count ? server._o.Limits[listener] : server._o.MaxBodyBytes;
        private readonly Response _resp = new();
        private byte[]? _buf;  // unprocessed bytes live in [_start, _end)
        private int _start, _end;
        private byte[]? _chunked;
        private bool _continueSent; // "100 Continue" already sent for the request being received
        private bool _sniffed;      // protocol decided: HTTP/1.1, or HTTP/2 after the preface
        private Http2.H2Session? _h2;
        private ArrayBufferWriter<byte>? _h2out;
        public Task? Task;
        public volatile bool Busy;
        public long LastActive = Stopwatch.GetTimestamp();

        public void Abort()
        {
            try
            {
                socket.Dispose();
            }
            catch (ObjectDisposedException)
            {
            }
        }

        public async Task RunAsync()
        {
            try
            {
                if (server._o.CapturePeer && socket.RemoteEndPoint is IPEndPoint endpoint)
                    _req.Peer = endpoint.Address.ToString();
                if (listener < server._o.Tls.Count && server._o.Tls[listener] is { } options)
                {
                    _tls = new SslStream(new NetworkStream(socket));
                    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
                    await _tls.AuthenticateAsServerAsync(options, timeout.Token);
                }
                while (!server._stopping)
                {
                    if (_start == _end)
                    {
                        // Nothing buffered: give the buffer back and wait for data without one.
                        ReturnBuffer();
                        Busy = false;
                        if (server._stopping) break;
                        if (_tls == null && await socket.ReceiveAsync(Memory<byte>.Empty, SocketFlags.None) < 0) break;
                    }
                    Busy = _tls == null || _start != _end;
                    _buf ??= ArrayPool<byte>.Shared.Rent(InitialBuffer);
                    if (_end == _buf.Length) MakeRoom(_buf.Length * 2L);
                    int n = _tls == null ? await socket.ReceiveAsync(_buf.AsMemory(_end), SocketFlags.None)
                                         : await _tls.ReadAsync(_buf.AsMemory(_end));
                    if (n == 0) break; // peer closed
                    Busy = true;
                    _end += n;
                    Volatile.Write(ref LastActive, Stopwatch.GetTimestamp());
                    if (!_sniffed)
                    {
                        // HTTP/2 with prior knowledge (how OTLP/gRPC clients connect) opens with a fixed
                        // preface no HTTP/1.1 request can start with, so one port serves both.
                        int k = Math.Min(_end - _start, Http2.Frames.Preface.Length);
                        if (server.Grpc != null && _buf.AsSpan(_start, k).SequenceEqual(Http2.Frames.Preface[..k]))
                        {
                            if (k < Http2.Frames.Preface.Length) continue; // wait for the rest of the preface
                            _h2 = new Http2.H2Session(server.Grpc, MaxBody, listener,
                                listener < server._o.CaptureMetadata.Count && server._o.CaptureMetadata[listener], _req.Peer);
                            _h2out = new ArrayBufferWriter<byte>(4096);
                            Http2.H2Session.ServerPreface(_h2out);
                            _start += Http2.Frames.Preface.Length;
                        }
                        _sniffed = true;
                    }
                    if (!await (_h2 != null ? ProcessH2Async() : ProcessAsync())) break;
                }
            }
            catch (Exception e) when (e is AuthenticationException or SocketException or ObjectDisposedException or IOException or OperationCanceledException)
            {
            }
            finally
            {
                _tls?.Dispose();
                socket.Dispose();
                ReturnBuffer(force: true);
                if (_chunked != null) ArrayPool<byte>.Shared.Return(_chunked);
                _h2?.Dispose();
                server._conns.TryRemove(this, out _);
            }
        }

        private void ReturnBuffer(bool force = false)
        {
            if (_buf == null || (!force && _start != _end)) return;
            ArrayPool<byte>.Shared.Return(_buf);
            _buf = null;
            _start = _end = 0;
        }

        // Ensures the buffer can hold `total` bytes from _start, compacting or growing it.
        private void MakeRoom(long total)
        {
            if (total > int.MaxValue) total = int.MaxValue;
            int used = _end - _start;
            if (_buf!.Length >= total && _start > 0)
            {
                Buffer.BlockCopy(_buf, _start, _buf, 0, used);
            }
            else if (_buf.Length < total || _start > 0)
            {
                byte[] nb = ArrayPool<byte>.Shared.Rent((int)Math.Max(total, used));
                Buffer.BlockCopy(_buf, _start, nb, 0, used);
                ArrayPool<byte>.Shared.Return(_buf);
                _buf = nb;
            }
            _start = 0;
            _end = used;
        }

        /// <summary>HTTP/2: handles every complete frame buffered and sends what it produced. False: close.</summary>
        private async ValueTask<bool> ProcessH2Async()
        {
            int used = await _h2!.ProcessAsync(_buf.AsMemory(_start, _end - _start), _h2out!);
            if (_h2out!.WrittenCount > 0)
            {
                await SendAllAsync(_h2out.WrittenMemory);
                _h2out.ResetWrittenCount();
            }
            if (used < 0) return false; // connection error: GOAWAY sent
            _start += used;
            if (_start == _end) _start = _end = 0;
            else if (_end - _start >= 9)
            {
                ReadOnlySpan<byte> h = _buf.AsSpan(_start, 9);
                int need = 9 + ((h[0] << 16) | (h[1] << 8) | h[2]);
                if (_buf!.Length - _start < need) MakeRoom(need); // room for the whole frame
            }
            return true;
        }

        /// <summary>Handles every complete request buffered. False: close the connection.</summary>
        private async ValueTask<bool> ProcessAsync()
        {
            while (_start < _end)
            {
                Head h;
                HeadParse r = Parser.ParseHead(_buf.AsSpan(_start, _end - _start), server._o.MaxHeadBytes, out h);
                if (r == HeadParse.Incomplete)
                {
                    if (_end - _start >= _buf!.Length / 2) MakeRoom(_buf.Length * 2L);
                    return true;
                }
                if (r != HeadParse.Ok) return await FailAsync(r == HeadParse.TooLarge ? 431 : r == HeadParse.Unsupported ? 501 : 400);
                if (!h.Chunked && h.ContentLength > MaxBody) return await FailAsync(413);

                ReadOnlyMemory<byte> body;
                int total;
                if (h.Chunked)
                {
                    ReadOnlySpan<byte> rest = _buf.AsSpan(_start + h.HeadSize, _end - _start - h.HeadSize);
                    ChunkParse cr = Parser.DecodeChunked(rest, MaxBody, null, out _, out int consumed);
                    if (cr == ChunkParse.Incomplete)
                    {
                        await SendContinueAsync(h);
                        if (_end == _buf!.Length) MakeRoom(_buf.Length * 2L);
                        return true;
                    }
                    if (cr != ChunkParse.Ok) return await FailAsync(cr == ChunkParse.TooLarge ? 413 : 400);
                    if (_chunked == null || _chunked.Length < consumed) // decoded size <= encoded size
                    {
                        if (_chunked != null) ArrayPool<byte>.Shared.Return(_chunked);
                        _chunked = ArrayPool<byte>.Shared.Rent(Math.Max(consumed, 4096));
                    }
                    Parser.DecodeChunked(rest, MaxBody, _chunked, out int len, out consumed);
                    body = _chunked.AsMemory(0, len);
                    total = h.HeadSize + consumed;
                }
                else
                {
                    long needed = h.HeadSize + Math.Max(0, h.ContentLength);
                    if (_end - _start < needed)
                    {
                        await SendContinueAsync(h);
                        if (_buf!.Length - _start < needed) MakeRoom(needed); // one buffer for the whole body
                        return true;
                    }
                    body = _buf.AsMemory(_start + h.HeadSize, (int)Math.Max(0, h.ContentLength));
                    total = (int)needed;
                }

                Parser.Describe(_buf.AsSpan(_start, h.HeadSize), h, _req);
                _req.Body = body;
                _req.Listener = listener;
                _req.RawHead = _buf.AsMemory(_start, h.HeadSize);
                _resp.Reset();
                await server._handler(_req, _resp);
                await SendResponseAsync(_resp, h.KeepAlive);
                _continueSent = false;
                _start += total;
                if (_start == _end) _start = _end = 0;
                if (!h.KeepAlive) return false;
            }
            return true;
        }

        private ValueTask SendContinueAsync(in Head h)
        {
            if (!h.ExpectContinue || _continueSent) return ValueTask.CompletedTask;
            _continueSent = true;
            return SendAllAsync(Responses.Continue);
        }

        private async ValueTask SendResponseAsync(Response resp, bool keepAlive)
        {
            if (resp.Status == 200 && resp.Body.IsEmpty && resp.ExtraHeaders == null && keepAlive &&
                ReferenceEquals(resp.ContentType, Responses.Protobuf))
            {
                await SendAllAsync(Responses.OkProtobuf); // the hot path: a precomputed response
                return;
            }
            byte[] head = Responses.Head(resp.Status, resp.ContentType, resp.Body.Length, keepAlive, resp.ExtraHeaders);
            await SendAllAsync(head);
            if (!resp.Body.IsEmpty) await SendAllAsync(resp.Body);
        }

        private async ValueTask SendAllAsync(ReadOnlyMemory<byte> data)
        {
            if (_tls != null)
            {
                await _tls.WriteAsync(data);
                return;
            }
            while (!data.IsEmpty)
            {
                int n = await socket.SendAsync(data, SocketFlags.None);
                if (n <= 0) throw new IOException("send failed");
                data = data[n..];
            }
        }

        /// <summary>Sends an error and closes, first draining input so the close does not reset the connection.</summary>
        private async ValueTask<bool> FailAsync(int status)
        {
            byte[] reason = Encoding.ASCII.GetBytes(Responses.Reason(status));
            await SendAllAsync(Responses.Head(status, "text/plain", reason.Length, keepAlive: false, null));
            await SendAllAsync(reason);
            _start = _end = 0;
            if (_tls != null) return false;
            try
            {
                socket.Shutdown(SocketShutdown.Send);
                byte[] drain = _buf ?? ArrayPool<byte>.Shared.Rent(InitialBuffer);
                _buf = drain;
                using var cts = new CancellationTokenSource(LingerTime);
                while (await socket.ReceiveAsync(drain, SocketFlags.None, cts.Token) > 0)
                {
                }
            }
            catch (Exception e) when (e is SocketException or OperationCanceledException or ObjectDisposedException)
            {
            }
            return false;
        }
    }
}

internal enum HeadParse { Incomplete, Ok, Bad, TooLarge, Unsupported }

internal enum ChunkParse { Incomplete, Ok, Bad, TooLarge }

internal struct Head
{
    public int HeadSize;
    public long ContentLength;
    public bool Chunked, ExpectContinue, KeepAlive;
}

/// <summary>HTTP/1.1 request-head and chunked-body parsing (a port of cpp/src/http.cpp).</summary>
internal static class Parser
{
    private static ReadOnlySpan<byte> Crlf => "\r\n"u8;
    private static ReadOnlySpan<byte> HeadEnd => "\r\n\r\n"u8;

    public static HeadParse ParseHead(ReadOnlySpan<byte> buf, int maxHead, out Head h)
    {
        h = default;
        int lim = Math.Min(buf.Length, maxHead);
        int end = buf[..lim].IndexOf(HeadEnd);
        if (end < 0) return buf.Length >= maxHead ? HeadParse.TooLarge : HeadParse.Incomplete;
        h.HeadSize = end + 4;
        ReadOnlySpan<byte> head = buf[..(end + 2)]; // every line, each ending in CRLF
        int eol = head.IndexOf(Crlf);
        ReadOnlySpan<byte> line = head[..eol];
        int sp1 = line.IndexOf((byte)' ');
        if (sp1 <= 0) return HeadParse.Bad;
        int sp2 = line[(sp1 + 1)..].IndexOf((byte)' ');
        if (sp2 <= 0) return HeadParse.Bad;
        ReadOnlySpan<byte> version = line[(sp1 + 1 + sp2 + 1)..];
        int minor;
        if (version.SequenceEqual("HTTP/1.1"u8)) minor = 1;
        else if (version.SequenceEqual("HTTP/1.0"u8)) minor = 0;
        else return HeadParse.Bad;

        h.ContentLength = -1;
        bool connClose = false, connKeep = false;
        ReadOnlySpan<byte> rest = head[(eol + 2)..];
        while (!rest.IsEmpty)
        {
            int le = rest.IndexOf(Crlf);
            if (le < 0) return HeadParse.Bad;
            ReadOnlySpan<byte> hl = rest[..le];
            rest = rest[(le + 2)..];
            if (hl.IsEmpty || hl[0] is (byte)' ' or (byte)'\t') return HeadParse.Bad; // obsolete line folding
            int colon = hl.IndexOf((byte)':');
            if (colon <= 0) return HeadParse.Bad;
            ReadOnlySpan<byte> name = hl[..colon];
            if (name.IndexOfAny((byte)' ', (byte)'\t') >= 0) return HeadParse.Bad;
            ReadOnlySpan<byte> value = hl[(colon + 1)..].Trim(" \t"u8);
            if (Ascii.EqualsIgnoreCase(name, "content-length"u8))
            {
                if (!TryParseLength(value, out long v) || (h.ContentLength >= 0 && h.ContentLength != v)) return HeadParse.Bad;
                h.ContentLength = v;
            }
            else if (Ascii.EqualsIgnoreCase(name, "transfer-encoding"u8))
            {
                if (!Ascii.EqualsIgnoreCase(value, "chunked"u8)) return HeadParse.Unsupported;
                h.Chunked = true;
            }
            else if (Ascii.EqualsIgnoreCase(name, "connection"u8))
            {
                connClose |= HasToken(value, "close"u8);
                connKeep |= HasToken(value, "keep-alive"u8);
            }
            else if (Ascii.EqualsIgnoreCase(name, "expect"u8))
            {
                if (!Ascii.EqualsIgnoreCase(value, "100-continue"u8)) return HeadParse.Unsupported;
                h.ExpectContinue = minor == 1;
            }
        }
        if (h.Chunked && h.ContentLength >= 0) return HeadParse.Bad; // request smuggling guard
        h.KeepAlive = minor == 1 ? !connClose : connKeep && !connClose;
        return HeadParse.Ok;
    }

    private static bool TryParseLength(ReadOnlySpan<byte> s, out long v)
    {
        v = 0;
        if (s.IsEmpty || s.Length > 15) return false;
        foreach (byte c in s)
        {
            if (c is < (byte)'0' or > (byte)'9') return false;
            v = v * 10 + (c - '0');
        }
        return true;
    }

    private static bool HasToken(ReadOnlySpan<byte> value, ReadOnlySpan<byte> token)
    {
        foreach (Range r in value.Split((byte)','))
            if (Ascii.EqualsIgnoreCase(value[r].Trim(" \t"u8), token)) return true;
        return false;
    }

    /// <summary>Decodes a chunked body into <paramref name="output"/>, or only checks completeness when it is null.</summary>
    public static ChunkParse DecodeChunked(ReadOnlySpan<byte> p, long maxBody, byte[]? output, out int written, out int consumed)
    {
        written = consumed = 0;
        int q = 0;
        long total = 0;
        while (true)
        {
            int eol = p[q..].IndexOf(Crlf);
            if (eol < 0) return p.Length - q > 1024 ? ChunkParse.Bad : ChunkParse.Incomplete;
            if (eol > 1024) return ChunkParse.Bad;
            ReadOnlySpan<byte> line = p.Slice(q, eol);
            long size = 0;
            int digits = 0;
            for (; digits < line.Length; digits++)
            {
                int v = HexValue(line[digits]);
                if (v < 0) break;
                if (digits >= 15) return ChunkParse.Bad;
                size = size * 16 + v;
            }
            if (digits == 0) return ChunkParse.Bad;
            ReadOnlySpan<byte> ext = line[digits..].TrimStart(" \t"u8);
            if (!ext.IsEmpty && ext[0] != (byte)';') return ChunkParse.Bad;
            q += eol + 2;
            if (size == 0)
            {
                while (true) // trailers end with an empty line
                {
                    int t = p[q..].IndexOf(Crlf);
                    if (t < 0) return p.Length - q > 8192 ? ChunkParse.Bad : ChunkParse.Incomplete;
                    q += t + 2;
                    if (t == 0)
                    {
                        consumed = q;
                        return ChunkParse.Ok;
                    }
                    if (t > 8192) return ChunkParse.Bad;
                }
            }
            total += size;
            if (total > maxBody) return ChunkParse.TooLarge;
            if (p.Length - q < size + 2) return ChunkParse.Incomplete;
            if (p[q + (int)size] != (byte)'\r' || p[q + (int)size + 1] != (byte)'\n') return ChunkParse.Bad;
            if (output != null) p.Slice(q, (int)size).CopyTo(output.AsSpan(written));
            written += (int)size;
            q += (int)size + 2;
        }
    }

    private static int HexValue(byte c) => c switch
    {
        >= (byte)'0' and <= (byte)'9' => c - '0',
        >= (byte)'a' and <= (byte)'f' => c - 'a' + 10,
        >= (byte)'A' and <= (byte)'F' => c - 'A' + 10,
        _ => -1,
    };

    /// <summary>Fills method, path, content type and encoding, using cached strings for known values.</summary>
    public static void Describe(ReadOnlySpan<byte> head, in Head h, Request req)
    {
        int eol = head.IndexOf(Crlf);
        ReadOnlySpan<byte> line = head[..eol];
        int sp1 = line.IndexOf((byte)' ');
        ReadOnlySpan<byte> method = line[..sp1];
        ReadOnlySpan<byte> target = line[(sp1 + 1)..];
        target = target[..target.IndexOf((byte)' ')];
        int q = target.IndexOf((byte)'?');
        if (q >= 0) target = target[..q];
        req.Method = method.SequenceEqual("POST"u8) ? HttpMethod.Post : method.SequenceEqual("GET"u8) ? HttpMethod.Get :
            method.SequenceEqual("OPTIONS"u8) ? HttpMethod.Options : HttpMethod.Other;
        req.Path = Strings.Path(target);
        req.ContentType = null;
        req.ContentEncoding = null;
        ReadOnlySpan<byte> rest = head[(eol + 2)..];
        while (!rest.IsEmpty)
        {
            int le = rest.IndexOf(Crlf);
            if (le <= 0) break;
            ReadOnlySpan<byte> hl = rest[..le];
            rest = rest[(le + 2)..];
            int colon = hl.IndexOf((byte)':');
            ReadOnlySpan<byte> name = hl[..colon];
            ReadOnlySpan<byte> value = hl[(colon + 1)..].Trim(" \t"u8);
            if (Ascii.EqualsIgnoreCase(name, "content-type"u8)) req.ContentType = Strings.ContentType(value);
            else if (Ascii.EqualsIgnoreCase(name, "content-encoding"u8)) req.ContentEncoding = Strings.Encoding(value);
        }
    }
}

/// <summary>Cached strings for the values OTLP clients send, so requests do not allocate.</summary>
internal static class Strings
{
    public const string Traces = "/v1/traces", Metrics = "/v1/metrics", Logs = "/v1/logs";

    public static string Path(ReadOnlySpan<byte> p) =>
        p.SequenceEqual("/v1/traces"u8) ? Traces :
        p.SequenceEqual("/v1/metrics"u8) ? Metrics :
        p.SequenceEqual("/v1/logs"u8) ? Logs : System.Text.Encoding.ASCII.GetString(p);

    public static string ContentType(ReadOnlySpan<byte> v) =>
        Ascii.EqualsIgnoreCase(v, "application/x-protobuf"u8) ? Responses.Protobuf :
        Ascii.EqualsIgnoreCase(v, "application/json"u8) ? "application/json" : System.Text.Encoding.ASCII.GetString(v);

    public static string Encoding(ReadOnlySpan<byte> v) =>
        Ascii.EqualsIgnoreCase(v, "gzip"u8) ? "gzip" :
        Ascii.EqualsIgnoreCase(v, "identity"u8) ? "identity" : System.Text.Encoding.ASCII.GetString(v);
}

internal static class Responses
{
    public const string Protobuf = "application/x-protobuf";
    public static readonly byte[] Continue = "HTTP/1.1 100 Continue\r\n\r\n"u8.ToArray();
    public static readonly byte[] OkProtobuf =
        "HTTP/1.1 200 OK\r\nContent-Type: application/x-protobuf\r\nContent-Length: 0\r\n\r\n"u8.ToArray();

    public static byte[] Head(int status, string? contentType, int length, bool keepAlive, string? extra)
    {
        var sb = new StringBuilder(160);
        sb.Append("HTTP/1.1 ").Append(status).Append(' ').Append(Reason(status)).Append("\r\n");
        if (contentType != null) sb.Append("Content-Type: ").Append(contentType).Append("\r\n");
        sb.Append("Content-Length: ").Append(length).Append("\r\n");
        if (!keepAlive) sb.Append("Connection: close\r\n");
        if (extra != null) sb.Append(extra);
        sb.Append("\r\n");
        return System.Text.Encoding.ASCII.GetBytes(sb.ToString());
    }

    public static string Reason(int status) => status switch
    {
        200 => "OK",
        204 => "No Content",
        401 => "Unauthorized",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        413 => "Payload Too Large",
        415 => "Unsupported Media Type",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        501 => "Not Implemented",
        503 => "Service Unavailable",
        _ => "Unknown",
    };
}
