using System.Buffers;
using System.Buffers.Binary;
using System.Text;
using OtelLite.Proto;

namespace OtelLite.Http2;

// HTTP/2 (RFC 9113) and HPACK (RFC 7541) for OTLP/gRPC over cleartext with prior knowledge.
// A port of cpp/src/h2.cpp and cpp/src/hpack.cpp.

public sealed class GrpcRequest
{
    public string Path = "";
    public string? Metadata;
    internal string? Peer;
    public string? Encoding;  // grpc-encoding
    public bool Compressed;   // the message's compressed flag
    public ReadOnlyMemory<byte> Message;
    /// <summary>Index of the server address the call arrived on.</summary>
    public int Listener;
}

public sealed class GrpcResponse
{
    public int Status;        // gRPC status code
    public string? Message;   // grpc-message (errors)

    internal void Reset()
    {
        Status = 0;
        Message = null;
    }
}

public delegate ValueTask GrpcHandler(GrpcRequest request, GrpcResponse response);

public static class Grpc
{
    public const int Ok = 0, Cancelled = 1, Unknown = 2, InvalidArgument = 3, DeadlineExceeded = 4, PermissionDenied = 7,
        ResourceExhausted = 8, Aborted = 10, OutOfRange = 11, Unimplemented = 12, Internal = 13, Unavailable = 14,
        DataLoss = 15, Unauthenticated = 16;

    public static string ExportPath(Signal s) => s switch
    {
        Signal.Traces => "/opentelemetry.proto.collector.trace.v1.TraceService/Export",
        Signal.Metrics => "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export",
        Signal.Profiles => "/opentelemetry.proto.collector.profiles.v1development.ProfilesService/Export",
        _ => "/opentelemetry.proto.collector.logs.v1.LogsService/Export",
    };

    public static bool TryGetSignal(string path, out Signal s)
    {
        for (Signal x = 0; (int)x < Otlp.SignalCount; x++)
            if (path == ExportPath(x))
            {
                s = x;
                return true;
            }
        s = default;
        return false;
    }

    /// <summary>Retryable per the OTLP spec (RESOURCE_EXHAUSTED only with RetryInfo: callers decide).</summary>
    public static bool Retryable(int status) => status is < 0 or Cancelled or DeadlineExceeded or Aborted or OutOfRange or Unavailable or DataLoss;

    public static string PercentEncode(string s)
    {
        var sb = new StringBuilder(s.Length);
        foreach (byte b in Encoding.UTF8.GetBytes(s))
            if (b is >= 0x20 and <= 0x7E and not (byte)'%') sb.Append((char)b);
            else sb.Append('%').Append(b.ToString("X2"));
        return sb.ToString();
    }

    public static string PercentDecode(string s)
    {
        if (!s.Contains('%')) return s;
        var bytes = new List<byte>(s.Length);
        for (int i = 0; i < s.Length; i++)
        {
            if (s[i] == '%' && i + 2 < s.Length && Uri.IsHexDigit(s[i + 1]) && Uri.IsHexDigit(s[i + 2]))
            {
                bytes.Add(Convert.ToByte(s.Substring(i + 1, 2), 16));
                i += 2;
            }
            else bytes.Add((byte)s[i]);
        }
        return Encoding.UTF8.GetString(bytes.ToArray());
    }
}

public static class Hpack
{
    private sealed class Node
    {
        public readonly int[] Child = [-1, -1];
        public int Sym = -1;
    }

    private static readonly List<Node> Tree = BuildTree();

    private static List<Node> BuildTree()
    {
        var nodes = new List<Node> { new() };
        for (int sym = 0; sym < 257; sym++)
        {
            uint code = HpackTables.Codes[sym];
            int len = HpackTables.Lengths[sym];
            int n = 0;
            for (int i = len - 1; i >= 0; i--)
            {
                int bit = (int)((code >> i) & 1);
                if (nodes[n].Child[bit] < 0)
                {
                    nodes[n].Child[bit] = nodes.Count;
                    nodes.Add(new Node());
                }
                n = nodes[n].Child[bit];
            }
            nodes[n].Sym = sym;
        }
        return nodes;
    }

    public static bool DecodeInt(ReadOnlySpan<byte> b, ref int pos, int prefixBits, out ulong value)
    {
        value = 0;
        if (pos >= b.Length) return false;
        ulong maxPrefix = (1UL << prefixBits) - 1;
        ulong v = b[pos++] & maxPrefix;
        if (v < maxPrefix)
        {
            value = v;
            return true;
        }
        for (int shift = 0; shift <= 56; shift += 7)
        {
            if (pos >= b.Length) return false;
            byte x = b[pos++];
            v += (ulong)(x & 0x7F) << shift;
            if ((x & 0x80) == 0)
            {
                value = v;
                return true;
            }
        }
        return false;
    }

    public static bool HuffmanDecode(ReadOnlySpan<byte> b, StringBuilder sb)
    {
        int node = 0, depth = 0;
        bool allOnes = true;
        foreach (byte x in b)
            for (int i = 7; i >= 0; i--)
            {
                int bit = (x >> i) & 1;
                node = Tree[node].Child[bit];
                if (node < 0) return false;
                depth++;
                allOnes &= bit == 1;
                int sym = Tree[node].Sym;
                if (sym < 0) continue;
                if (sym == 256) return false; // EOS in the data
                sb.Append((char)sym);
                node = depth = 0;
                allOnes = true;
            }
        return depth <= 7 && allOnes;
    }

    private static bool DecodeString(ReadOnlySpan<byte> b, ref int pos, StringBuilder sb, out string s)
    {
        s = "";
        if (pos >= b.Length) return false;
        bool huffman = (b[pos] & 0x80) != 0;
        if (!DecodeInt(b, ref pos, 7, out ulong len) || len > (ulong)(b.Length - pos)) return false;
        ReadOnlySpan<byte> raw = b.Slice(pos, (int)len);
        pos += (int)len;
        if (!huffman)
        {
            s = Encoding.Latin1.GetString(raw);
            return true;
        }
        sb.Clear();
        if (!HuffmanDecode(raw, sb)) return false;
        s = sb.ToString();
        return true;
    }

    public static void EncodeInt(ArrayBufferWriter<byte> w, ulong v, int prefixBits, byte flags)
    {
        ulong maxPrefix = (1UL << prefixBits) - 1;
        Span<byte> s = w.GetSpan(11);
        int n = 0;
        if (v < maxPrefix) s[n++] = (byte)(flags | v);
        else
        {
            s[n++] = (byte)(flags | maxPrefix);
            v -= maxPrefix;
            while (v >= 0x80)
            {
                s[n++] = (byte)((v & 0x7F) | 0x80);
                v >>= 7;
            }
            s[n++] = (byte)v;
        }
        w.Advance(n);
    }

    public static void EncodeString(ArrayBufferWriter<byte> w, string s)
    {
        EncodeInt(w, (ulong)s.Length, 7, 0);
        int n = Encoding.Latin1.GetBytes(s, w.GetSpan(s.Length));
        w.Advance(n);
    }

    public static void EncodeIndexed(ArrayBufferWriter<byte> w, int index) => EncodeInt(w, (ulong)index, 7, 0x80);

    public static void EncodeLiteral(ArrayBufferWriter<byte> w, int nameIndex, string value)
    {
        EncodeInt(w, (ulong)nameIndex, 4, 0);
        EncodeString(w, value);
    }

    public static void EncodeLiteral(ArrayBufferWriter<byte> w, string name, string value)
    {
        w.GetSpan(1)[0] = 0;
        w.Advance(1);
        EncodeString(w, name);
        EncodeString(w, value);
    }

    public const int Authority = 1, MethodPost = 3, Path = 4, SchemeHttp = 6, Status200 = 8, ContentType = 31, UserAgent = 58;

    /// <summary>Header-block decoder with its dynamic table (one per connection direction).</summary>
    public sealed class Decoder(int maxTableSize = 4096)
    {
        private readonly LinkedList<(string Name, string Value)> _dyn = new(); // first = newest
        private int _size, _max = maxTableSize;
        private readonly int _limit = maxTableSize;
        private readonly StringBuilder _sb = new();

        public int TableSize => _size;

        private bool Lookup(ulong index, out (string Name, string Value) h)
        {
            h = default;
            if (index == 0) return false;
            if (index <= 61)
            {
                h = HpackTables.Static[index];
                return true;
            }
            ulong d = index - 62;
            if (d >= (ulong)_dyn.Count) return false;
            var node = _dyn.First!;
            for (ulong i = 0; i < d; i++) node = node.Next!;
            h = node.Value;
            return true;
        }

        private void Evict(int target)
        {
            while (_size > target && _dyn.Last is { } last)
            {
                _size -= last.Value.Name.Length + last.Value.Value.Length + 32;
                _dyn.RemoveLast();
            }
        }

        private void Insert(string name, string value)
        {
            int sz = name.Length + value.Length + 32;
            if (sz > _max)
            {
                Evict(0);
                return;
            }
            Evict(_max - sz);
            _size += sz;
            _dyn.AddFirst((name, value));
        }

        public bool Decode(ReadOnlySpan<byte> b, List<(string Name, string Value)> output)
        {
            int pos = 0;
            bool seen = false;
            while (pos < b.Length)
            {
                byte x = b[pos];
                (string Name, string Value) h;
                ulong index;
                if ((x & 0x80) != 0)
                {
                    if (!DecodeInt(b, ref pos, 7, out index) || !Lookup(index, out h)) return false;
                    output.Add(h);
                }
                else if ((x & 0xC0) == 0x40)
                {
                    if (!DecodeInt(b, ref pos, 6, out index)) return false;
                    string name;
                    if (index == 0)
                    {
                        if (!DecodeString(b, ref pos, _sb, out name)) return false;
                    }
                    else if (Lookup(index, out var named)) name = named.Name;
                    else return false;
                    if (!DecodeString(b, ref pos, _sb, out string value)) return false;
                    Insert(name, value);
                    output.Add((name, value));
                }
                else if ((x & 0xE0) == 0x20)
                {
                    if (seen || !DecodeInt(b, ref pos, 5, out index) || index > (ulong)_limit) return false;
                    _max = (int)index;
                    Evict(_max);
                    continue;
                }
                else
                {
                    if (!DecodeInt(b, ref pos, 4, out index)) return false;
                    string name;
                    if (index == 0)
                    {
                        if (!DecodeString(b, ref pos, _sb, out name)) return false;
                    }
                    else if (Lookup(index, out var named)) name = named.Name;
                    else return false;
                    if (!DecodeString(b, ref pos, _sb, out string value)) return false;
                    output.Add((name, value));
                }
                seen = true;
            }
            return true;
        }
    }
}

/// <summary>HTTP/2 frame constants and helpers.</summary>
public static class Frames
{
    public static ReadOnlySpan<byte> Preface => "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"u8;
    public const byte Data = 0, Headers = 1, Priority = 2, RstStream = 3, Settings = 4, PushPromise = 5, Ping = 6, Goaway = 7,
        WindowUpdate = 8, Continuation = 9;
    public const byte EndStream = 0x1, Ack = 0x1, EndHeaders = 0x4, Padded = 0x8, PriorityFlag = 0x20;
    public const uint NoError = 0, ProtocolError = 1, FlowControlError = 3, FrameSizeError = 6, RefusedStream = 7, CompressionError = 9;

    public static void WriteHeader(Span<byte> b, int length, byte type, byte flags, uint stream)
    {
        b[0] = (byte)(length >> 16);
        b[1] = (byte)(length >> 8);
        b[2] = (byte)length;
        b[3] = type;
        b[4] = flags;
        BinaryPrimitives.WriteUInt32BigEndian(b[5..], stream & 0x7FFFFFFF);
    }

    public static void Append(ArrayBufferWriter<byte> w, byte type, byte flags, uint stream, ReadOnlySpan<byte> payload)
    {
        Span<byte> s = w.GetSpan(9 + payload.Length);
        WriteHeader(s, payload.Length, type, flags, stream);
        payload.CopyTo(s[9..]);
        w.Advance(9 + payload.Length);
    }

    public static void AppendSettings(ArrayBufferWriter<byte> w, params (ushort Id, uint Value)[] ps)
    {
        Span<byte> p = stackalloc byte[6 * ps.Length];
        for (int i = 0; i < ps.Length; i++)
        {
            BinaryPrimitives.WriteUInt16BigEndian(p[(i * 6)..], ps[i].Id);
            BinaryPrimitives.WriteUInt32BigEndian(p[(i * 6 + 2)..], ps[i].Value);
        }
        Append(w, Settings, 0, 0, p);
    }

    public static void AppendWindowUpdate(ArrayBufferWriter<byte> w, uint stream, uint increment)
    {
        Span<byte> p = stackalloc byte[4];
        BinaryPrimitives.WriteUInt32BigEndian(p, increment & 0x7FFFFFFF);
        Append(w, WindowUpdate, 0, stream, p);
    }

    public static void AppendRst(ArrayBufferWriter<byte> w, uint stream, uint code)
    {
        Span<byte> p = stackalloc byte[4];
        BinaryPrimitives.WriteUInt32BigEndian(p, code);
        Append(w, RstStream, 0, stream, p);
    }
}

/// <summary>Server side of one HTTP/2 connection: unary gRPC calls are handed to the handler as their request streams end.</summary>
internal sealed class H2Session(GrpcHandler handler, long maxMessage, int listener = 0, bool captureMetadata = false, string? peer = null)
{
    private const int OurMaxFrame = 1 << 20;
    private const int OurWindow = 1 << 24;
    private const int ReplenishAt = 1 << 20;
    private const int MaxConcurrentStreams = 256;
    private const int MaxHeaderBlock = 64 * 1024;

    private sealed class Stream
    {
        public uint Id;
        public string? Path, ContentType, Encoding, Metadata;
        public byte[]? Data;
        public int Length;
        public long Unacked;
        public bool TooLarge;

        public void Append(ReadOnlySpan<byte> s)
        {
            if (Data == null || Length + s.Length > Data.Length)
            {
                byte[] nb = ArrayPool<byte>.Shared.Rent(Math.Max(Length + s.Length, Data == null ? 16 * 1024 : Data.Length * 2));
                if (Data != null)
                {
                    Data.AsSpan(0, Length).CopyTo(nb);
                    ArrayPool<byte>.Shared.Return(Data);
                }
                Data = nb;
            }
            s.CopyTo(Data.AsSpan(Length));
            Length += s.Length;
        }

        public void Release()
        {
            if (Data != null) ArrayPool<byte>.Shared.Return(Data);
            Data = null;
            Length = 0;
        }
    }

    private readonly Hpack.Decoder _dec = new();
    private readonly List<Stream> _streams = [];
    private readonly List<(string Name, string Value)> _headers = [];
    private readonly GrpcRequest _req = new();
    private readonly GrpcResponse _resp = new();
    private byte[] _block = new byte[1024];
    private int _blockLen;
    private uint _contStream, _lastStream;
    private bool _contEndStream;
    private long _connUnacked;

    public static void ServerPreface(ArrayBufferWriter<byte> w)
    {
        Frames.AppendSettings(w, (3, MaxConcurrentStreams), (4, OurWindow), (5, OurMaxFrame));
        Frames.AppendWindowUpdate(w, 0, OurWindow - 65535);
    }

    private Stream? Find(uint id) => _streams.Find(s => s.Id == id);

    private void Erase(uint id)
    {
        int i = _streams.FindIndex(s => s.Id == id);
        if (i < 0) return;
        _streams[i].Release();
        _streams.RemoveAt(i);
    }

    public void Dispose()
    {
        foreach (Stream s in _streams) s.Release();
        _streams.Clear();
    }

    private bool ConnectionError(uint code, ArrayBufferWriter<byte> w)
    {
        Span<byte> p = stackalloc byte[8];
        BinaryPrimitives.WriteUInt32BigEndian(p, _lastStream);
        BinaryPrimitives.WriteUInt32BigEndian(p[4..], code);
        Frames.Append(w, Frames.Goaway, 0, 0, p);
        return false;
    }

    /// <summary>Handles every complete frame in the buffer. Returns bytes used, or -1 after a connection error (GOAWAY written).</summary>
    public async ValueTask<int> ProcessAsync(ReadOnlyMemory<byte> buf, ArrayBufferWriter<byte> w)
    {
        int used = 0;
        while (buf.Length - used >= 9)
        {
            ReadOnlySpan<byte> h = buf.Span.Slice(used, 9);
            int length = (h[0] << 16) | (h[1] << 8) | h[2];
            byte type = h[3], flags = h[4];
            uint stream = BinaryPrimitives.ReadUInt32BigEndian(h[5..]) & 0x7FFFFFFF;
            if (length > OurMaxFrame)
            {
                ConnectionError(Frames.FrameSizeError, w);
                return -1;
            }
            if (buf.Length - used < 9 + length) break;
            Stream? complete = OnFrame(type, flags, stream, buf.Slice(used + 9, length), w, out bool ok);
            if (!ok) return -1;
            used += 9 + length;
            if (complete != null)
            {
                await DispatchAsync(complete, w);
                Erase(complete.Id);
            }
        }
        return used;
    }

    private static bool Payload(byte type, byte flags, ref ReadOnlyMemory<byte> p)
    {
        int pad = 0;
        if ((flags & Frames.Padded) != 0)
        {
            if (p.Length < 1) return false;
            pad = p.Span[0];
            p = p[1..];
        }
        if (type == Frames.Headers && (flags & Frames.PriorityFlag) != 0)
        {
            if (p.Length < 5) return false;
            p = p[5..];
        }
        if (pad > p.Length) return false;
        p = p[..^pad];
        return true;
    }

    /// <summary>Handles one frame; returns a stream whose request is complete (to dispatch), if any.</summary>
    private Stream? OnFrame(byte type, byte flags, uint id, ReadOnlyMemory<byte> payload, ArrayBufferWriter<byte> w, out bool ok)
    {
        ok = true;
        if (_contStream != 0 && type != Frames.Continuation)
        {
            ok = ConnectionError(Frames.ProtocolError, w);
            return null;
        }
        ReadOnlySpan<byte> p = payload.Span;
        switch (type)
        {
            case Frames.Settings:
                if (id != 0) ok = ConnectionError(Frames.ProtocolError, w);
                else if ((flags & Frames.Ack) != 0) ok = p.Length == 0 || ConnectionError(Frames.FrameSizeError, w);
                else if (p.Length % 6 != 0) ok = ConnectionError(Frames.FrameSizeError, w);
                else
                {
                    for (int i = 0; i < p.Length; i += 6)
                    {
                        ushort sid = BinaryPrimitives.ReadUInt16BigEndian(p[i..]);
                        uint v = BinaryPrimitives.ReadUInt32BigEndian(p[(i + 2)..]);
                        if ((sid == 4 && v > 0x7FFFFFFF) || (sid == 5 && v is < 16384 or > 16777215) || (sid == 2 && v > 1))
                        {
                            ok = ConnectionError(sid == 4 ? Frames.FlowControlError : Frames.ProtocolError, w);
                            return null;
                        }
                    }
                    Frames.Append(w, Frames.Settings, Frames.Ack, 0, default);
                }
                return null;
            case Frames.Ping:
                if (id != 0) ok = ConnectionError(Frames.ProtocolError, w);
                else if (p.Length != 8) ok = ConnectionError(Frames.FrameSizeError, w);
                else if ((flags & Frames.Ack) == 0) Frames.Append(w, Frames.Ping, Frames.Ack, 0, p);
                return null;
            case Frames.WindowUpdate:
                if (p.Length != 4) ok = ConnectionError(Frames.FrameSizeError, w);
                return null; // our responses are tiny: send credit is not tracked
            case Frames.Priority:
                if (p.Length != 5) ok = ConnectionError(Frames.FrameSizeError, w);
                return null;
            case Frames.RstStream:
                if (id == 0) ok = ConnectionError(Frames.ProtocolError, w);
                else Erase(id);
                return null;
            case Frames.Goaway:
                return null;
            case Frames.PushPromise:
                ok = ConnectionError(Frames.ProtocolError, w);
                return null;
            case Frames.Headers:
            {
                if (id == 0 || (id & 1) == 0 || !Payload(type, flags, ref payload))
                {
                    ok = ConnectionError(Frames.ProtocolError, w);
                    return null;
                }
                if (Find(id) == null)
                {
                    if (id <= _lastStream)
                    {
                        ok = ConnectionError(Frames.ProtocolError, w);
                        return null;
                    }
                    _lastStream = id;
                    if (_streams.Count >= MaxConcurrentStreams) Frames.AppendRst(w, id, Frames.RefusedStream);
                    else _streams.Add(new Stream { Id = id });
                }
                _blockLen = 0;
                AppendBlock(payload.Span);
                if ((flags & Frames.EndHeaders) != 0) return OnHeaderBlock(id, (flags & Frames.EndStream) != 0, w, out ok);
                _contStream = id;
                _contEndStream = (flags & Frames.EndStream) != 0;
                return null;
            }
            case Frames.Continuation:
                if (id == 0 || id != _contStream || _blockLen + p.Length > MaxHeaderBlock)
                {
                    ok = ConnectionError(Frames.ProtocolError, w);
                    return null;
                }
                AppendBlock(p);
                if ((flags & Frames.EndHeaders) == 0) return null;
                _contStream = 0;
                return OnHeaderBlock(id, _contEndStream, w, out ok);
            case Frames.Data:
            {
                if (id == 0)
                {
                    ok = ConnectionError(Frames.ProtocolError, w);
                    return null;
                }
                int frameLen = payload.Length;
                _connUnacked += frameLen;
                if (!Payload(type, flags, ref payload))
                {
                    ok = ConnectionError(Frames.ProtocolError, w);
                    return null;
                }
                Stream? s = Find(id);
                Stream? complete = null;
                if (s != null)
                {
                    if (!s.TooLarge)
                    {
                        if (s.Length + payload.Length > maxMessage + 5)
                        {
                            s.TooLarge = true;
                            s.Release();
                        }
                        else s.Append(payload.Span);
                    }
                    s.Unacked += frameLen;
                    if ((flags & Frames.EndStream) != 0) complete = s;
                    else if (s.Unacked >= ReplenishAt)
                    {
                        Frames.AppendWindowUpdate(w, id, (uint)s.Unacked);
                        s.Unacked = 0;
                    }
                }
                if (_connUnacked >= ReplenishAt)
                {
                    Frames.AppendWindowUpdate(w, 0, (uint)_connUnacked);
                    _connUnacked = 0;
                }
                return complete;
            }
            default:
                return null;
        }
    }

    private void AppendBlock(ReadOnlySpan<byte> s)
    {
        if (_blockLen + s.Length > _block.Length) Array.Resize(ref _block, Math.Max(_block.Length * 2, _blockLen + s.Length));
        s.CopyTo(_block.AsSpan(_blockLen));
        _blockLen += s.Length;
    }

    private Stream? OnHeaderBlock(uint id, bool endStream, ArrayBufferWriter<byte> w, out bool ok)
    {
        ok = true;
        _headers.Clear();
        if (!_dec.Decode(_block.AsSpan(0, _blockLen), _headers))
        {
            ok = ConnectionError(Frames.CompressionError, w);
            return null;
        }
        Stream? s = Find(id);
        if (s == null) return null; // refused
        if (s.Path == null)
        {
            if (captureMetadata)
                s.Metadata = string.Join('\n', _headers.Where(h => !h.Name.StartsWith(':') && !h.Value.Contains('\n'))
                    .Select(h => h.Name.ToLowerInvariant() + ":" + h.Value));
            string? method = null;
            foreach (var (n, v) in _headers)
                switch (n)
                {
                    case ":path": s.Path = v; break;
                    case ":method": method = v; break;
                    case "content-type": s.ContentType = v; break;
                    case "grpc-encoding": s.Encoding = v; break;
                }
            if (s.Path == null || method != "POST")
            {
                Frames.AppendRst(w, id, Frames.ProtocolError);
                Erase(id);
                return null;
            }
        }
        return endStream ? s : null;
    }

    private async ValueTask DispatchAsync(Stream s, ArrayBufferWriter<byte> w)
    {
        _resp.Reset();
        if (s.ContentType == null || !s.ContentType.StartsWith("application/grpc", StringComparison.Ordinal))
        {
            var b = new ArrayBufferWriter<byte>(16);
            Hpack.EncodeLiteral(b, ":status", "415");
            Frames.Append(w, Frames.Headers, Frames.EndHeaders | Frames.EndStream, s.Id, b.WrittenSpan);
            return;
        }
        if (s.TooLarge)
        {
            _resp.Status = Grpc.ResourceExhausted;
            _resp.Message = "message larger than the maximum allowed";
        }
        else if (s.Length < 5 || BinaryPrimitives.ReadUInt32BigEndian(s.Data.AsSpan(1)) != s.Length - 5)
        {
            _resp.Status = Grpc.Internal;
            _resp.Message = "expected exactly one length-prefixed message";
        }
        else
        {
            _req.Path = s.Path!;
            _req.Listener = listener;
            _req.Metadata = s.Metadata;
            _req.Peer = peer;
            _req.Encoding = s.Encoding;
            _req.Compressed = (s.Data![0] & 1) != 0;
            _req.Message = s.Data.AsMemory(5, s.Length - 5);
            await handler(_req, _resp);
        }
        Respond(s.Id, _resp, w);
    }

    private static readonly byte[] OkHeaders = BuildOkHeaders();
    private static readonly byte[] OkTrailers = BuildOkTrailers();

    private static byte[] BuildOkHeaders()
    {
        var b = new ArrayBufferWriter<byte>(32);
        Hpack.EncodeIndexed(b, Hpack.Status200);
        Hpack.EncodeLiteral(b, Hpack.ContentType, "application/grpc");
        return b.WrittenSpan.ToArray();
    }

    private static byte[] BuildOkTrailers()
    {
        var b = new ArrayBufferWriter<byte>(32);
        Hpack.EncodeLiteral(b, "grpc-status", "0");
        return b.WrittenSpan.ToArray();
    }

    private static void Respond(uint id, GrpcResponse r, ArrayBufferWriter<byte> w)
    {
        if (r.Status == Grpc.Ok)
        {
            Frames.Append(w, Frames.Headers, Frames.EndHeaders, id, OkHeaders);
            Frames.Append(w, Frames.Data, 0, id, stackalloc byte[5]); // empty Export*ServiceResponse
            Frames.Append(w, Frames.Headers, Frames.EndHeaders | Frames.EndStream, id, OkTrailers);
            return;
        }
        var b = new ArrayBufferWriter<byte>(64);
        b.Write(OkHeaders);
        Hpack.EncodeLiteral(b, "grpc-status", r.Status.ToString());
        if (!string.IsNullOrEmpty(r.Message)) Hpack.EncodeLiteral(b, "grpc-message", Grpc.PercentEncode(r.Message));
        Frames.Append(w, Frames.Headers, Frames.EndHeaders | Frames.EndStream, id, b.WrittenSpan);
    }
}
