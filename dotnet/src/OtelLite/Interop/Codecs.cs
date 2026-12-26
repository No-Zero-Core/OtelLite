using System.Buffers;
using System.Buffers.Binary;
using System.IO.Compression;
using System.Numerics;
using System.Reflection;
using System.Runtime.InteropServices;

namespace OtelLite;

/// <summary>
/// Body compression for OTLP over HTTP and gRPC, matching the Go Collector (confighttp/configgrpc):
/// HTTP Content-Encoding gzip, deflate/zlib, zstd, snappy (block format; framed bodies detected),
/// x-snappy-framed and lz4 (frame format); gRPC gzip, zstd and snappy (framed, as grpc-go writes it).
/// zstd, snappy and lz4 call the native libraries (libzstd, libsnappy, liblz4), found at run time.
/// </summary>
public enum Codec : byte { None, Gzip, Zlib, Zstd, Snappy, SnappyFramed, Lz4 }

public static unsafe partial class Codecs
{
    // ---- names ---------------------------------------------------------------------------------

    public static bool FromHttp(string? e, out Codec c)
    {
        c = Codec.None;
        if (e == null) return true;
        ReadOnlySpan<char> s = e.AsSpan().Trim();
        if (s.IsEmpty || s.Equals("identity", StringComparison.OrdinalIgnoreCase)) c = Codec.None;
        else if (s.Equals("gzip", StringComparison.OrdinalIgnoreCase) || s.Equals("x-gzip", StringComparison.OrdinalIgnoreCase)) c = Codec.Gzip;
        else if (s.Equals("deflate", StringComparison.OrdinalIgnoreCase) || s.Equals("zlib", StringComparison.OrdinalIgnoreCase)) c = Codec.Zlib;
        else if (s.Equals("zstd", StringComparison.OrdinalIgnoreCase)) c = Codec.Zstd;
        else if (s.Equals("snappy", StringComparison.OrdinalIgnoreCase)) c = Codec.Snappy;
        else if (s.Equals("x-snappy-framed", StringComparison.OrdinalIgnoreCase)) c = Codec.SnappyFramed;
        else if (s.Equals("lz4", StringComparison.OrdinalIgnoreCase)) c = Codec.Lz4;
        else return false;
        return true;
    }

    public static bool FromGrpc(string? e, out Codec c)
    {
        c = Codec.None;
        if (e == null) return true;
        ReadOnlySpan<char> s = e.AsSpan().Trim();
        if (s.IsEmpty || s.Equals("identity", StringComparison.OrdinalIgnoreCase)) c = Codec.None;
        else if (s.Equals("gzip", StringComparison.OrdinalIgnoreCase)) c = Codec.Gzip;
        else if (s.Equals("deflate", StringComparison.OrdinalIgnoreCase)) c = Codec.Zlib;
        else if (s.Equals("zstd", StringComparison.OrdinalIgnoreCase)) c = Codec.Zstd;
        else if (s.Equals("snappy", StringComparison.OrdinalIgnoreCase)) c = Codec.SnappyFramed; // grpc-go's snappy is framed
        else return false;
        return true;
    }

    /// <summary>An exporter's <c>compression</c> setting ("none" or "" is None), per protocol.</summary>
    public static bool FromConfig(string? name, bool grpc, out Codec c)
    {
        c = Codec.None;
        switch (name)
        {
            case null or "" or "none": return true;
            case "gzip": c = Codec.Gzip; return true;
            case "zstd": c = Codec.Zstd; return true;
            case "snappy": c = grpc ? Codec.SnappyFramed : Codec.Snappy; return true;
            case "zlib" or "deflate" when !grpc: c = Codec.Zlib; return true;
            case "x-snappy-framed" when !grpc: c = Codec.SnappyFramed; return true;
            case "lz4" when !grpc: c = Codec.Lz4; return true;
            default: return false;
        }
    }

    public static string HttpName(Codec c) => c switch
    {
        Codec.Gzip => "gzip", Codec.Zlib => "deflate", Codec.Zstd => "zstd", Codec.Snappy => "snappy",
        Codec.SnappyFramed => "x-snappy-framed", Codec.Lz4 => "lz4", _ => "",
    };

    public static string GrpcName(Codec c) => c switch
    {
        Codec.Gzip => "gzip", Codec.Zlib => "deflate", Codec.Zstd => "zstd", Codec.Snappy or Codec.SnappyFramed => "snappy", _ => "",
    };

    public static string Name(Codec c) => c switch
    {
        Codec.None => "none", Codec.Gzip => "gzip", Codec.Zlib => "zlib", Codec.Zstd => "zstd", Codec.Snappy => "snappy",
        Codec.SnappyFramed => "x-snappy-framed", Codec.Lz4 => "lz4", _ => "?",
    };

    public static bool Available(Codec c) => c switch
    {
        Codec.None or Codec.Gzip or Codec.Zlib => true,
        Codec.Zstd => Native.Has("zstd"),
        Codec.Snappy or Codec.SnappyFramed => Native.Has("snappy"),
        Codec.Lz4 => Native.Has("lz4"),
        _ => false,
    };

    // ---- decompression ----------------------------------------------------------------------------

    /// <summary>Decompresses into a pooled buffer (return it to ArrayPool), producing at most maxOut bytes.</summary>
    public static bool TryDecompress(Codec c, ReadOnlyMemory<byte> input, long maxOut, out byte[] output, out int written, out string? error)
    {
        output = [];
        written = 0;
        if (!Available(c))
        {
            error = $"{Name(c)} is not available";
            return false;
        }
        switch (c)
        {
            case Codec.Gzip or Codec.Zlib:
                // zlib itself where it is available (it reports the end of each stream, so truncated
                // bodies are refused and gzip members are all read, as in Go); GZipStream otherwise.
                return ZlibAvailable
                    ? ZlibInflate(input.Span, maxOut, out output, out written, out error)
                    : OtelLite.Pipeline.Compression.TryInflate(input, maxOut, out output, out written, out error);
            case Codec.Snappy when IsFramed(input.Span):
            case Codec.SnappyFramed:
                return SnappyFramedDecompress(input.Span, maxOut, out output, out written, out error);
            case Codec.Snappy:
                return SnappyBlockDecompress(input.Span, maxOut, out output, out written, out error);
            case Codec.Zstd:
                return ZstdDecompress(input.Span, maxOut, out output, out written, out error);
            case Codec.Lz4:
                return Lz4Decompress(input.Span, maxOut, out output, out written, out error);
            default:
                byte[] copy = ArrayPool<byte>.Shared.Rent(Math.Max(1, input.Length));
                input.Span.CopyTo(copy);
                (output, written, error) = (copy, input.Length, null);
                return input.Length <= maxOut || Fail(ref output, out error, "body exceeds the size limit");
        }
    }

    private static bool Fail(ref byte[] output, out string error, string message)
    {
        if (output.Length > 0) ArrayPool<byte>.Shared.Return(output);
        output = [];
        error = message;
        return false;
    }

    private static byte[] Grow(byte[] buf, int used, long want)
    {
        byte[] nb = ArrayPool<byte>.Shared.Rent((int)Math.Min(Math.Max(want, buf.Length * 2L), Array.MaxLength));
        buf.AsSpan(0, used).CopyTo(nb);
        if (buf.Length > 0) ArrayPool<byte>.Shared.Return(buf);
        return nb;
    }

    private static int FirstChunk(int inLen, long maxOut) => (int)Math.Min(Math.Max(inLen * 4L, 64 * 1024), maxOut + 1);

    [ThreadStatic] private static nint t_zstdD, t_zstdC, t_lz4D;
    [ThreadStatic] private static Native.ZStream* t_z;

    private static readonly bool ZlibAvailable = !OperatingSystem.IsWindows() && Native.Has("z");

    private static bool ZlibInflate(ReadOnlySpan<byte> input, long maxOut, out byte[] output, out int written, out string? error)
    {
        output = [];
        written = 0;
        error = null;
        Native.ZStream* z = t_z;
        if (z == null)
        {
            // zlib checks that the z_stream never moves, so it lives in native memory, one per thread.
            z = (Native.ZStream*)NativeMemory.AllocZeroed((nuint)sizeof(Native.ZStream));
            fixed (byte* v = "1.2.11\0"u8)
                if (Native.inflateInit2_(z, 15 + 32, v, sizeof(Native.ZStream)) != 0) // +32: gzip or zlib header
                {
                    NativeMemory.Free(z);
                    return Fail(ref output, out error, "inflateInit failed");
                }
            t_z = z;
        }
        else
        {
            Native.inflateReset(z);
        }
        bool gzip = input.Length >= 2 && input[0] == 0x1f && input[1] == 0x8b;
        output = ArrayPool<byte>.Shared.Rent(FirstChunk(input.Length, maxOut));
        fixed (byte* src = input)
        {
            z->next_in = src;
            z->avail_in = (uint)input.Length;
            while (true)
            {
                if (written > maxOut) return Fail(ref output, out error, "decompressed body exceeds the size limit");
                if (written == output.Length) output = Grow(output, written, Math.Min(written * 2L, maxOut + 1));
                int room = (int)Math.Min(output.Length - written, maxOut + 1 - written);
                int rc;
                fixed (byte* dst = output)
                {
                    z->next_out = dst + written;
                    z->avail_out = (uint)room;
                    rc = Native.inflate(z, 0);
                    written += room - (int)z->avail_out;
                    z->next_out = null;
                }
                if (rc == 1) // Z_STREAM_END
                {
                    // Several gzip members back to back are all read (as Go does); anything else after a
                    // gzip member is an error; a zlib stream's trailing bytes are ignored (as in Go).
                    if (z->avail_in == 0 || !gzip) break;
                    if (z->avail_in < 2 || z->next_in[0] != 0x1f || z->next_in[1] != 0x8b)
                        return Fail(ref output, out error, "invalid data after a gzip member");
                    Native.inflateReset(z);
                    continue;
                }
                if (rc != 0 && !(rc == -5 && z->avail_in > 0)) // Z_BUF_ERROR with input left: the output was full
                    return Fail(ref output, out error, rc == -5 ? "truncated compressed body" : "invalid compressed body");
            }
            z->next_in = null;
            z->avail_in = 0;
        }
        return written <= maxOut || Fail(ref output, out error, "decompressed body exceeds the size limit");
    }

    private static bool ZstdDecompress(ReadOnlySpan<byte> input, long maxOut, out byte[] output, out int written, out string? error)
    {
        output = [];
        written = 0;
        error = null;
        if (t_zstdD == 0 && (t_zstdD = Native.ZSTD_createDCtx()) == 0) return Fail(ref output, out error, "zstd: out of memory");
        nint d = t_zstdD;
        Native.ZSTD_DCtx_reset(d, 3); // session and parameters
        int wlog = 23; // at least 8 MiB (frames from default encoders), otherwise about the body limit, as Go does
        while (wlog < 31 && (1L << wlog) < maxOut) wlog++;
        Native.ZSTD_DCtx_setParameter(d, 100 /* ZSTD_d_windowLogMax */, wlog);
        output = ArrayPool<byte>.Shared.Rent(FirstChunk(input.Length, maxOut));
        fixed (byte* src = input)
        {
            var ib = new Native.ZBuffer { Ptr = src, Size = (nuint)input.Length, Pos = 0 };
            while (true)
            {
                if (written > maxOut) return Fail(ref output, out error, "decompressed body exceeds the size limit");
                if (written == output.Length) output = Grow(output, written, Math.Min(written * 2L, maxOut + 1));
                int room = (int)Math.Min(output.Length - written, maxOut + 1 - written);
                nuint r;
                Native.ZBuffer ob;
                fixed (byte* dst = output)
                {
                    ob = new Native.ZBuffer { Ptr = dst + written, Size = (nuint)room, Pos = 0 };
                    r = Native.ZSTD_decompressStream(d, &ob, &ib);
                }
                written += (int)ob.Pos;
                if (Native.ZSTD_isError(r) != 0)
                    return Fail(ref output, out error, "invalid zstd body: " + Marshal.PtrToStringUTF8((nint)Native.ZSTD_getErrorName(r)));
                if (r == 0 && ib.Pos == ib.Size) break;
                if (ib.Pos == ib.Size && ob.Pos < ob.Size) return Fail(ref output, out error, "truncated zstd body");
            }
        }
        return written <= maxOut || Fail(ref output, out error, "decompressed body exceeds the size limit");
    }

    private static bool Lz4Decompress(ReadOnlySpan<byte> input, long maxOut, out byte[] output, out int written, out string? error)
    {
        output = [];
        written = 0;
        error = null;
        if (t_lz4D == 0)
        {
            nint ctx;
            if (Native.LZ4F_isError(Native.LZ4F_createDecompressionContext(&ctx, 100 /* LZ4F_VERSION */)) != 0)
                return Fail(ref output, out error, "lz4: out of memory");
            t_lz4D = ctx;
        }
        Native.LZ4F_resetDecompressionContext(t_lz4D);
        output = ArrayPool<byte>.Shared.Rent(FirstChunk(input.Length, maxOut));
        int consumed = 0;
        fixed (byte* src = input)
        {
            while (true)
            {
                if (written > maxOut) return Fail(ref output, out error, "decompressed body exceeds the size limit");
                if (written == output.Length) output = Grow(output, written, Math.Min(written * 2L, maxOut + 1));
                nuint dstSize = (nuint)Math.Min(output.Length - written, maxOut + 1 - written);
                nuint srcSize = (nuint)(input.Length - consumed);
                nuint r;
                fixed (byte* dst = output) r = Native.LZ4F_decompress(t_lz4D, dst + written, &dstSize, src + consumed, &srcSize, null);
                written += (int)dstSize;
                consumed += (int)srcSize;
                if (Native.LZ4F_isError(r) != 0)
                    return Fail(ref output, out error, "invalid lz4 body: " + Marshal.PtrToStringUTF8((nint)Native.LZ4F_getErrorName(r)));
                if (r == 0 && consumed == input.Length) break;
                if (consumed == input.Length && srcSize == 0 && dstSize == 0) return Fail(ref output, out error, "truncated lz4 body");
            }
        }
        return written <= maxOut || Fail(ref output, out error, "decompressed body exceeds the size limit");
    }

    private static ReadOnlySpan<byte> SnappyStreamId => [0xff, 0x06, 0x00, 0x00, (byte)'s', (byte)'N', (byte)'a', (byte)'P', (byte)'p', (byte)'Y'];
    private const int SnappyMaxChunk = 65536;

    private static bool IsFramed(ReadOnlySpan<byte> b) => b.Length >= 10 && b[..10].SequenceEqual(SnappyStreamId);

    private static uint MaskedCrc(ReadOnlySpan<byte> data)
    {
        uint c = Crc32C(data);
        return ((c >> 15) | (c << 17)) + 0xa282ead8u;
    }

    /// <summary>CRC-32C (Castagnoli), hardware-accelerated where the CPU has it.</summary>
    public static uint Crc32C(ReadOnlySpan<byte> data)
    {
        uint c = ~0u;
        int i = 0;
        for (; i + 8 <= data.Length; i += 8) c = BitOperations.Crc32C(c, BinaryPrimitives.ReadUInt64LittleEndian(data[i..]));
        for (; i < data.Length; i++) c = BitOperations.Crc32C(c, data[i]);
        return ~c;
    }

    private static bool SnappyBlockDecompress(ReadOnlySpan<byte> input, long maxOut, out byte[] output, out int written, out string? error)
    {
        output = [];
        written = 0;
        error = null;
        nuint len;
        fixed (byte* src = input)
        {
            if (Native.snappy_uncompressed_length(src, (nuint)input.Length, &len) != 0) return Fail(ref output, out error, "invalid snappy body");
            if ((long)len > maxOut) return Fail(ref output, out error, "decompressed body exceeds the size limit");
            output = ArrayPool<byte>.Shared.Rent(Math.Max(1, (int)len));
            fixed (byte* dst = output)
                if (Native.snappy_uncompress(src, (nuint)input.Length, dst, &len) != 0) return Fail(ref output, out error, "invalid snappy body");
        }
        written = (int)len;
        return true;
    }

    private static bool SnappyFramedDecompress(ReadOnlySpan<byte> input, long maxOut, out byte[] output, out int written, out string? error)
    {
        output = ArrayPool<byte>.Shared.Rent(FirstChunk(input.Length, maxOut));
        written = 0;
        error = null;
        int p = 0;
        bool seenId = false;
        while (p < input.Length)
        {
            if (input.Length - p < 4) return Fail(ref output, out error, "truncated snappy frame");
            byte type = input[p];
            int len = input[p + 1] | input[p + 2] << 8 | input[p + 3] << 16;
            p += 4;
            if (input.Length - p < len) return Fail(ref output, out error, "truncated snappy frame");
            ReadOnlySpan<byte> chunk = input.Slice(p, len);
            p += len;
            if (type == 0xff)
            {
                if (len != 6 || !chunk.SequenceEqual(SnappyStreamId[4..])) return Fail(ref output, out error, "invalid snappy stream identifier");
                seenId = true;
                continue;
            }
            if (!seenId) return Fail(ref output, out error, "snappy frame without a stream identifier");
            if (type is 0x00 or 0x01)
            {
                if (len < 4) return Fail(ref output, out error, "invalid snappy chunk");
                uint want = BinaryPrimitives.ReadUInt32LittleEndian(chunk);
                ReadOnlySpan<byte> data = chunk[4..];
                nuint ulen = (nuint)data.Length;
                if (type == 0x00)
                    fixed (byte* d = data)
                        if (Native.snappy_uncompressed_length(d, (nuint)data.Length, &ulen) != 0) return Fail(ref output, out error, "invalid snappy chunk");
                if (ulen > SnappyMaxChunk) return Fail(ref output, out error, "invalid snappy chunk");
                if (written + (long)ulen > maxOut) return Fail(ref output, out error, "decompressed body exceeds the size limit");
                if (written + (int)ulen > output.Length) output = Grow(output, written, written + (long)ulen);
                if (type == 0x00)
                {
                    fixed (byte* d = data)
                    fixed (byte* dst = output)
                        if (Native.snappy_uncompress(d, (nuint)data.Length, dst + written, &ulen) != 0)
                            return Fail(ref output, out error, "invalid snappy chunk");
                }
                else
                {
                    data.CopyTo(output.AsSpan(written));
                }
                if (MaskedCrc(output.AsSpan(written, (int)ulen)) != want) return Fail(ref output, out error, "snappy chunk checksum mismatch");
                written += (int)ulen;
            }
            else if (type <= 0x7f)
            {
                return Fail(ref output, out error, "unsupported snappy chunk type");
            }
            // 0x80-0xfe: skippable chunks (padding and reserved)
        }
        return seenId || Fail(ref output, out error, "empty snappy stream");
    }

    // ---- compression -------------------------------------------------------------------------------

    /// <summary>Compresses into a pooled buffer (return it to ArrayPool). level 0: the codec's fast default.</summary>
    public static bool TryCompress(Codec c, ReadOnlySpan<byte> input, int level, out byte[] output, out int written)
    {
        output = [];
        written = 0;
        if (!Available(c)) return false;
        switch (c)
        {
            case Codec.Gzip or Codec.Zlib:
            {
                using var ms = new PooledStream(input.Length / 3 + 64);
                CompressionLevel lvl = level is 0 or 1 ? CompressionLevel.Fastest : level >= 9 ? CompressionLevel.SmallestSize : CompressionLevel.Optimal;
                using (Stream z = c == Codec.Gzip ? new GZipStream(ms, lvl, leaveOpen: true) : new ZLibStream(ms, lvl, leaveOpen: true))
                    z.Write(input);
                // GZipStream/ZLibStream write nothing at all for empty input: emit the empty stream.
                if (ms.Length == 0)
                    ms.Write(c == Codec.Gzip
                        ? [0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 0xff, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0]
                        : [0x78, 0x01, 3, 0, 0, 0, 0, 1]);
                (output, written) = ms.Detach();
                return true;
            }
            case Codec.Zstd:
            {
                if (t_zstdC == 0 && (t_zstdC = Native.ZSTD_createCCtx()) == 0) return false;
                Native.ZSTD_CCtx_reset(t_zstdC, 1);
                Native.ZSTD_CCtx_setParameter(t_zstdC, 100 /* ZSTD_c_compressionLevel */, level == 0 ? 1 : level); // Go: SpeedFastest
                int cap = (int)Native.ZSTD_compressBound((nuint)input.Length);
                output = ArrayPool<byte>.Shared.Rent(Math.Max(cap, 1));
                nuint r;
                fixed (byte* src = input)
                fixed (byte* dst = output)
                    r = Native.ZSTD_compress2(t_zstdC, dst, (nuint)output.Length, src, (nuint)input.Length);
                if (Native.ZSTD_isError(r) != 0) return Fail(ref output, out _, "zstd") ;
                written = (int)r;
                return true;
            }
            case Codec.Snappy:
            {
                nuint cap = Native.snappy_max_compressed_length((nuint)input.Length);
                output = ArrayPool<byte>.Shared.Rent(Math.Max((int)cap, 1));
                fixed (byte* src = input)
                fixed (byte* dst = output)
                    if (Native.snappy_compress(src, (nuint)input.Length, dst, &cap) != 0) return Fail(ref output, out _, "snappy");
                written = (int)cap;
                return true;
            }
            case Codec.SnappyFramed:
                return SnappyFramedCompress(input, out output, out written);
            case Codec.Lz4:
            {
                int cap = (int)Native.LZ4F_compressFrameBound((nuint)input.Length, null);
                output = ArrayPool<byte>.Shared.Rent(Math.Max(cap, 1));
                nuint r;
                fixed (byte* src = input)
                fixed (byte* dst = output)
                    r = Native.LZ4F_compressFrame(dst, (nuint)output.Length, src, (nuint)input.Length, null);
                if (Native.LZ4F_isError(r) != 0) return Fail(ref output, out _, "lz4");
                written = (int)r;
                return true;
            }
            default:
                output = ArrayPool<byte>.Shared.Rent(Math.Max(1, input.Length));
                input.CopyTo(output);
                written = input.Length;
                return true;
        }
    }

    private static bool SnappyFramedCompress(ReadOnlySpan<byte> input, out byte[] output, out int written)
    {
        int chunks = input.Length / SnappyMaxChunk + 1;
        long cap = 10 + (long)Native.snappy_max_compressed_length((nuint)Math.Min(input.Length, SnappyMaxChunk)) * chunks + chunks * 8L + input.Length;
        output = ArrayPool<byte>.Shared.Rent((int)Math.Min(cap, Array.MaxLength));
        SnappyStreamId.CopyTo(output);
        written = 10;
        for (int off = 0; off < input.Length; off += SnappyMaxChunk)
        {
            ReadOnlySpan<byte> chunk = input.Slice(off, Math.Min(SnappyMaxChunk, input.Length - off));
            nuint clen = Native.snappy_max_compressed_length((nuint)chunk.Length);
            fixed (byte* src = chunk)
            fixed (byte* dst = output)
                if (Native.snappy_compress(src, (nuint)chunk.Length, dst + written + 8, &clen) != 0) return Fail(ref output, out _, "snappy");
            byte type = 0x00;
            if ((int)clen >= chunk.Length - chunk.Length / 8) // not worth it (Go's rule): store the chunk as is
            {
                type = 0x01;
                chunk.CopyTo(output.AsSpan(written + 8));
                clen = (nuint)chunk.Length;
            }
            int len = (int)clen + 4;
            output[written] = type;
            output[written + 1] = (byte)len;
            output[written + 2] = (byte)(len >> 8);
            output[written + 3] = (byte)(len >> 16);
            BinaryPrimitives.WriteUInt32LittleEndian(output.AsSpan(written + 4), MaskedCrc(chunk));
            written += 8 + (int)clen;
        }
        return true;
    }

    /// <summary>A write-only stream over pooled arrays, for the managed compressors.</summary>
    private sealed class PooledStream(int capacity) : Stream
    {
        private byte[] _buf = ArrayPool<byte>.Shared.Rent(Math.Max(capacity, 256));
        private int _len;

        public (byte[], int) Detach()
        {
            (byte[] b, int n) = (_buf, _len);
            _buf = [];
            _len = 0;
            return (b, n);
        }

        public override void Write(ReadOnlySpan<byte> s)
        {
            if (_len + s.Length > _buf.Length) _buf = Grow(_buf, _len, _len + (long)s.Length);
            s.CopyTo(_buf.AsSpan(_len));
            _len += s.Length;
        }

        public override void Write(byte[] buffer, int offset, int count) => Write(buffer.AsSpan(offset, count));
        public override void Flush() { }
        public override bool CanRead => false;
        public override bool CanSeek => false;
        public override bool CanWrite => true;
        public override long Length => _len;
        public override long Position { get => _len; set => throw new NotSupportedException(); }
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();

        protected override void Dispose(bool disposing)
        {
            if (_buf.Length > 0) ArrayPool<byte>.Shared.Return(_buf);
            _buf = [];
            base.Dispose(disposing);
        }
    }

    // ---- native libraries ----------------------------------------------------------------------------

    internal static partial class Native
    {
        private static readonly Dictionary<string, nint> s_handles = new();
        private static readonly object s_lock = new();

        static Native() => NativeLibrary.SetDllImportResolver(typeof(Native).Assembly, Resolve);

        private static IEnumerable<string> Candidates(string name)
        {
            yield return OperatingSystem.IsMacOS() ? $"lib{name}.dylib" : $"lib{name}.so.1";
            foreach (string dir in new[] { "/opt/homebrew/lib", "/usr/local/lib", "/usr/lib", "/usr/lib/x86_64-linux-gnu", "/usr/lib/aarch64-linux-gnu" })
            {
                yield return Path.Combine(dir, $"lib{name}.dylib");
                yield return Path.Combine(dir, $"lib{name}.so.1");
                yield return Path.Combine(dir, $"lib{name}.so");
            }
        }

        private static nint Load(string name)
        {
            lock (s_lock)
            {
                if (s_handles.TryGetValue(name, out nint h)) return h;
                h = 0;
                foreach (string c in Candidates(name))
                    if (NativeLibrary.TryLoad(c, out h)) break;
                s_handles[name] = h;
                return h;
            }
        }

        private static nint Resolve(string name, Assembly assembly, DllImportSearchPath? path) =>
            name is "zstd" or "snappy" or "lz4" or "z" ? Load(name) : 0;

        public static bool Has(string name) => Load(name) != 0;

        /// <summary>zlib's z_stream on LP64 platforms (macOS, Linux).</summary>
        [StructLayout(LayoutKind.Sequential)]
        public struct ZStream
        {
            public byte* next_in;
            public uint avail_in;
            public nuint total_in;
            public byte* next_out;
            public uint avail_out;
            public nuint total_out;
            public byte* msg;
            public void* state, zalloc, zfree, opaque;
            public int data_type;
            public nuint adler, reserved;
        }

        [LibraryImport("z")] public static partial int inflateInit2_(ZStream* strm, int windowBits, byte* version, int streamSize);
        [LibraryImport("z")] public static partial int inflate(ZStream* strm, int flush);
        [LibraryImport("z")] public static partial int inflateReset(ZStream* strm);

        public struct ZBuffer
        {
            public void* Ptr;
            public nuint Size;
            public nuint Pos;
        }

        [LibraryImport("zstd")] public static partial nint ZSTD_createDCtx();
        [LibraryImport("zstd")] public static partial nint ZSTD_createCCtx();
        [LibraryImport("zstd")] public static partial nuint ZSTD_DCtx_reset(nint dctx, int reset);
        [LibraryImport("zstd")] public static partial nuint ZSTD_DCtx_setParameter(nint dctx, int param, int value);
        [LibraryImport("zstd")] public static partial nuint ZSTD_decompressStream(nint dctx, ZBuffer* output, ZBuffer* input);
        [LibraryImport("zstd")] public static partial nuint ZSTD_CCtx_reset(nint cctx, int reset);
        [LibraryImport("zstd")] public static partial nuint ZSTD_CCtx_setParameter(nint cctx, int param, int value);
        [LibraryImport("zstd")] public static partial nuint ZSTD_compress2(nint cctx, byte* dst, nuint cap, byte* src, nuint size);
        [LibraryImport("zstd")] public static partial nuint ZSTD_compressBound(nuint size);
        [LibraryImport("zstd")] public static partial uint ZSTD_isError(nuint code);
        [LibraryImport("zstd")] public static partial byte* ZSTD_getErrorName(nuint code);

        [LibraryImport("snappy")] public static partial int snappy_compress(byte* input, nuint length, byte* compressed, nuint* compressedLength);
        [LibraryImport("snappy")] public static partial int snappy_uncompress(byte* compressed, nuint length, byte* uncompressed, nuint* uncompressedLength);
        [LibraryImport("snappy")] public static partial nuint snappy_max_compressed_length(nuint sourceLength);
        [LibraryImport("snappy")] public static partial int snappy_uncompressed_length(byte* compressed, nuint length, nuint* result);

        [LibraryImport("lz4")] public static partial nuint LZ4F_createDecompressionContext(nint* dctx, uint version);
        [LibraryImport("lz4")] public static partial void LZ4F_resetDecompressionContext(nint dctx);
        [LibraryImport("lz4")] public static partial nuint LZ4F_decompress(nint dctx, byte* dst, nuint* dstSize, byte* src, nuint* srcSize, void* options);
        [LibraryImport("lz4")] public static partial nuint LZ4F_compressFrameBound(nuint srcSize, void* prefs);
        [LibraryImport("lz4")] public static partial nuint LZ4F_compressFrame(byte* dst, nuint dstCap, byte* src, nuint srcSize, void* prefs);
        [LibraryImport("lz4")] public static partial uint LZ4F_isError(nuint code);
        [LibraryImport("lz4")] public static partial byte* LZ4F_getErrorName(nuint code);
    }
}
