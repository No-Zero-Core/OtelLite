using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Text;

namespace OtelLite.Proto;

/// <summary>One protobuf field. Offsets are relative to the span it was read from.</summary>
public struct Field
{
    public uint Number;
    public int WireType;
    public int Begin;   // first byte of the tag
    public int Data;    // first byte of the value (the payload, for LEN fields)
    public int End;     // one past the last byte of the field
    public ulong Value; // varint value, or payload length for LEN fields

    public readonly int Size => End - Begin;
    public readonly int PayloadSize => End - Data;
}

/// <summary>Minimal protobuf wire-format reader. OTLP data is never decoded into objects.</summary>
public static class Wire
{
    public const int Varint = 0, I64 = 1, Len = 2, I32 = 5;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool ReadVarint(ReadOnlySpan<byte> buf, ref int pos, out ulong value)
    {
        // Almost every OTLP tag and most lengths fit in one byte. Keep the
        // ten-byte overflow checks out of each inlined call in NextField.
        if ((uint)pos < (uint)buf.Length && buf[pos] < 128)
        {
            value = buf[pos++];
            return true;
        }
        return ReadLongVarint(buf, ref pos, out value);
    }

    private static bool ReadLongVarint(ReadOnlySpan<byte> buf, ref int pos, out ulong value)
    {
        ulong v = 0;
        for (int shift = 0; shift < 64; shift += 7)
        {
            if ((uint)pos >= (uint)buf.Length) break;
            byte b = buf[pos++];
            if (shift == 63 && b > 1) break; // would overflow 64 bits
            v |= (ulong)(b & 0x7F) << shift;
            if ((b & 0x80) == 0)
            {
                value = v;
                return true;
            }
        }
        value = 0;
        return false;
    }

    /// <summary>Reads one field at <paramref name="pos"/> and advances past it. False if malformed.</summary>
    public static bool NextField(ReadOnlySpan<byte> buf, ref int pos, out Field f)
    {
        f = default;
        f.Begin = pos;
        if (!ReadVarint(buf, ref pos, out ulong tag)) return false;
        ulong number = tag >> 3;
        if (number == 0 || number > 0x1FFFFFFF) return false;
        f.Number = (uint)number;
        f.WireType = (int)(tag & 7);
        switch (f.WireType)
        {
            case Varint:
                f.Data = pos;
                if (!ReadVarint(buf, ref pos, out f.Value)) return false;
                break;
            case I64:
                if (buf.Length - pos < 8) return false;
                f.Data = pos;
                pos += 8;
                break;
            case I32:
                if (buf.Length - pos < 4) return false;
                f.Data = pos;
                pos += 4;
                break;
            case Len:
                if (!ReadVarint(buf, ref pos, out f.Value)) return false;
                if (f.Value > (ulong)(buf.Length - pos)) return false;
                f.Data = pos;
                pos += (int)f.Value;
                break;
            default:
                return false; // groups are not used by OTLP; 6 and 7 are invalid
        }
        f.End = pos;
        return true;
    }
}

/// <summary>Growable protobuf writer, used for split points, error bodies and test payloads.</summary>
public sealed class ProtoWriter
{
    private byte[] _buf;
    private int _len;

    public ProtoWriter(int capacity = 256) => _buf = new byte[capacity];

    public int Length => _len;
    public ReadOnlySpan<byte> Span => _buf.AsSpan(0, _len);
    public byte[] ToArray() => Span.ToArray();
    public void Clear() => _len = 0;

    public void Write(ReadOnlySpan<byte> s)
    {
        Ensure(s.Length);
        s.CopyTo(_buf.AsSpan(_len));
        _len += s.Length;
    }

    public void Varint(ulong v)
    {
        Ensure(10);
        while (v >= 0x80)
        {
            _buf[_len++] = (byte)(v | 0x80);
            v >>= 7;
        }
        _buf[_len++] = (byte)v;
    }

    public void Tag(uint number, int wireType) => Varint(((ulong)number << 3) | (uint)wireType);

    public void Bytes(uint number, ReadOnlySpan<byte> s)
    {
        Tag(number, Wire.Len);
        Varint((ulong)s.Length);
        Write(s);
    }

    public void String(uint number, string s)
    {
        int max = Encoding.UTF8.GetMaxByteCount(s.Length);
        Tag(number, Wire.Len);
        if (max < 128)
        {
            Span<byte> tmp = stackalloc byte[max];
            int n = Encoding.UTF8.GetBytes(s, tmp);
            Varint((ulong)n);
            Write(tmp[..n]);
        }
        else
        {
            byte[] b = Encoding.UTF8.GetBytes(s);
            Varint((ulong)b.Length);
            Write(b);
        }
    }

    public void Message(uint number, ProtoWriter m) => Bytes(number, m.Span);

    public void UInt(uint number, ulong v)
    {
        Tag(number, Wire.Varint);
        Varint(v);
    }

    public void Fixed64(uint number, ulong v)
    {
        Tag(number, Wire.I64);
        Ensure(8);
        BinaryPrimitives.WriteUInt64LittleEndian(_buf.AsSpan(_len), v);
        _len += 8;
    }

    public void Fixed32(uint number, uint v)
    {
        Tag(number, Wire.I32);
        Ensure(4);
        BinaryPrimitives.WriteUInt32LittleEndian(_buf.AsSpan(_len), v);
        _len += 4;
    }

    public void Double(uint number, double d) => Fixed64(number, BitConverter.DoubleToUInt64Bits(d));

    private void Ensure(int n)
    {
        if (_len + n > _buf.Length) Array.Resize(ref _buf, Math.Max(_buf.Length * 2, _len + n));
    }
}
