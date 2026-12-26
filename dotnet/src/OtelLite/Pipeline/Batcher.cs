using OtelLite.Proto;

namespace OtelLite.Pipeline;

/// <summary>
/// Pool for batch buffers (multi-MiB arrays on the large object heap).
/// <list type="bullet">
/// <item>ArrayPool.Shared caches up to 32 arrays per size per CPU core; batch buffers are rented on
/// receiver threads and returned on exporter threads, so they piled up there (1.3 GB after a max run).</item>
/// <item>A small fixed cap instead turns every overflow into large-object garbage that only a full GC
/// reclaims (2 GB peaks).</item>
/// </list>
/// So: reuse freely up to a retention cap, and every trim interval release the arrays that sat unused for
/// the whole interval (the low-water mark), so memory goes back once a load spike is over.
/// </summary>
internal static class BatchPool
{
    // Powers of two from 4 KiB to 1 MiB, then 1 MiB steps. A common 4.4 MiB
    // trace batch needs a 5 MiB buffer instead of rounding up to 8 MiB.
    private const int MinShift = 12;
    private const int MiB = 1 << 20;
    private const int SmallClasses = 20 - MinShift;
    private const int Classes = SmallClasses + 64;
    // One lock per size lets the stack reuse its storage and makes the
    // low-water mark consistent with the number of available buffers.
    private sealed class Bucket
    {
        internal readonly object Gate = new();
        internal readonly Stack<byte[]> Buffers = [];
        internal int LowWater;
    }

    private static readonly Bucket[] Buckets = Enumerable.Range(0, Classes).Select(_ => new Bucket()).ToArray();
    private static long s_retained;
    public static long Allocated, Dropped, Reused;

    /// <summary>Upper bound on idle bytes kept for reuse.</summary>
    public static long MaxRetainedBytes { get; set; } = 256L << 20;
    public static long RetainedBytes => Interlocked.Read(ref s_retained);

    private static int ClassOf(int size)
    {
        if (size > 64 * MiB) return -1;
        if (size >= MiB) return SmallClasses + (size - 1) / MiB;
        int shift = Math.Max(MinShift, 32 - System.Numerics.BitOperations.LeadingZeroCount((uint)Math.Max(size - 1, 1)));
        return shift - MinShift;
    }

    private static int Capacity(int c) =>
        c < SmallClasses ? 1 << (c + MinShift) : (c - SmallClasses + 1) * MiB;

    public static byte[] Rent(int size, bool waitForReuse = false)
    {
        int c = ClassOf(size);
        if (c < 0) return GC.AllocateUninitializedArray<byte>(size);
        // Neighbouring multi-MiB batches can share a pool even when the
        // average record size changes. Keep small requests in their own class.
        int last = c > SmallClasses && c + 1 < Classes ? c + 1 : c;
        for (int i = c; i <= last; i++)
            if (TryTake(Buckets[i], false) is { } available) return available;

        // A busy connector can briefly wait for the exporter to return a large
        // buffer. Never wait indefinitely or change the configured queue size.
        if (waitForReuse && c >= SmallClasses && TryTake(Buckets[c], true) is { } recycled) return recycled;
        Interlocked.Increment(ref Allocated);
        return GC.AllocateUninitializedArray<byte>(Capacity(c));
    }

    private static byte[]? TryTake(Bucket bucket, bool wait)
    {
        lock (bucket.Gate)
        {
            if (wait && bucket.Buffers.Count == 0) Monitor.Wait(bucket.Gate, 3);
            if (!bucket.Buffers.TryPop(out byte[]? a)) return null;
            bucket.LowWater = Math.Min(bucket.LowWater, bucket.Buffers.Count);
            Interlocked.Add(ref s_retained, -a.Length);
            Interlocked.Increment(ref Reused);
            return a;
        }
    }

    public static void Return(byte[] a)
    {
        int c = ClassOf(a.Length);
        if (c < 0 || a.Length != Capacity(c)) return;
        if (Interlocked.Add(ref s_retained, a.Length) > MaxRetainedBytes)
        {
            Interlocked.Add(ref s_retained, -a.Length);
            Interlocked.Increment(ref Dropped);
            return;
        }
        var bucket = Buckets[c];
        lock (bucket.Gate)
        {
            bucket.Buffers.Push(a);
            if (c >= SmallClasses) Monitor.Pulse(bucket.Gate);
        }
    }

    /// <summary>Releases arrays that were not needed since the previous trim. Returns the bytes released.</summary>
    public static long Trim()
    {
        long released = 0;
        foreach (var bucket in Buckets)
        {
            lock (bucket.Gate)
            {
                for (int i = 0; i < bucket.LowWater; i++) released += bucket.Buffers.Pop().Length;
                bucket.LowWater = bucket.Buffers.Count;
            }
        }
        Interlocked.Add(ref s_retained, -released);
        return released;
    }
}

/// <summary>A complete Export*ServiceRequest held in a pooled buffer.</summary>
public sealed class Batch
{
    public Signal Signal;
    public byte[] Buffer = [];
    public int Length;
    public long Items;
    internal string? Metadata;
    internal bool Retain;

    public ReadOnlyMemory<byte> Memory => Buffer.AsMemory(0, Length);

    private int _refs = 1;
    private MemoryBudget? _budget;

    /// <summary>Shares the batch with <paramref name="holders"/> exporters; the last <see cref="Done"/> frees it.</summary>
    public void Share(int holders, MemoryBudget budget)
    {
        _refs = holders;
        _budget = budget;
    }

    // The connector still holds a reference while handing the same immutable
    // buffer to downstream exporters. Its bytes are already in the budget.
    internal void AddHolders(int holders) => Interlocked.Add(ref _refs, holders);

    /// <summary>One holder is finished: the last one returns the buffer and releases its bytes from the budget.</summary>
    public void Done()
    {
        if (Interlocked.Decrement(ref _refs) != 0) return;
        _budget?.Add(-Length);
        Release();
    }

    public void Release()
    {
        if (Buffer.Length > 0) BatchPool.Return(Buffer);
        Buffer = [];
        Length = 0;
    }
}

public sealed class BatchOptions
{
    public long SendBatchSize { get; set; } = 8192;
    public long SendBatchMaxSize { get; set; } // 0 = unbounded
    public TimeSpan Timeout { get; set; } = TimeSpan.FromMilliseconds(200);
    /// <summary>Upper bound on a batch's encoded size, 0 = none (a byte "sizer"; the gRPC exporter sets 4 MiB).</summary>
    public int MaxBytes { get; set; }
}

/// <summary>Bytes held by the whole pipeline (pending batches, queued and in-flight exports).</summary>
public sealed class MemoryBudget
{
    private long _bytes;
    public long Bytes => Volatile.Read(ref _bytes);
    public void Add(long delta)
    {
        if (delta != 0) Interlocked.Add(ref _bytes, delta);
    }

    /// <summary>Atomically adds <paramref name="n"/> if that keeps the total within <paramref name="limit"/>.</summary>
    public bool TryReserve(long n, long limit)
    {
        long cur = Volatile.Read(ref _bytes);
        while (cur + n <= limit)
        {
            long seen = Interlocked.CompareExchange(ref _bytes, cur + n, cur);
            if (seen == cur) return true;
            cur = seen;
        }
        return false;
    }
}

/// <summary>
/// Batch-processor semantics (send_batch_size, timeout, send_batch_max_size) on raw protobuf bytes:
/// resource entries are concatenated, never re-encoded, except around a send_batch_max_size cut.
/// Thread-safe; the collector shards these to keep lock contention low.
/// </summary>
public sealed class Batcher
{
    private readonly record struct Entry(int Offset, int Size, long Items);

    private readonly Lock _lock = new();
    private readonly Signal _signal;
    private readonly long _size;
    private readonly long _max;
    private readonly long _timeoutTicks; // Stopwatch ticks
    private readonly int _maxBytes;
    private readonly Action<Batch> _emit;
    private readonly MemoryBudget? _budget;
    private readonly List<Entry> _entries = [];
    private byte[] _buf = [];
    private int _len;
    private long _items;
    private long _firstTicks;
    private int _sizeHint;
    internal bool PreferReuse { get; init; }

    public Batcher(Signal signal, BatchOptions options, Action<Batch> emit, MemoryBudget? budget)
    {
        _signal = signal;
        _size = Math.Max(1, options.SendBatchSize);
        _max = options.SendBatchMaxSize == 0 ? 0 : Math.Max(options.SendBatchMaxSize, _size);
        _timeoutTicks = (long)(options.Timeout.TotalSeconds * System.Diagnostics.Stopwatch.Frequency);
        _maxBytes = options.MaxBytes;
        _emit = emit;
        _budget = budget;
    }

    public long PendingItems
    {
        get
        {
            lock (_lock) return _items;
        }
    }

    /// <summary>
    /// Appends the resource entries of a validated request parsed from <paramref name="data"/>.
    /// <paramref name="prepaid"/> bytes were already reserved in the budget by the caller; only the
    /// difference is accounted, so the budget never overshoots while a request is added.
    /// </summary>
    public void Add(ReadOnlySpan<byte> data, List<ResourceEntry> resources, long nowTicks, long prepaid = 0)
    {
        if (resources.Count == 0)
        {
            _budget?.Add(-prepaid);
            return;
        }
        lock (_lock)
        {
            if (_entries.Count == 0) _firstTicks = nowTicks;
            int before = _len;
            int i = 0;
            while (i < resources.Count)
            {
                // Copy runs of adjacent entries with one copy (adjacent unless unknown fields sit between).
                int j = i;
                int runStart = resources[i].Offset;
                int runEnd = runStart + resources[i].Size;
                while (j + 1 < resources.Count && resources[j + 1].Offset == runEnd)
                {
                    j++;
                    runEnd += resources[j].Size;
                }
                for (int k = i; k <= j; k++)
                {
                    ResourceEntry r = resources[k];
                    _entries.Add(new Entry(_len + (r.Offset - runStart), r.Size, r.Items));
                    _items += r.Items;
                }
                Append(data.Slice(runStart, runEnd - runStart));
                i = j + 1;
            }
            _budget?.Add(_len - before - prepaid);
            if (_items >= _size || (_maxBytes > 0 && _len >= _maxBytes)) Drain(false);
        }
    }

    /// <summary>Emits pending data once the oldest item has waited for the timeout.</summary>
    public void Tick(long nowTicks)
    {
        lock (_lock)
        {
            if (_entries.Count > 0 && nowTicks - _firstTicks >= _timeoutTicks) Drain(true);
        }
    }

    public void Flush()
    {
        lock (_lock)
        {
            if (_entries.Count > 0) Drain(true);
        }
    }

    private void Append(ReadOnlySpan<byte> s)
    {
        if (_len + s.Length > _buf.Length)
        {
            int needed = checked(_len + s.Length);
            int cap = Math.Max(needed, _sizeHint);
            if (_len != 0)
            {
                // Once we have a sample, grow towards the expected batch size
                // without building a ladder of unused large arrays. Bound the
                // prediction for sparse traffic and very large configurations.
                long growth = Math.Min(2L * _buf.Length, Array.MaxLength);
                if (PreferReuse && _items >= 16 && _items < _size && _len >= 64 * 1024)
                {
                    long estimate = needed * Math.Min(_size, 1L << 30) / _items;
                    growth = Math.Clamp(estimate, Math.Min(_buf.Length + _buf.Length / 4L, Array.MaxLength),
                                        Math.Max(growth, Math.Min(32L * needed, 8L << 20)));
                }
                if (_maxBytes > 0) growth = Math.Min(growth, _maxBytes);
                cap = Math.Max(cap, (int)Math.Min(growth, Array.MaxLength));
            }
            bool busy = PreferReuse && _len == 0 && cap >= 1 << 20 && _budget?.Bytes >= 2L * cap;
            byte[] nb = BatchPool.Rent(cap, busy);
            _buf.AsSpan(0, _len).CopyTo(nb);
            if (_buf.Length > 0) BatchPool.Return(_buf);
            _buf = nb;
        }
        s.CopyTo(_buf.AsSpan(_len));
        _len += s.Length;
    }

    /// <summary>How many leading items fit in <paramref name="bytes"/> (with headroom for split wrappers).</summary>
    private long ItemsWithin(int bytes)
    {
        int limit = bytes - bytes / 16;
        long n = 0;
        int acc = 0;
        foreach (Entry e in _entries)
        {
            if (acc + e.Size <= limit)
            {
                acc += e.Size;
                n += e.Items;
                continue;
            }
            if (e.Items > 0 && acc < limit) n += Math.Max(1, e.Items * (limit - acc) / e.Size);
            break;
        }
        return Math.Max(n, 1);
    }

    private void Drain(bool all)
    {
        while (_items > 0 && (all || _items >= _size || (_maxBytes > 0 && _len >= _maxBytes)))
        {
            long max = _max;
            if (_maxBytes > 0 && _len > _maxBytes)
            {
                long fit = ItemsWithin(_maxBytes);
                if (fit < _items) max = max == 0 ? fit : Math.Min(max, fit);
            }
            if (max == 0 || _items <= max)
            {
                var b = new Batch { Signal = _signal, Buffer = _buf, Length = _len, Items = _items };
                _sizeHint = _len; // the pool already rounds up
                _buf = [];
                _len = 0;
                _entries.Clear();
                _items = 0;
                _emit(b);
                return;
            }
            EmitExactly(max);
        }
        if (_items == 0 && _entries.Count > 0) // only empty resource entries left
        {
            _budget?.Add(-_len);
            _len = 0;
            _entries.Clear();
        }
    }

    private void EmitExactly(long n)
    {
        var head = new ProtoWriter(Math.Max(256, _len));
        var rest = new ProtoWriter(256);
        var restEntries = new List<Entry>();
        long taken = 0;
        int i = 0;
        ReadOnlySpan<byte> buf = _buf.AsSpan(0, _len);
        for (; i < _entries.Count && taken < n; i++)
        {
            Entry e = _entries[i];
            ReadOnlySpan<byte> field = buf.Slice(e.Offset, e.Size);
            if (taken + e.Items <= n)
            {
                head.Write(field);
                taken += e.Items;
            }
            else
            {
                Otlp.SplitResource(_signal, field, n - taken, head, rest);
                restEntries.Add(new Entry(0, rest.Length, e.Items - (n - taken)));
                taken = n;
                i++;
                break;
            }
        }
        for (; i < _entries.Count; i++)
        {
            Entry e = _entries[i];
            restEntries.Add(new Entry(rest.Length, e.Size, e.Items));
            rest.Write(buf.Slice(e.Offset, e.Size));
        }

        byte[] batchBuf = BatchPool.Rent(Math.Max(1, head.Length));
        head.Span.CopyTo(batchBuf);
        var batch = new Batch { Signal = _signal, Buffer = batchBuf, Length = head.Length, Items = n };

        int before = _len;
        _len = 0;
        Append(rest.Span); // reuses _buf: it is at least as large as the rest
        _entries.Clear();
        _entries.AddRange(restEntries);
        _items -= n;
        _budget?.Add(_len + batch.Length - before);
        _emit(batch);
    }
}
