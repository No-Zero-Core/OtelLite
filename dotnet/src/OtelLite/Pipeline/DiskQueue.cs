using System.Diagnostics;
using OtelLite.Proto;

namespace OtelLite.Pipeline;

// Same little-endian header and sequence numbers as cpp/src/extensions.cpp.
// Completed files are the outstanding work list, including any in-flight request.
internal sealed class DiskQueue
{
    private const uint Magic = 0x4F544C51;
    private readonly string _directory;
    private readonly bool _fsync;
    private ulong _next = 1;
    internal readonly List<string> Pending = [];

    internal DiskQueue(string directory, bool fsync)
    {
        _directory = directory;
        _fsync = fsync;
        Directory.CreateDirectory(directory);
        foreach (var path in Directory.EnumerateFiles(directory, "*.otlq").Order(StringComparer.Ordinal))
        {
            if (!ulong.TryParse(Path.GetFileNameWithoutExtension(path), out ulong seq)) continue;
            _next = Math.Max(_next, checked(seq + 1));
            Pending.Add(path);
        }
    }

    internal string Save(Batch b)
    {
        string path = Path.Combine(_directory, (_next++).ToString("D20") + ".otlq");
        string tmp = path + ".tmp";
        var options = new FileStreamOptions {
            Mode = FileMode.Create,
            Access = FileAccess.Write,
            Share = FileShare.None
        };
        if (!OperatingSystem.IsWindows()) options.UnixCreateMode = UnixFileMode.UserRead | UnixFileMode.UserWrite;
        try
        {
            using (var file = new FileStream(tmp, options))
            using (var writer = new BinaryWriter(file))
            {
                writer.Write(Magic);
                writer.Write((uint)b.Signal);
                writer.Write(b.Items);
                writer.Write((long)b.Length);
                writer.Write(b.Memory.Span);
                file.Flush(_fsync);
            }
            File.Move(tmp, path);
            return path;
        }
        catch
        {
            File.Delete(tmp);
            throw;
        }
    }

    private static Batch Header(BinaryReader reader)
    {
        if (reader.ReadUInt32() != Magic) throw new InvalidDataException("invalid queue file");
        uint signal = reader.ReadUInt32();
        long items = reader.ReadInt64(), length = reader.ReadInt64();
        if (signal >= Otlp.SignalCount || items < 0 || length < 0 || length > Array.MaxLength || length != reader.BaseStream.Length - 24)
            throw new InvalidDataException("invalid queue header");
        return new Batch { Signal = (Signal)signal, Items = items, Length = (int)length };
    }

    internal (long Items, int Length) Inspect(string path)
    {
        using var reader = new BinaryReader(File.OpenRead(path));
        var b = Header(reader);
        return (b.Items, b.Length);
    }

    internal Batch Load(string path)
    {
        using var reader = new BinaryReader(File.OpenRead(path));
        var b = Header(reader);
        b.Buffer = BatchPool.Rent(b.Length);
        try { reader.BaseStream.ReadExactly(b.Buffer.AsSpan(0, b.Length)); }
        catch { b.Release(); throw; }
        return b;
    }
}

public sealed partial class Collector
{
    private readonly record struct QueuedBatch(Batch? Batch, string? Path, long Weight);

    private static long Weight(Exporter e, long items, int bytes) =>
        Math.Max(1, e.Cfg.QueueSizer switch { "items" => items, "bytes" => bytes, _ => 1 });

    private static void Schedule(Exporter e, QueuedBatch entry)
    {
        e.Weight += entry.Weight;
        if (!e.Queue!.Writer.TryWrite(entry))
        {
            e.Weight -= entry.Weight;
            throw new InvalidOperationException("export queue closed");
        }
    }

    private void Enqueue(Exporter e, Batch b)
    {
        bool queued = false;
        try
        {
            if (e.ConnectorQueue is { } connector)
            {
                while (!(queued = connector.TryAdd(b, 100)))
                    if (_stopping && Stopwatch.GetTimestamp() >= _shutdownDeadline) return;
                return;
            }
            long weight = Weight(e, b.Items, b.Length);
            if (weight > e.Cfg.QueueSize) return;
            lock (e.Queue!)
            {
                while (e.Weight > 0 && weight > e.Cfg.QueueSize - e.Weight)
                {
                    if (!e.Cfg.BlockOnOverflow || (_stopping && Stopwatch.GetTimestamp() >= _shutdownDeadline)) return;
                    Monitor.Wait(e.Queue, 100);
                }
                var entry = e.Disk == null ? new QueuedBatch(b, null, weight) : new QueuedBatch(null, e.Disk.Save(b), weight);
                Schedule(e, entry);
                queued = true;
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or InvalidOperationException)
        {
            Log($"{e.Cfg.Name}: could not queue batch: {ex.Message}");
        }
        finally
        {
            if (!queued)
            {
                Interlocked.Add(ref Stats.DroppedItems, b.Items);
                Interlocked.Add(ref e.Dropped[(int)b.Signal], b.Items);
            }
            if (!queued || e.Disk != null) b.Done();
        }
    }
}
