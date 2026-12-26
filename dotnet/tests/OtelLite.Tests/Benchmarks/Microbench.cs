using System.Diagnostics;
using OtelLite.Pipeline;
using OtelLite.Proto;

namespace OtelLite.Tests;

/// <summary>Single-thread throughput of the hot functions (same cases as cpp/app/microbench_main.cpp).</summary>
public static class Microbench
{
    private static void Run(string name, byte[][] reqs, long itemsPerReq, Action<byte[]> fn)
    {
        int i = 0;
        for (int w = 0; w < 2000; w++) fn(reqs[i++ % reqs.Length]); // warm-up (and JIT tiering)
        long n = 0, bytes = 0;
        var sw = Stopwatch.StartNew();
        while (sw.ElapsedMilliseconds < 1000)
        {
            for (int k = 0; k < 64; k++)
            {
                byte[] r = reqs[i++ % reqs.Length];
                fn(r);
                bytes += r.Length;
                n++;
            }
        }
        double s = sw.Elapsed.TotalSeconds;
        Console.WriteLine($"{name,-34} {bytes / s / 1e6,10:F0} MB/s {n * itemsPerReq / s,12:F0} items/s per core {sw.Elapsed.TotalNanoseconds / n,9:F0} ns/request");
    }

    public static void Run()
    {
        const int items = 100;
        foreach (Signal sig in new[] { Signal.Traces, Signal.Logs, Signal.Metrics })
        {
            byte[][] reqs = Enumerable.Range(1, 32).Select(k => Gen.Request(sig, (ulong)k, items)).ToArray();
            var res = new List<ResourceEntry>();
            string tag = Otlp.Name(sig);
            Run($"{tag}: validate+count (ParseRequest)", reqs, items, r => Otlp.ParseRequest(sig, r, res, out _, out _));
            var budget = new MemoryBudget();
            var b = new Batcher(sig, new BatchOptions { SendBatchSize = 8192, Timeout = TimeSpan.FromSeconds(1) },
                x => { budget.Add(-x.Length); x.Release(); }, budget);
            Run($"{tag}: parse + batch", reqs, items, r =>
            {
                Otlp.ParseRequest(sig, r, res, out _, out _);
                b.Add(r, res, 0);
            });
        }
    }
}
