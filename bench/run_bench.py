#!/usr/bin/env python3
"""Benchmarks the Go, C++ and .NET collectors under identical OTLP/HTTP load.

For each implementation: start the validating sink and the collector, measure idle memory, then run
each scenario with the same load generator, sampling the collector's RSS and CPU time throughout.
After every scenario it waits until the sink has every accepted item, so a run that loses data shows
up as a loss, not as a fast result.

usage: run_bench.py [--impls go,cpp,dotnet-jit,dotnet-aot] [--duration 20] [--out results/bench.json]
"""
import argparse
import json
import os
import resource
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOADGEN = f"{ROOT}/cpp/build/otl-loadgen"
SINK = f"{ROOT}/cpp/build/otl-sink"
LISTEN, EXPORT = 4318, 5318

IMPLS = {
    "go": {
        "label": "Go (otelcorecol v0.166.0)",
        "cmd": [os.environ.get("GO_COLLECTOR", f"{ROOT}/upstream/opentelemetry-collector/bin/otelcorecol_darwin_arm64"), "--config",
                f"{ROOT}/bench/configs/go-collector.yaml"],
        "env": {"OTEL_LISTEN": f"127.0.0.1:{LISTEN}", "OTEL_EXPORT": f"http://127.0.0.1:{EXPORT}",
                "OTEL_COMPRESSION": "none"},
    },
    "cpp": {
        "label": "C++ (otelcol-cpp)",
        "cmd": [f"{ROOT}/cpp/build/otelcol-cpp", "--listen", f"127.0.0.1:{LISTEN}", "--endpoint",
                f"http://127.0.0.1:{EXPORT}"],
    },
    "dotnet-jit": {
        "label": ".NET 10 JIT (otelcol-dotnet)",
        "cmd": ["dotnet", f"{ROOT}/bin/dotnet-jit/otelcol-dotnet.dll", "--listen", f"127.0.0.1:{LISTEN}",
                "--endpoint", f"http://127.0.0.1:{EXPORT}"],
    },
    "dotnet-aot": {
        "label": ".NET 10 NativeAOT (otelcol-dotnet)",
        "cmd": [f"{ROOT}/bin/dotnet-aot/otelcol-dotnet", "--listen", f"127.0.0.1:{LISTEN}", "--endpoint",
                f"http://127.0.0.1:{EXPORT}"],
    },
}

# GC experiments for .NET: same binaries, different runtime GC settings.
for base in ("dotnet-jit", "dotnet-aot"):
    IMPLS[base + "-wks"] = dict(IMPLS[base], label=IMPLS[base]["label"] + " + workstation GC",
                                env={"DOTNET_gcServer": "0"})
    IMPLS[base + "-conserve"] = dict(IMPLS[base], label=IMPLS[base]["label"] + " + server GC, conserve memory",
                                     env={"DOTNET_GCConserveMemory": "7"})

# name, signal, connections, rate (requests/s, 0 = flat out), items per request
SCENARIOS = [
    ("traces @ 50k spans/s", "traces", 32, 500, 100),
    ("traces @ 200k spans/s", "traces", 64, 2000, 100),
    ("traces, max throughput", "traces", 64, 0, 100),
    ("logs, max throughput", "logs", 64, 0, 100),
]


def port_open(port):
    with socket.socket() as s:
        s.settimeout(0.2)
        return s.connect_ex(("127.0.0.1", port)) == 0


def wait_port(port, timeout=30):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if port_open(port):
            return time.time() - t0
        time.sleep(0.02)
    raise RuntimeError(f"port {port} never opened")


def ps(pid, field):
    out = subprocess.run(["ps", "-o", f"{field}=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()
    return out


def cpu_seconds(pid):
    t = ps(pid, "time")  # [[dd-]hh:]mm:ss.ss
    if not t:
        return None
    days = 0
    if "-" in t:
        d, t = t.split("-", 1)
        days = int(d)
    parts = [float(p) for p in t.split(":")]
    secs = 0.0
    for p in parts:
        secs = secs * 60 + p
    return days * 86400 + secs


_libproc = None


def footprint_mib(pid):
    """Physical footprint (private memory: dirty + compressed + IOKit), the metric Activity Monitor shows.
    Unlike RSS it does not count clean pages of shared system libraries."""
    global _libproc
    import ctypes
    if _libproc is None:
        _libproc = ctypes.CDLL("/usr/lib/libproc.dylib")
    buf = (ctypes.c_uint64 * 64)()
    if _libproc.proc_pid_rusage(int(pid), 2, ctypes.byref(buf)) != 0:  # RUSAGE_INFO_V2
        return None
    # rusage_info_v2: uuid[16] then u64 user, system, pkg_idle_wkups, interrupt_wkups, pageins,
    # wired_size, resident_size, phys_footprint, ...
    return buf[2 + 7] / 2**20


def rss_mib(pid):
    v = ps(pid, "rss")
    return int(v) / 1024 if v else None


class Sampler(threading.Thread):
    def __init__(self, pid, interval=0.2):
        super().__init__(daemon=True)
        self.pid, self.interval = pid, interval
        self.samples = []
        self.footprints = []
        self.stop_evt = threading.Event()

    def run(self):
        while not self.stop_evt.is_set():
            r = rss_mib(self.pid)
            if r is not None:
                self.samples.append(r)
            f = footprint_mib(self.pid)
            if f is not None:
                self.footprints.append(f)
            self.stop_evt.wait(self.interval)

    def stop(self):
        self.stop_evt.set()
        self.join()


def sink_stats():
    with urllib.request.urlopen(f"http://127.0.0.1:{EXPORT}/stats", timeout=5) as r:
        return json.loads(r.read())


def sink_reset():
    urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{EXPORT}/reset", method="POST"), timeout=5).read()


def loadgen(sig, conns, rate, items, duration):
    cmd = [LOADGEN, "--target", f"http://127.0.0.1:{LISTEN}", "--signal", sig, "--connections", str(conns),
           "--duration", str(duration), "--items", str(items), "--payloads", "32", "--json"] + LOADGEN_EXTRA
    if rate:
        cmd += ["--rate", str(rate)]
    out = subprocess.run(cmd, capture_output=True, text=True)
    out.check_returncode()
    return json.loads(out.stdout.strip().splitlines()[-1])


def wait_delivered(sig, want, timeout=60):
    t0, last, stable = time.time(), None, 0
    while time.time() - t0 < timeout:
        got = sink_stats()[sig]
        if got >= want:
            return got, time.time() - t0
        stable = stable + 1 if got == last else 0
        if stable > 40:  # nothing moved for 10 s
            break
        last = got
        time.sleep(0.25)
    return sink_stats()[sig], time.time() - t0


REPEATS = 3
LOADGEN_EXTRA = []  # e.g. ["--encoding", "json", "--compression", "zstd"]


def sink_mode(mode):
    urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{EXPORT}/mode/{mode}", method="POST"), timeout=5).read()


def measure(name, proc, sink, title, sig, conns, rate, items, duration):
    sampler = Sampler(proc.pid)
    ru0 = resource.getrusage(resource.RUSAGE_CHILDREN)
    s0 = cpu_seconds(sink.pid)
    c0, t0 = cpu_seconds(proc.pid), time.time()
    sampler.start()
    lg = loadgen(sig, conns, rate, items, duration)
    t_load = time.time() - t0
    c_load = cpu_seconds(proc.pid)
    s_load = cpu_seconds(sink.pid)
    ru1 = resource.getrusage(resource.RUSAGE_CHILDREN)
    lg_cpu = (ru1.ru_utime + ru1.ru_stime) - (ru0.ru_utime + ru0.ru_stime)
    delivered, drain_s = wait_delivered(sig, lg["items"])
    sampler.stop()
    c1 = cpu_seconds(proc.pid)
    s = sampler.samples or [0]
    fp = sampler.footprints or [0]
    row = {
        "scenario": title, "signal": sig, "connections": conns, "target_rps": rate,
        "accepted_items_per_s": round(lg["items_per_s"]), "accepted_rps": round(lg["rps"]),
        "refused": lg["refused"], "errors": lg["errors"],
        "p50_ms": lg["p50_ms"], "p99_ms": lg["p99_ms"], "max_ms": lg["max_ms"],
        "sent_items": lg["items"], "delivered_items": delivered, "lost_items": lg["items"] - delivered,
        "drain_s": round(drain_s, 2),
        "cpu_cores_during_load": round((c_load - c0) / t_load, 2),
        "sink_cores": round((s_load - s0) / t_load, 2),
        "loadgen_cores": round(lg_cpu / t_load, 2),
        "cpu_seconds_total": round(c1 - c0, 2),
        "cpu_ms_per_million_items": round((c1 - c0) * 1000 / max(lg["items"], 1) * 1e6, 1),
        "peak_rss_mib": round(max(s), 1), "avg_rss_mib": round(sum(s) / len(s), 1),
        "peak_footprint_mib": round(max(fp), 1), "avg_footprint_mib": round(sum(fp) / len(fp), 1),
    }
    sink_reset()
    time.sleep(2)
    return row


def run_impl(name, duration, log):
    spec = IMPLS[name]
    for p in (LISTEN, EXPORT):
        if port_open(p):
            raise RuntimeError(f"port {p} is busy; stop whatever is using it")
    sink = subprocess.Popen([SINK, "--listen", f"127.0.0.1:{EXPORT}", "--workers", "4"], stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL)
    wait_port(EXPORT)
    env = dict(os.environ, **spec.get("env", {}))
    t_launch = time.time()
    proc = subprocess.Popen(spec["cmd"], env=env, stdout=subprocess.DEVNULL, stderr=log)
    result = {"impl": name, "label": spec["label"], "scenarios": []}
    try:
        wait_port(LISTEN)
        result["startup_s"] = round(time.time() - t_launch, 3)
        time.sleep(2)
        result["idle_rss_mib"] = round(rss_mib(proc.pid), 1)
        result["idle_footprint_mib"] = round(footprint_mib(proc.pid), 1)

        # Warm-up (JIT tiering, connection pools, allocator), not measured.
        loadgen("traces", 32, 1000, 100, 5)
        time.sleep(1.5)
        sink_reset()

        for title, sig, conns, rate, items in SCENARIOS:
            # Saturation runs switch the sink to count-only mode so it is not the bottleneck (it still
            # counts every item, so losses show up), and repeat to take the median: one shared
            # 10-core machine is noisy. Fixed-rate runs keep full validation of everything received.
            saturation = rate == 0
            sink_mode("count" if saturation else "validate")
            rows = [measure(name, proc, sink, title, sig, conns, rate, items, duration)
                    for _ in range(REPEATS if saturation else 1)]
            sink_mode("validate")
            rows.sort(key=lambda r: r["accepted_items_per_s"])
            row = dict(rows[len(rows) // 2])
            row["sink_mode"] = "count" if saturation else "validate"
            row["repeats_items_per_s"] = [r["accepted_items_per_s"] for r in rows]
            row["lost_items"] = sum(r["lost_items"] for r in rows)
            row["refused"] = sum(r["refused"] for r in rows)
            row["errors"] = sum(r["errors"] for r in rows)
            if any(r["lost_items"] or r["errors"] or not r["sent_items"] for r in rows):
                raise RuntimeError(f"{name} {title}: incomplete delivery: {rows}")
            result["scenarios"].append(row)
            print(f"  {name:11} {title:26} {row['accepted_items_per_s']:>10,} items/s  "
                  f"cpu={row['cpu_cores_during_load']:5.2f} cores ({row['cpu_ms_per_million_items'] / 1000:.2f} cpu-s/M)  "
                  f"footprint={row['peak_footprint_mib']:7.1f} MiB  p99={row['p99_ms']:7.2f} ms  "
                  f"refused={row['refused']}  lost={row['lost_items']}  runs={row['repeats_items_per_s']}", flush=True)
        result["rss_after_load_mib"] = round(rss_mib(proc.pid), 1)
        result["footprint_after_load_mib"] = round(footprint_mib(proc.pid), 1)
    finally:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=30)
        except subprocess.TimeoutExpired:
            proc.kill()
        sink.terminate()
        sink.wait()
    return result


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--impls", default="go,cpp,dotnet-jit,dotnet-aot")
    ap.add_argument("--duration", type=float, default=20)
    ap.add_argument("--out", default=f"{ROOT}/results/bench.json")
    ap.add_argument("--repeats", type=int, default=3, help="runs per saturation scenario (median reported)")
    ap.add_argument("--scenarios", default="", help="comma-separated scenario indexes to run (default all)")
    ap.add_argument("--encoding", default="proto", choices=["proto", "json"], help="request body encoding sent by the load generator")
    ap.add_argument("--compression", default="", help="request compression sent by the load generator (gzip, zstd, snappy, lz4, ...)")
    a = ap.parse_args()
    global REPEATS
    REPEATS = max(1, a.repeats)
    if a.encoding == "json":
        LOADGEN_EXTRA.extend(["--encoding", "json"])
    if a.compression:
        LOADGEN_EXTRA.extend(["--compression", a.compression])
    if a.scenarios:
        keep = [int(i) for i in a.scenarios.split(",")]
        SCENARIOS[:] = [SCENARIOS[i] for i in keep]
    machine = subprocess.run(["sysctl", "-n", "machdep.cpu.brand_string", "hw.ncpu", "hw.memsize"], capture_output=True,
                             text=True).stdout.split("\n")
    results = {"machine": {"cpu": machine[0], "cores": int(machine[1]), "memory_gib": int(machine[2]) // 2**30},
               "duration_s": a.duration, "runs": []}
    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    with open(a.out.replace(".json", ".log"), "w") as log:
        for name in a.impls.split(","):
            print(f"== {IMPLS[name]['label']}", flush=True)
            results["runs"].append(run_impl(name, a.duration, log))
            with open(a.out, "w") as f:
                json.dump(results, f, indent=2)
    print(f"wrote {a.out}")


if __name__ == "__main__":
    sys.exit(main())
