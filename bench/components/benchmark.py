"""Component benchmark. Run from the project root with --go /path/to/otelcol-contrib."""
import argparse
import contextlib
import json
import os
import statistics
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / 'bench'))
import run_bench as bench

ORDER = ['go', 'cpp', 'dotnet-jit', 'dotnet-aot']
PLAN = {
    'protobuf': (20, [0,1,2,3], [], ORDER),
    'json': (15, [0,2], ['--encoding','json'], ORDER),
    'zstd': (15, [0,2], ['--compression','zstd'], ORDER),
    'reverse': (20, [0,1], [], ORDER[::-1]),
    'rotated': (20, [0,1], [], ['dotnet-jit','go','dotnet-aot','cpp']),
}

class Counts:
    def __init__(self):
        self.lock = threading.Lock()
        self.reset()

    def reset(self):
        with self.lock:
            self.values = dict(traces=0, logs=0, points=0, invalid=0, bad_resource=0, events=0)

    def snapshot(self):
        with self.lock:
            return self.values.copy()

    def add(self, payload):
        change = {k:0 for k in self.snapshot()}
        for rm in payload['resourceMetrics']:
            attrs = {a['key']:a['value'].get('stringValue') for a in rm['resource']['attributes']}
            if not (attrs.get('bench.region')=='local' and attrs.get('bench.zone')=='loopback'
                    and attrs.get('k8s.pod.ip')=='127.0.0.1'):
                change['bad_resource'] += 1
            for scope in rm['scopeMetrics']:
                for m in scope.get('metrics',[]):
                    k = {'bench.spans':'traces','bench.logs':'logs','trace.span.event.count':'events'}[m['name']]
                    for p in m['sum']['dataPoints']:
                        change[k] += int(p['asInt'])
                        change['points'] += 1
        with self.lock:
            for k,v in change.items():
                self.values[k] += v

class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self,*args):
        pass

    def do_POST(self):
        try:
            if self.path != '/v1/metrics':
                raise ValueError(self.path)
            if self.headers.get('Transfer-Encoding','').lower() == 'chunked':
                parts=[]
                while (size:=int(self.rfile.readline().strip(),16)):
                    parts.append(self.rfile.read(size))
                    self.rfile.read(2)
                self.rfile.readline()
                data=b''.join(parts)
            else:
                data=self.rfile.read(int(self.headers['Content-Length']))
            self.server.counts.add(json.loads(data))
        except Exception as exc:
            with self.server.counts.lock:
                if not self.server.counts.values['invalid']:
                    print('Invalid metric',repr(exc),flush=True)
                self.server.counts.values['invalid']+=1
            self.send_error(400)
            return
        self.send_response(200)
        self.send_header('Content-Type','application/json')
        self.send_header('Content-Length','2')
        self.end_headers()
        self.wfile.write(b'{}')

@contextlib.contextmanager
def launch(cmd, env, log):
    p=subprocess.Popen(cmd, env=env, stdout=log, stderr=subprocess.STDOUT)
    try:
        yield p
    finally:
        if p.poll() is None:
            p.terminate()
            try:
                p.wait(timeout=40)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
                raise
        if p.returncode != 0:
            raise RuntimeError(f'{cmd[0]} exited {p.returncode}, see {log.name}')

def drain(proc, counts, signal, want):
    start=time.monotonic()
    last=None
    last_progress=start
    while True:
        sink=bench.sink_stats()
        side=counts.snapshot()
        now=time.monotonic()
        state=(sink[signal],side[signal])
        if state!=last:
            last=state
            last_progress=now
        if min(state)>=want or now-last_progress>8 or now-start>120 or proc.poll() is not None:
            break
        time.sleep(.1)
    return sink,side,now-start

def measure(proc,counts,idx,duration,warm=False,smoke=False):
    title,signal,conns,rate,items=bench.SCENARIOS[idx]
    if warm:
        conns,rate=32,1000
    if smoke:
        rate=20
    mode='validate' if rate else 'count'
    bench.sink_mode(mode)
    bench.sink_reset()
    counts.reset()
    sampler=bench.Sampler(proc.pid)
    start_cpu=bench.cpu_seconds(proc.pid)
    start=time.monotonic()
    sampler.start()
    try:
        lg=bench.loadgen(signal,conns,rate,items,duration)
        load=time.monotonic()-start
        load_cpu=bench.cpu_seconds(proc.pid)
        at_stop=bench.sink_stats()[signal]
        sink,side,wait=drain(proc,counts,signal,lg['items'])
        elapsed=time.monotonic()-start
        total_cpu=bench.cpu_seconds(proc.pid)-start_cpu
        # Detect late arrivals before resetting counters for the next trial.
        time.sleep(.35)
        sink,side=bench.sink_stats(),counts.snapshot()
    finally:
        sampler.stop()
    wanted=lg['items']
    other='logs' if signal=='traces' else 'traces'
    good=(wanted>0 and wanted==sink[signal]==side[signal]
          and sink[other]==side[other]==side['invalid']==side['bad_resource']==side['events']==0
          and sink['invalid']==sink['failed']==lg['errors']==0)
    row=dict(key=idx, scenario=title, signal=signal, connections=conns, target_rps=rate,
        duration_s=duration, delivered_at_stop=at_stop, load_s=round(load,4), drain_s=round(wait,4),
        accepted_items_per_s=lg['items_per_s'], delivered_per_s=round(sink[signal]/elapsed,1),
        sent_items=wanted,delivered_items=sink[signal], lost_items=wanted-sink[signal],
        scheduled=int(rate*items*duration) if rate else None,refused=lg['refused'],errors=lg['errors'],
        p50_ms=lg['p50_ms'],p99_ms=lg['p99_ms'],max_ms=lg['max_ms'],
        peak_footprint_mib=round(max(sampler.footprints),1),peak_rss_mib=round(max(sampler.samples),1),
        cpu_cores=round((load_cpu-start_cpu)/load,4), cpu_seconds=round(total_cpu,3),
        cpu_s_per_million=round(total_cpu*1e6/max(1,wanted),5),sink_mode=mode,sink=sink,
        counts=side,ok=good)
    print('  ', 'warmup' if warm else ('probe '+signal if smoke else title), f"{wanted:,} accepted, {sink[signal]:,} delivered, {side[signal]:,} counted | {lg['items_per_s']:,.0f}/s, drain {wait:.2f}s, {row['cpu_cores']:.2f} cores, {row['peak_footprint_mib']:.1f} MiB, p99 {row['p99_ms']:.2f} ms, refused {lg['refused']}",flush=True)
    return row

def run(impl, suite, go, folder, counts, smoke):
    duration,keys,opts,_=PLAN[suite]
    bench.LOADGEN_EXTRA[:]=opts
    commands={'go':[go], 'cpp':[ROOT/'cpp/build/otelcol-cpp'],
        'dotnet-jit':['dotnet',ROOT/'bin/dotnet-jit/otelcol-dotnet.dll'],
        'dotnet-aot':[ROOT/'bin/dotnet-aot/otelcol-dotnet']}
    cmd=commands[impl]+['--config',HERE/'pipeline.yaml']
    env=dict(os.environ,OTEL_RESOURCE_ATTRIBUTES='bench.zone=loopback',
             DOTNET_CLI_TELEMETRY_OPTOUT='1')
    print(suite,impl, time.strftime('%H:%M:%S'),flush=True)
    if any(bench.port_open(p) for p in (4317,4318,5318)):
        raise RuntimeError('Collector ports already in use')
    file=folder/(suite+'-'+impl+'.json')
    if file.exists():
        raise FileExistsError(file)
    data=dict(impl=impl,suite=suite,trials=[])
    def save():
        file.write_text(json.dumps(data,indent=2)+'\n')
    with file.with_suffix('.log').open('w') as log, \
         launch([bench.SINK,'--listen','127.0.0.1:5318','--workers','4'],env,log):
        bench.wait_port(5318)
        t=time.monotonic()
        with launch(cmd,env,log) as p:
            while not bench.port_open(4318):
                if p.poll() is not None or time.monotonic()-t>30:
                    raise RuntimeError(f'Collector startup failed. Check {log.name}')
                time.sleep(.02)
            data['startup_s']=round(time.monotonic()-t,3)
            time.sleep(.3 if smoke else 2)
            data['idle_footprint_mib']=round(bench.footprint_mib(p.pid),1)
            if not smoke:
                data['warmup']=measure(p,counts,0,5,warm=True)
                save()
                if not data['warmup']['ok']:
                    raise RuntimeError('Warm-up delivery failed')
                time.sleep(1.15)
            for k in ([0,3] if smoke else keys):
                for _ in range(3 if not smoke and k>=2 else 1):
                    row=measure(p,counts,k,.5 if smoke else duration,smoke=smoke)
                    data['trials'].append(row)
                    save()
                    if not row['ok']:
                        raise RuntimeError('Delivery mismatch '+str(row))
                    time.sleep(.15 if smoke else 1.65)
    data['complete']=True
    save()

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--go',required=True,type=Path)
    ap.add_argument('--out',type=Path,required=True)
    ap.add_argument('--smoke',action='store_true')
    ap.add_argument('--suite',choices=PLAN)
    ap.add_argument('--impl',choices=ORDER)
    a=ap.parse_args()
    a.out.mkdir(exist_ok=True,parents=True)
    counts=Counts()
    with ThreadingHTTPServer(('127.0.0.1',5319),Handler) as server:
        server.counts=counts
        threading.Thread(target=server.serve_forever,daemon=True).start()
        try:
            for suite in ([a.suite] if a.suite else (['protobuf'] if a.smoke else PLAN)):
                for impl in ([a.impl] if a.impl else PLAN[suite][3]):
                    run(impl,suite,a.go,a.out,counts,a.smoke)
        finally:
            server.shutdown()

if __name__=='__main__':
    main()
