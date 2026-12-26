"""Verify previously unseen trace IDs and intentional filtering outside timed trials."""
import argparse
import http.client
import json
import os
import threading
import time
from pathlib import Path
from benchmark import HERE, ROOT, ORDER, ThreadingHTTPServer, Handler, Counts, bench, launch, drain

def probe(exe, counts, out, name):
    # 64 independent requests. One health span in each should be filtered.
    packets=[]
    for i in range(64):
        spans=[]
        for j in range(100):
            key=i*100+j+1
            spans.append({'traceId':f'{key:032x}', 'spanId':f'{key:016x}',
                          'name':'health' if not j else 'checkout',
                          'events':[{'name':'cache.miss'}]})
        packets.append(json.dumps({'resourceSpans':[{'scopeSpans':[{'spans':spans}]}]}).encode())
    env=dict(os.environ,OTEL_RESOURCE_ATTRIBUTES='bench.zone=loopback')
    result=[]
    with (out/(name+'.log')).open('w') as log, \
         launch([bench.SINK,'--listen','127.0.0.1:5318','--workers','4'],env,log):
        bench.wait_port(5318)
        with launch(exe+['--config',HERE/'pipeline.yaml'],env,log) as p:
            bench.wait_port(4318)
            time.sleep(1)
            conn=http.client.HTTPConnection('127.0.0.1',4318,timeout=10)
            for stage in ['new','replay']:
                bench.sink_reset()
                counts.reset()
                start=time.monotonic()
                for idx,packet in enumerate(packets):
                    time.sleep(max(0,start+idx/16-time.monotonic()))
                    conn.request('POST','/v1/traces',packet,{'Content-Type':'application/json'})
                    resp=conn.getresponse()
                    resp.read()
                    if resp.status!=200:
                        raise RuntimeError(f'{name} {stage} HTTP {resp.status}')
                at_stop=bench.sink_stats()['traces']
                want=64*99
                sink,side,wait=drain(p,counts,'traces',want)
                time.sleep(.5)
                sink,side=bench.sink_stats(),counts.snapshot()
                row=dict(stage=stage,sent=6400,expected=want,delivered_at_stop=at_stop,
                         drain_s=round(wait,3),delivered=sink['traces'],counts=side)
                print(name,row,flush=True)
                result.append(row)
                if not (sink['traces']==side['traces']==want and
                        side['events']==side['invalid']==side['bad_resource']==sink['invalid']==sink['failed']==0):
                    raise RuntimeError('Probe mismatch')
            conn.close()
    (out/(name+'.json')).write_text(json.dumps(result,indent=2)+'\n')

if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('--go',type=Path,required=True)
    ap.add_argument('--out',type=Path,required=True)
    args=ap.parse_args()
    args.out.mkdir(parents=True,exist_ok=False)
    executables=[[args.go],[ROOT/'cpp/build/otelcol-cpp'],
                 ['dotnet',ROOT/'bin/dotnet-jit/otelcol-dotnet.dll'],
                 [ROOT/'bin/dotnet-aot/otelcol-dotnet']]
    if any(bench.port_open(n) for n in (4317,4318,5318)):
        raise RuntimeError('Collector ports already in use')
    with ThreadingHTTPServer(('127.0.0.1',5319),Handler) as server:
        server.counts=Counts()
        threading.Thread(target=server.serve_forever,daemon=True).start()
        try:
            for name,exe in zip(ORDER,executables):
                probe(exe,server.counts,args.out,name)
        finally:
            server.shutdown()
