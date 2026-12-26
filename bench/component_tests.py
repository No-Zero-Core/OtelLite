"""Loopback component tests. Pass one or more published collector executables."""
import argparse
import contextlib
import http.client
import json
import shutil
import socket
import ssl
import subprocess
import tempfile
import time
from pathlib import Path

HOST = "127.0.0.1"
SPAN = {"traceId": "01" * 16, "spanId": "02" * 8, "name": "keep"}
PROFILES = {"resourceProfiles": [{"scopeProfiles": [{"profiles": [
    {"sampleType": {"typeStrindex": 1}, "samples": [{"values": ["-1", "5"]}]}
]}]}], "dictionary": {"stringTable": ["", "cpu"]}}


def traces(*names):
    return {"resourceSpans": [{"scopeSpans": [{"spans": [dict(SPAN, name=n) for n in names]}]}]}


def ports(count):
    with contextlib.ExitStack() as stack:
        socks = [stack.enter_context(socket.socket()) for _ in range(count)]
        for sock in socks:
            sock.bind((HOST, 0))
        return [sock.getsockname()[1] for sock in socks]


def wait_for(test, description, process=None, timeout=8):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if process and process.poll() is not None:
            raise AssertionError(f"startup failed with exit code {process.returncode}")
        try:
            if test():
                return
        except (OSError, http.client.HTTPException):
            pass
        time.sleep(0.05)
    raise AssertionError(f"timeout waiting for {description}")


def request(port, path, data=None, headers=None, status=200, tls=None):
    if tls:
        conn = http.client.HTTPSConnection(HOST, port, timeout=3, context=tls)
    else:
        conn = http.client.HTTPConnection(HOST, port, timeout=3)
    with contextlib.closing(conn):
        if data is None:
            conn.request("GET", path)
        else:
            conn.request("POST", path, json.dumps(data).encode(),
                         {"Content-Type": "application/json", **(headers or {})})
        resp = conn.getresponse()
        body = resp.read()
        assert resp.status == status, (path, resp.status, body)
        return body


@contextlib.contextmanager
def collector(exe, root, config, *extra):
    health, = ports(1)
    config = config.replace("extensions:\n", f"extensions:\n  health_check: {{endpoint: {HOST}:{health}}}\n", 1)
    if "  extensions: [" in config:
        config = config.replace("  extensions: [", "  extensions: [health_check, ", 1)
    else:
        config = config.replace("service:\n", "service:\n  extensions: [health_check]\n")
    if "  health_check:" not in config:
        config = f"extensions:\n  health_check: {{endpoint: {HOST}:{health}}}\n" + config
    with running(exe, root, config, health, *extra):
        yield


@contextlib.contextmanager
def running(exe, root, config, health, *extra, expected=None, startup_timeout=8):
    name = root / f"config-{health}.yaml"
    name.write_text(config)
    with tempfile.TemporaryFile() as log:
        proc = subprocess.Popen([exe, "--config", name, *extra], cwd=root, stdout=log, stderr=log)
        try:
            try:
                wait_for(lambda: request(health, "/"), "health endpoint", proc, startup_timeout)
                yield
            finally:
                if proc.poll() is None:
                    proc.terminate()
                    try:
                        proc.wait(timeout=14)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait()
                        raise
        except BaseException:
            log.seek(0)
            print(log.read().decode(errors="replace"), flush=True)
            raise
        log.seek(0)
        output = log.read().decode(errors="replace")
        assert proc.returncode == 0 and "buffered_bytes=0" in output, output
        assert "runtime error:" not in output and "ERROR: AddressSanitizer" not in output, output
        if expected:
            assert expected in output and "dropped=0" in output, output


def example(exe, root):
    # Exercise the shipped files without claiming the user's standard ports.
    grpc, http, health = ports(3)
    config = (exe.parent / "local.yaml").read_text()
    for old, new in ((4317, grpc), (4318, http), (13133, health)):
        config = config.replace(f"{HOST}:{old}", f"{HOST}:{new}")
    record = json.loads((exe.parent / "log.json").read_text())
    with running(exe, root, config, health, startup_timeout=45,
                 expected="exported{traces=0 metrics=0 logs=1 profiles=0}"):
        request(http, "/v1/logs", record)


def rows(root, file):
    return [json.loads(line) for line in (root / file).read_text().splitlines()]


def pipeline(exe, root):
    http, = ports(1)
    (root / "overlay.yaml").write_text("processors:\n  probabilistic_sampler:\n    sampling_percentage: 100\n")
    config = """
receivers:
  otlp:
    protocols:
      http: {endpoint: 127.0.0.1:0}
processors:
  attributes:
    actions: [{key: checked, action: upsert, value: yes}]
  resource:
    attributes: [{key: region, action: upsert, value: test}]
  filter:
    traces:
      span: ['name == "skip"']
  transform:
    trace_statements:
      - >-
        set(name,
        "renamed")
  probabilistic_sampler: {sampling_percentage: 0}
  tail_sampling:
    decision_wait: 30s
    policies: [{name: all, type: always_sample}]
  batch: {timeout: 30s}
connectors:
  forward: {}
  routing:
    table:
      - context: span
        condition: 'name == "renamed"'
        pipelines: [traces/result]
  count: {}
exporters:
  file/traces: &output
    path: traces.json
    append: true
  file/count:
    <<: *output
    path: counts.json
  file/profiles: {path: profiles.json, append: true}
service:
  pipelines:
    traces/input:
      receivers: [otlp]
      processors: [resource, attributes, filter, transform, probabilistic_sampler, tail_sampling, batch]
      exporters: [forward]
    traces/middle: {receivers: [forward], exporters: [routing]}
    traces/result: {receivers: [routing], exporters: [file/traces, count]}
    metrics/count: {receivers: [count], exporters: [file/count]}
    profiles: {receivers: [otlp], exporters: [file/profiles]}
"""
    with collector(exe, root, config, "--config", "overlay.yaml", "--set",
                   f"receivers::otlp::protocols::http::endpoint={HOST}:{http}"):
        request(http, "/v1/traces", traces("skip", "keep"))
        request(http, "/v1development/profiles", PROFILES)
        request(http, "/v1/logs", {}, status=404)
    [trace] = rows(root, "traces.json")
    [resource] = trace["resourceSpans"]
    [span] = resource["scopeSpans"][0]["spans"]
    assert span["name"] == "renamed" and span["attributes"][0]["key"] == "checked", trace
    assert resource["resource"]["attributes"][0]["key"] == "region", trace
    [counts] = rows(root, "counts.json")
    metric = counts["resourceMetrics"][0]["scopeMetrics"][0]["metrics"][0]
    assert metric["name"] == "trace.span.count" and metric["sum"]["dataPoints"][0]["asInt"] == "1", counts
    assert rows(root, "profiles.json") == [PROFILES], rows(root, "profiles.json")


def invalid(exe, root):
    config = root / "cycle.yaml"
    config.write_text("""
connectors: {forward/a: {}, forward/b: {}}
service:
  pipelines:
    traces/a: {receivers: [forward/a], exporters: [forward/b]}
    traces/b: {receivers: [forward/b], exporters: [forward/a]}
""")
    result = subprocess.run([exe, "--config", config], cwd=root, capture_output=True, timeout=5)
    assert result.returncode and b"cycle" in result.stderr, result.stderr
    config.write_text("""
connectors: {forward: {}}
receivers: {nop: {}}
exporters: {nop: {}}
service:
  pipelines:
    traces: {receivers: [nop], exporters: [forward]}
    metrics: {receivers: [forward], exporters: [nop]}
""")
    result = subprocess.run([exe, "--config", config], cwd=root, capture_output=True, timeout=5)
    assert result.returncode and b"incompatible" in result.stderr, result.stderr


def replay(exe, root, reader=None):
    port, backend = ports(2)
    config = """
extensions:
  file_storage: {directory: queue, fsync: true}
receivers:
  otlp:
    protocols:
      http: {endpoint: 127.0.0.1:HTTP}
exporters:
  otlp_http:
    endpoint: http://127.0.0.1:DEST
    retry_on_failure: {initial_interval: 30s, max_interval: 60s, max_elapsed_time: 0s}
    sending_queue: {storage: file_storage, num_consumers: 1, queue_size: 2000, sizer: bytes}
service:
  extensions: [file_storage]
  pipelines:
    traces: {receivers: [otlp], exporters: [otlp_http]}
""".replace("HTTP", str(port)).replace("DEST", str(backend))
    queue = root / "queue" / "exporter_otlp_http"
    with collector(exe, root, config):
        request(port, "/v1/traces", traces("recovered"))
        wait_for(lambda: any(queue.glob("*.otlq")), "persisted batch")
    [entry] = list(queue.glob("*.otlq"))
    received = root / "received.json"
    with collector(reader or exe, root, """
receivers:
  otlp:
    protocols:
      http: {endpoint: 127.0.0.1:DEST}
exporters:
  file: {path: received.json, append: true, flush_interval: 10ms}
service:
  pipelines:
    traces: {receivers: [otlp], exporters: [file]}
""".replace("DEST", str(backend))):
        with collector(reader or exe, root, config):
            wait_for(lambda: not entry.exists(), "acknowledgement")
    assert rows(root, received) == [traces("recovered")], rows(root, received)


def secure(exe, root):
    openssl = Path("/opt/homebrew/opt/openssl@3/bin/openssl")
    if not openssl.exists():
        openssl = shutil.which("openssl")
    def run(*args):
        subprocess.run([openssl, *args], cwd=root, check=True, stderr=subprocess.PIPE)
    run("req", "-x509", "-nodes", "-newkey", "rsa:2048", "-days", "1",
        "-addext", "keyUsage=critical,keyCertSign,cRLSign", "-subj", "/CN=Test Root", "-keyout", "ca.key", "-out", "ca.pem")
    run("req", "-new", "-nodes", "-newkey", "rsa:2048", "-subj", "/CN=localhost",
        "-keyout", "server.key", "-out", "server.csr")
    (root / "extensions").write_text("subjectAltName=IP:127.0.0.1,DNS:localhost\nextendedKeyUsage=serverAuth,clientAuth\n")
    run("x509", "-req", "-in", "server.csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial",
        "-days", "1", "-extfile", "extensions", "-out", "server.pem")
    tls = ssl.create_default_context(cafile=root / "ca.pem")
    https_port, grpc, upstream = ports(3)
    received = root / "received.json"
    config = """
extensions:
  bearertokenauth: {token: localtest}
receivers:
  otlp:
    protocols:
      http:
        endpoint: 127.0.0.1:HTTP
        tls: {cert_file: server.pem, key_file: server.key, client_ca_file: ca.pem}
        auth: {authenticator: bearertokenauth}
      grpc:
        endpoint: 127.0.0.1:GRPC
        tls: {cert_file: server.pem, key_file: server.key}
        auth: {authenticator: bearertokenauth}
exporters:
  file: {path: received.json, append: true, flush_interval: 10ms}
service:
  extensions: [bearertokenauth]
  pipelines:
    traces: {receivers: [otlp], exporters: [file]}
    profiles: {receivers: [otlp], exporters: [file]}
""".replace("HTTP", str(https_port)).replace("GRPC", str(grpc))
    sender = """
extensions:
  bearertokenauth: {token: localtest}
receivers:
  otlp:
    protocols:
      http: {endpoint: 127.0.0.1:INPUT}
exporters:
  otlp:
    endpoint: 127.0.0.1:DEST
    tls: {ca_file: ca.pem}
    auth: {authenticator: bearertokenauth}
    retry_on_failure: {enabled: false}
  loadbalancing:
    resolver:
      static:
        hostnames: [127.0.0.1:DEST]
    protocol:
      otlp:
        tls: {ca_file: ca.pem}
        headers: {authorization: Bearer localtest}
    retry_on_failure: {enabled: false}
service:
  extensions: [bearertokenauth]
  pipelines:
    traces: {receivers: [otlp], exporters: [loadbalancing]}
    profiles: {receivers: [otlp], exporters: [otlp]}
""".replace("INPUT", str(upstream)).replace("DEST", str(grpc))
    with collector(exe, root, config):
        auth = {"Authorization": "Bearer localtest"}
        try:
            request(https_port, "/v1/traces", traces("untrusted"), headers=auth, tls=tls)
        except (ssl.SSLError, ConnectionError):
            pass
        else:
            raise AssertionError("accepted a client without its certificate")
        tls.load_cert_chain(root / "server.pem", root / "server.key")
        request(https_port, "/v1/traces", traces("denied"), status=401, tls=tls)
        request(https_port, "/v1/traces", traces("secure"), headers=auth, tls=tls)
        with collector(exe, root, sender):
            request(upstream, "/v1/traces", traces("balanced"))
            request(upstream, "/v1development/profiles", PROFILES)
            wait_for(lambda: received.read_bytes().count(b"\n") >= 3, "TLS and gRPC delivery")
    data = rows(root, received)
    assert len(data) == 3 and all(d in data for d in [traces("secure"), traces("balanced"), PROFILES]), data


def sources(exe, root):
    zipkin, prom = ports(2)
    (root / "sample.log").write_text("one local line\n")
    config = """
receivers:
  filelog:
    include: [sample.log]
    start_at: beginning
    poll_interval: 100ms
  hostmetrics:
    collection_interval: 200ms
    initial_delay: 10ms
    scrapers: {load: {}}
  zipkin: {endpoint: 127.0.0.1:ZIPKIN}
  prometheus:
    config:
      scrape_configs:
        - job_name: test
          scrape_interval: 200ms
          static_configs:
            - targets: [127.0.0.1:PROM]
processors:
  resourcedetection: {detectors: [system]}
exporters:
  file: {path: output.json, append: true, flush_interval: 10ms}
  prometheus: {endpoint: 127.0.0.1:PROM}
service:
  pipelines:
    metrics/source: {receivers: [hostmetrics], exporters: [prometheus]}
    metrics/result: {receivers: [prometheus], exporters: [file]}
    traces: {receivers: [zipkin], exporters: [file]}
    logs: {receivers: [filelog], processors: [resourcedetection], exporters: [file]}
""".replace("ZIPKIN", str(zipkin)).replace("PROM", str(prom))
    with collector(exe, root, config):
        request(zipkin, "/api/v2/spans", [{"traceId": "x" * 16, "id": SPAN["spanId"]}], status=400)
        request(zipkin, "/api/v2/spans", [{"traceId": SPAN["traceId"], "id": SPAN["spanId"],
                "name": "from-zipkin", "timestamp": 1000000, "duration": 100}], status=202)
        wait_for(lambda: b"system_cpu_load_average" in request(prom, "/metrics"), "host metrics")
        def delivered():
            data = (root / "output.json").read_text()
            return all(s in data for s in ["one local line", "host.name", "from-zipkin", "system_cpu_load_average"])
        wait_for(delivered, "filelog, Zipkin and scraped metrics")
    [trace] = [r for r in rows(root, "output.json") if "resourceSpans" in r]
    span = trace["resourceSpans"][0]["scopeSpans"][0]["spans"][0]
    assert "parentSpanId" not in span and span["traceId"] == SPAN["traceId"], span


def partial(exe, root):
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from threading import Thread

    posts = []
    auth = "Basic dGVzdDpsb2NhbA=="  # local fixture only

    class Backend(BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            content_type = self.headers["Content-Type"]
            posts.append((content_type, self.headers.get("Authorization"), self.headers.get("X-Origin")))
            body = (b'{"partialSuccess":{"rejectedSpans":"1","errorMessage":"skipped"}}'
                    if content_type == "application/json" else b"\x0a\x02\x08\x01")
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    port, metrics, debug = ports(3)
    with ThreadingHTTPServer((HOST, 0), Backend) as server:
        config = """
extensions:
  basicauth:
    htpasswd:
      inline: |
        test:local
    client_auth: {username: test, password: local}
  headers_setter:
    headers: [{key: X-Origin, from_context: x-tenant}]
  zpages: {endpoint: 127.0.0.1:DEBUG}
receivers:
  otlp:
    protocols:
      http:
        endpoint: 127.0.0.1:INPUT
        include_metadata: true
        auth: {authenticator: basicauth}
exporters:
  otlp_http/json: {endpoint: http://127.0.0.1:DEST, encoding: json, auth: {authenticator: headers_setter}}
  otlp_http/proto: {endpoint: http://127.0.0.1:DEST, auth: {authenticator: basicauth}}
  otlp_http/small:
    endpoint: http://127.0.0.1:DEST
    sending_queue: {sizer: bytes, queue_size: 1, block_on_overflow: true}
service:
  extensions: [basicauth, headers_setter, zpages]
  telemetry:
    metrics: {address: 127.0.0.1:METRICS}
  pipelines:
    traces: {receivers: [otlp], exporters: [otlp_http/json, otlp_http/proto, otlp_http/small]}
""".replace("INPUT", str(port)).replace("DEST", str(server.server_port)).replace("METRICS", str(metrics)).replace("DEBUG", str(debug))
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            with collector(exe, root, config):
                assert b"otlp_http/json" in request(debug, "/debug/pipelinez")
                request(port, "/v1/traces", traces("denied"), status=401)
                # A single invalid UTF-8 byte in span.name, inside resource and scope wrappers.
                with contextlib.closing(http.client.HTTPConnection(HOST, port, timeout=2)) as conn:
                    conn.request("POST", "/v1/traces", b"\x0a\x07\x12\x05\x12\x03\x2a\x01\xff",
                                 {"Content-Type": "application/x-protobuf", "Authorization": auth})
                    assert conn.getresponse().status == 400
                request(port, "/v1/traces", traces("a", "b"), {"Authorization": auth, "X-Tenant": "example"})

                def accounted():
                    data = request(metrics, "/metrics").decode().splitlines()
                    if 'otelcol_exporter_dropped_spans_total{exporter="otlp_http/small"} 2' not in data:
                        return False
                    return all('otelcol_exporter_%s_spans_total{exporter="otlp_http/%s"} 1' % (what, kind) in data
                               for what in ("sent", "dropped") for kind in ("json", "proto"))

                wait_for(accounted, "partial success metrics")
        finally:
            server.shutdown()
            worker.join()
    assert sorted(posts) == [("application/json", None, "example"), ("application/x-protobuf", auth, None)], posts


def partition(exe, root):
    port, = ports(1)
    config = """
receivers:
  otlp:
    protocols:
      http: {endpoint: 127.0.0.1:INPUT, include_metadata: true}
processors:
  batch: {metadata_keys: [x-tenant], timeout: 100ms}
connectors:
  routing/by-tenant:
    table:
      - context: request
        condition: 'request["x-tenant"] == "a"'
        pipelines: [traces/a]
    default_pipelines: [traces/b]
  routing/by-span:
    table:
      - context: span
        condition: 'name == "choose"'
        pipelines: [traces/selected]
    default_pipelines: [traces/fallback]
exporters:
  file/b: {path: b.json, append: true}
  file/selected: {path: selected.json, append: true}
  file/fallback: {path: fallback.json, append: true}
service:
  pipelines:
    traces: {receivers: [otlp], processors: [batch], exporters: [routing/by-tenant]}
    traces/a: {receivers: [routing/by-tenant], exporters: [routing/by-span]}
    traces/b: {receivers: [routing/by-tenant], exporters: [file/b]}
    traces/selected: {receivers: [routing/by-span], exporters: [file/selected]}
    traces/fallback: {receivers: [routing/by-span], exporters: [file/fallback]}
""".replace("INPUT", str(port))
    with collector(exe, root, config):
        request(port, "/v1/traces", traces("choose", "other"), {"X-Tenant": "a"})
        request(port, "/v1/traces", traces("tenant-b"), {"X-Tenant": "b"})
    for file, name in [("selected", "choose"), ("fallback", "other"), ("b", "tenant-b")]:
        [record] = rows(root, f"{file}.json")
        assert record["resourceSpans"][0]["scopeSpans"][0]["spans"] == [dict(SPAN, name=name)], record


def concurrent_connectors(exe, root):
    """Check individual spans, negative decisions and count metrics across queue drains."""
    from concurrent.futures import ThreadPoolExecutor

    port, = ports(1)
    config = """
receivers:
  otlp:
    protocols:
      http: {endpoint: 127.0.0.1:INPUT}
processors:
  attributes:
    actions: [{key: route, action: upsert, value: checkout}]
  filter:
    traces:
      spanevent: ['name == "discard"']
  transform:
    trace_statements: ['set(span.attributes["dest"], span.attributes["route"])']
  tail_sampling:
    decision_wait: 100ms
    decision_cache: {sampled_cache_size: 512, non_sampled_cache_size: 512}
    policies: [{name: paired, type: span_count, span_count: {min_spans: 2}}]
  batch: {send_batch_size: 64, timeout: 50ms}
connectors:
  forward: {}
  routing:
    table:
      - context: span
        condition: 'attributes["dest"] == "checkout"'
        pipelines: [traces/output]
  count: {}
  count/conditional:
    spans:
      selected: {conditions: ['name == "pair"']}
exporters:
  file/spans: {path: spans.json, append: true}
  file/counts: {path: counts.json, append: true}
service:
  pipelines:
    traces/input: {receivers: [otlp], processors: [attributes, filter, transform], exporters: [forward]}
    traces/route: {receivers: [forward], exporters: [routing]}
    traces/output: {receivers: [routing], processors: [tail_sampling, batch], exporters: [file/spans, count, count/conditional]}
    metrics: {receivers: [count, count/conditional], exporters: [file/counts]}
""".replace("INPUT", str(port))

    def span(trace, key, name="pair"):
        return dict(name=name, traceId=f"{trace:032x}", spanId=f"{key:016x}",
                    attributes=[{"key": "route", "value": {"stringValue": "old"}}],
                    events=[{"name": "discard"}, {"name": "visible"}])

    def send(group):
        request(port, "/v1/traces", {"resourceSpans": [
            {"scopeSpans": [{"spans": part}]} for part in group]})

    with collector(exe, root, config):
        send([[span(1, 1), span(1, 2), span(2, 3)]])
        first = root / "spans.json"
        wait_for(lambda: first.exists() and first.stat().st_size, "initial tail sampling decision")
        send([[span(1, 4, "late")]])  # all cached and sampled
        send([[span(1, 5, "late"), span(2, 6)], [span(3, 7), span(3, 8)]])  # mixed cache hits and misses
        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(send, ([[span(i, i * 2), span(i, i * 2 + 1)]] for i in range(10, 170))))
    spans = [span for row in rows(root, "spans.json") for res in row["resourceSpans"]
             for scope in res["scopeSpans"] for span in scope["spans"]]
    assert sorted(int(x["spanId"], 16) for x in spans) == [1, 2, 4, 5, 7, 8, *range(20, 340)]
    assert all([e["name"] for e in x["events"]] == ["visible"] for x in spans)
    totals = {}
    for row in rows(root, "counts.json"):
        for res in row["resourceMetrics"]:
            for scope in res["scopeMetrics"]:
                for m in scope["metrics"]:
                    name = m["name"]
                    totals[name] = totals.get(name, 0) + sum(int(p["asInt"]) for p in m["sum"]["dataPoints"])
    # Both count instances produce the default span-event metric.
    assert totals == {"trace.span.count": 326, "trace.span.event.count": 652, "selected": 324}, totals


def kubernetes(exe, root):
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from threading import Thread

    class Kubernetes(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/api/v1/namespaces/test/pods":
                self.send_error(404)
                return
            pod = {"metadata": {"name": "web", "namespace": "test", "uid": "example",
                                "labels": {"team": "observability"}},
                   "spec": {"nodeName": "worker"}, "status": {"podIP": HOST}}
            body = json.dumps({"items": [pod]}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    port, = ports(1)
    with ThreadingHTTPServer((HOST, 0), Kubernetes) as server:
        config = """
receivers:
  otlp:
    protocols:
      http:
        endpoint: 127.0.0.1:INPUT
        traces_url_path: /custom
        response_headers: {X-Receiver: test}
        cors:
          allowed_origins: ['https://*.example.org']
          allowed_headers: [X-Tenant]
          max_age: 60
processors:
  k8sattributes:
    auth_type: none
    endpoint: http://127.0.0.1:DEST
    filter: {namespace: test}
    pod_association:
      - sources: [{from: connection}]
    extract:
      metadata: [k8s.pod.name, k8s.node.name]
      labels: [{key: team, tag_name: owner}]
  k8sattributes/ip: {passthrough: true}
exporters:
  file: {path: pod.json, append: true}
service:
  pipelines:
    traces: {receivers: [otlp], processors: [k8sattributes, k8sattributes/ip], exporters: [file]}
""".replace("INPUT", str(port)).replace("DEST", str(server.server_port))
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            with collector(exe, root, config):
                origin = "https://ui.example.org"
                with contextlib.closing(http.client.HTTPConnection(HOST, port, timeout=2)) as conn:
                    conn.request("OPTIONS", "/custom", headers={"Origin": origin})
                    resp = conn.getresponse()
                    assert resp.status == 204 and resp.getheader("Access-Control-Allow-Origin") == origin, resp.headers
                    assert "X-Tenant" in resp.getheader("Access-Control-Allow-Headers")
                    resp.read()
                    conn.request("POST", "/custom", json.dumps(traces("pod")), {"Content-Type": "application/json"})
                    resp = conn.getresponse()
                    assert resp.status == 200 and resp.getheader("X-Receiver") == "test", resp.headers
                request(port, "/v1/traces", traces("disabled-path"), status=404)
        finally:
            server.shutdown()
            worker.join()
    [data] = rows(root, "pod.json")
    attrs = data["resourceSpans"][0]["resource"]["attributes"]
    assert {kv["key"]: kv["value"]["stringValue"] for kv in attrs} == {
        "k8s.pod.name": "web", "k8s.node.name": "worker", "owner": "observability", "k8s.pod.ip": HOST}, data


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("executables", type=Path, nargs="+")
    parser.add_argument("--check-examples", action="store_true", help="Test the bundled quickstart first")
    args = parser.parse_args()
    if args.check_examples:
        for exe in args.executables:
            with tempfile.TemporaryDirectory() as tmp:
                example(exe.resolve(), Path(tmp))
                print(f"{exe} quickstart passed", flush=True)
    if len(args.executables) > 1:
        for writer, reader in zip(args.executables, args.executables[1:] + args.executables[:1]):
            with tempfile.TemporaryDirectory() as tmp:
                replay(writer.resolve(), Path(tmp), reader.resolve())
                print(f"{writer} -> {reader} queue replay passed", flush=True)
    for exe in args.executables:
        for test in (invalid, pipeline, replay, secure, sources, partial, partition, concurrent_connectors, kubernetes):
            with tempfile.TemporaryDirectory() as tmp:
                test(exe.resolve(), Path(tmp))
                print(f"{exe} {test.__name__} passed", flush=True)


if __name__ == "__main__":
    main()
