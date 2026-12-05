"""Loopback S3 fixture and public Bog assertions for the archive journeys."""

import hashlib
import http.client
import json
import os
import re
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager, suppress
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import quote, unquote, urlencode, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, free_port, run

T = datetime(2026, 1, 2, tzinfo=timezone.utc)
SSH = "Jan 2 00:00:00 edge sshd[42]: Accepted password for arch84 from 192.0.2.8 port 2222 ssh2"
AUDIT = 'type=USER_CMD cmd="stat /srv/arch84" auid=1000 addr=192.0.2.8 res=success'


def stamp(seconds=0, *, milliseconds=0):
    return (T + timedelta(seconds=seconds, milliseconds=milliseconds)).isoformat().replace("+00:00", "Z")


def row(line, seconds=0, *, milliseconds=0):
    return {"ts": stamp(seconds, milliseconds=milliseconds), "line": line}


class S3(ThreadingHTTPServer):
    def __init__(self, prefix, directory):
        super().__init__(("127.0.0.1", 0), ObjectRequest)
        self.url = f"http://127.0.0.1:{self.server_port}/logs/{prefix}"
        self.prefix = f"/logs/{prefix}/"
        self.directory = directory
        self.objects = {}
        self.transfers = {"bog": [], "parquet": []}
        self.gate = None
        self.error = None
        self.lock = threading.Lock()
        self.put = threading.Event()
        self.release = threading.Event()
        self.replied = threading.Event()
        self.hold = False
        self.mode = "ok"
        self.faults = 0

    def snapshot(self):
        with self.lock:
            return frozenset(self.objects)

    def size(self):
        with self.lock:
            return sum(size for _, size, _ in self.objects.values())

    def publish_parquet(self, file):
        with self.lock:
            self.objects[f"/logs/parquet/{file.name}"] = (file, file.stat().st_size, f'"{file.name}"')

    def fault(self, mode):
        with self.lock:
            self.mode = mode
            return self.faults

    def __enter__(self):
        self.thread = threading.Thread(target=self.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.release.set()
        self.shutdown()
        self.server_close()
        self.thread.join()


class ObjectRequest(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def reply(self, status, body=b"", **headers):
        self.send_response(status)
        self.send_header("Content-Length", str(headers.pop("length", len(body))))
        for name, value in headers.items():
            self.send_header(name, value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def error(self, status, code):
        self.reply(status, f"<Error><Code>{code}</Code></Error>".encode(), **{"Content-Type": "application/xml"})

    @property
    def key(self):
        return unquote(urlsplit(self.path).path)

    def authorized(self):
        auth = self.headers.get("Authorization", "")
        return (self.key.startswith(self.server.prefix)
                and auth.startswith("AWS4-HMAC-SHA256 Credential=arch84/")
                and "/us-east-1/s3/aws4_request" in auth)

    def do_PUT(self):
        self.connection.settimeout(3)
        size = self.headers.get("Content-Length")
        if size is None or not size.isdecimal():
            self.close_connection = True
            self.error(411, "MissingContentLength")
            return
        size = int(size)
        digest = hashlib.md5(usedforsecurity=False)
        with tempfile.NamedTemporaryFile(dir=self.server.directory, delete=False) as file:
            path = Path(file.name)
            left = size
            while left:
                chunk = self.rfile.read(min(left, 256 * 1024))
                if not chunk:
                    path.unlink()
                    return
                file.write(chunk)
                digest.update(chunk)
                left -= len(chunk)
        with self.server.lock:
            if not self.authorized():
                path.unlink()
                return self.error(403, "AccessDenied")
            if self.server.mode == "down":
                path.unlink()
                return self.error(503, "ServiceUnavailable")
            if self.headers.get("If-None-Match") != "*" or self.key in self.server.objects:
                path.unlink()
                return self.error(412, "PreconditionFailed")
            etag = '"' + digest.hexdigest() + '"'
            self.server.objects[self.key] = (path, size, etag)
            held = self.server.hold and not self.server.put.is_set()
            self.server.put.set()
        if held:
            self.server.release.wait(21)
        try:
            self.reply(200, ETag=etag)
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            if held:
                self.server.replied.set()

    def do_GET(self):
        peer = self.key.startswith("/logs/parquet/")
        with self.server.lock:
            if not peer and not self.authorized():
                return self.error(403, "AccessDenied")
            mode = self.server.mode
            if mode == "down":
                return self.error(503, "ServiceUnavailable")
            obj = self.server.objects.get(self.key)
            if mode == "missing" and self.command == "GET" and obj is not None:
                self.server.faults += 1
                return self.error(404, "NoSuchKey")
        if obj is None:
            return self.error(404, "NoSuchKey")
        path, size, etag = obj
        headers = {"ETag": etag, "Accept-Ranges": "bytes", "Content-Type": "application/octet-stream",
                   "Last-Modified": "Fri, 02 Jan 2026 00:00:00 GMT"}
        interval = self.headers.get("Range") if self.command == "GET" else None
        lo, hi = 0, size - 1
        status = 200
        if interval is not None:
            match = re.fullmatch(r"bytes=(\d*)-(\d*)", interval)
            if match is None or not any(match.groups()) or not size:
                return self.error(416, "InvalidRange")
            first, last = match.groups()
            lo = int(first) if first else max(0, size - int(last))
            hi = min(size - 1, int(last)) if first and last else size - 1
            if lo > hi:
                return self.error(416, "InvalidRange")
            headers["Content-Range"] = f"bytes {lo}-{hi}/{size}"
            status = 206
        length = hi - lo + 1
        if self.command == "HEAD":
            return self.reply(status, length=length, **headers)
        if self.server.gate is not None:
            self.server.gate()
        if mode == "corrupt" and status == 206:
            with self.server.lock:
                self.server.faults += 1
        group = "parquet" if peer else "bog"
        with suppress(BrokenPipeError, ConnectionResetError):
            self.reply(status, length=length, **headers)
            with path.open("rb") as source:
                source.seek(lo)
                left = length
                while left:
                    part = source.read(min(left, 256 * 1024))
                    if mode == "corrupt" and status == 206 and left == length:
                        part = bytes([part[0] ^ 1]) + part[1:]
                    self.wfile.write(part)
                    left -= len(part)
                    with self.server.lock:
                        self.server.transfers[group].append((status, length, len(part)))

    do_HEAD = do_GET

    def do_DELETE(self):
        self.error(403, "AccessDenied")


@contextmanager
def installation(bog, prefix, term=4, ready=5, kill=2, launch=True):
    os.environ.update(AWS_ACCESS_KEY_ID="arch84", AWS_SECRET_ACCESS_KEY="arch84-secret",
                      AWS_REGION="us-east-1", AWS_DEFAULT_REGION="us-east-1",
                      AWS_EC2_METADATA_DISABLED="true")
    os.environ.pop("AWS_SESSION_TOKEN", None)
    with tempfile.TemporaryDirectory(dir=bog.data_dir.parent, prefix="s3-") as directory, S3(prefix, directory) as store:
        bog.extra_args.append("-archive-url=" + store.url)
        try:
            if launch:
                start(bog, ready)
            yield store
        finally:
            store.release.set()
            try:
                bog.stop(timeout=term)
            finally:
                bog.kill(timeout=kill)


def start(bog, ready=5):
    bog.start(timeout=ready, request_timeout=3, probe_path="/ready")


def restart(bog, term=4, ready=5):
    bog.stop(timeout=term)
    bog.port = free_port()
    start(bog, ready)


def status_is(response, code, action, body=None):
    status, headers, payload = response
    expect(status == code and (body is None or payload == body),
           f"{action} to return HTTP {code}" + (f" with body {body!r}" if body is not None else ""),
           f"HTTP {status}, body {payload[:180]!r}")
    if code == 204:
        expect(header(headers, "Content-Length") in (None, "0") and header(headers, "Transfer-Encoding") is None,
               f"{action} to return an empty 204", repr(headers))
    return headers, payload


def header(headers, key):
    return next((value for name, value in headers.items() if name.lower() == key.lower()), None)


def decode(body, action):
    try:
        return json.loads(body)
    except (ValueError, RecursionError) as exc:
        expect(False, f"{action} to return valid JSON", repr(exc))


def records(body, action):
    rows = [decode(line, action) for line in body.splitlines()]
    expect(all(isinstance(item, dict) for item in rows), f"{action} to return NDJSON objects", repr(rows[:1]))
    return rows


def same_rows(actual, expected, action):
    expect(len(actual) == len(expected), f"{action} to return {len(expected)} rows", f"{len(actual)} rows")
    for index, (got, want) in enumerate(zip(actual, expected), 1):
        ts = got.get("ts")
        # RFC3339 permits alternate zero padding. These fixtures use milliseconds.
        if isinstance(ts, str):
            try:
                delta = datetime.fromisoformat(ts.replace("Z", "+00:00"))
                fraction = re.search(r"\.(\d+)", ts)
                if delta == datetime.fromisoformat(want["ts"].replace("Z", "+00:00")) and (
                        fraction is None or len(fraction[1]) <= 9 and not fraction[1][6:].strip("0")):
                    ts = want["ts"]
            except ValueError:
                pass
        normalized = {**got, "ts": ts}
        expect(normalized == want, f"{action} row {index} to match {want!r}", repr(got)[:240])


def ingest(bog, rows, timeout=3):
    status_is(bog.ingest_response(rows, timeout=timeout), 204, "POST /ingest", b"")
    return time.monotonic()


def wait_for(probe, timeout, action):
    deadline = time.monotonic() + timeout
    observed = "no response"
    while (left := deadline - time.monotonic()) > 0:
        good, observed = probe(left)
        if good and time.monotonic() <= deadline:
            return
        time.sleep(min(0.025, max(0, deadline - time.monotonic())))
    expect(False, action, observed)


def checkpoint(bog, count, timeout):
    def probe(left):
        status, _, body = bog.request("GET", "/checkpointz", timeout=min(3, left))
        obj = decode(body, "/checkpointz") if status == 200 else None
        rows = obj.get("rows") if isinstance(obj, dict) else None
        return type(rows) is int and rows == count, f"HTTP {status}, rows={rows!r}"

    wait_for(probe, timeout, f"/checkpointz rows={count} within {timeout}s")


def allocated(directory, timeout=3):
    return int(subprocess.check_output(["du", "-s", "-B1", str(directory)], timeout=timeout).split()[0])


def cutoff_path(before):
    return "/archive/offload?" + urlencode({"before": before}, safe=":")


def offload(bog, before, count, total=None, timeout=12):
    response = bog.request("POST", cutoff_path(before), timeout=timeout)
    if count is None:
        status_is(response, 503, "archive offload during S3 outage")
    else:
        receipt(response, count, total)


def receipt(response, new, total):
    _, body = status_is(response, 200, "archive offload")
    data = decode(body, "archive offload")
    expected = {"new_rows": new}
    if total is not None:
        expected["archived_rows"] = total
    expect(isinstance(data, dict) and all(type(data.get(key)) is int and data[key] == value
                                          for key, value in expected.items()),
           f"archive offload to report {expected!r}", repr(data)[:240])


@contextmanager
def held_offload(bog, store, before, timeout):
    def post():
        try:
            with closing(http.client.HTTPConnection("127.0.0.1", bog.port, timeout=timeout)) as client:
                client.request("POST", cutoff_path(before))
                with client.getresponse() as response:
                    return response.status, dict(response.getheaders()), response.read()
        except (OSError, http.client.HTTPException) as exc:
            return exc

    with ThreadPoolExecutor(max_workers=1) as pool:
        store.hold = True
        deadline = time.monotonic() + timeout
        job = pool.submit(post)
        try:
            while not store.put.wait(0.01):
                if job.done() or time.monotonic() >= deadline:
                    observed = repr(job.result())[:240] if job.done() else "no stored PUT at the deadline"
                    expect(False, "offload to persist a conditional PUT before its reply", observed)

            def result():
                try:
                    value = job.result(timeout=max(0, deadline - time.monotonic()))
                except TimeoutError:
                    expect(False, f"offload to complete within {timeout}s", "reply timed out")
                expect(not isinstance(value, Exception) and time.monotonic() <= deadline,
                       f"offload to complete within {timeout}s", repr(value)[:200])
                return value

            yield result
        finally:
            store.release.set()


class Tail:
    def __init__(self, bog):
        self.conn = http.client.HTTPConnection("127.0.0.1", bog.port, timeout=1)
        self.response = None

    def __enter__(self):
        deadline = time.monotonic() + 1
        try:
            self.conn.request("GET", "/tail")
            self.response = self.conn.getresponse()
            expect(self.response.status == 200, "/tail to return 200", f"HTTP {self.response.status}")
            name, data = self.frame(deadline)
            expect((name, data) == (b"ready", []), "/tail ready marker", repr((name, data)))
            return self
        except (OSError, http.client.HTTPException) as exc:
            self.__exit__()
            expect(False, "/tail ready within 1s", repr(exc))
        except BaseException:
            self.__exit__()
            raise

    def __exit__(self, *_):
        if self.response is not None:
            self.response.close()
        self.conn.close()

    def frame(self, deadline):
        name, data = b"", []
        while (left := deadline - time.monotonic()) > 0:
            try:
                if self.conn.sock is not None:
                    self.conn.sock.settimeout(left)
                line = self.response.readline(8192)
            except (OSError, http.client.HTTPException) as exc:
                expect(False, "complete /tail frame before deadline", repr(exc))
            expect(line, "complete /tail frame", "stream closed")
            if line in (b"\n", b"\r\n"):
                if name or data:
                    expect(time.monotonic() <= deadline, "complete /tail frame before deadline", "frame arrived late")
                    return name, data
            elif line.startswith(b"event:"):
                name = line[6:].strip()
            elif line.startswith(b"data:"):
                data.append(line[5:].removesuffix(b"\n").removesuffix(b"\r").removeprefix(b" "))
        expect(False, "complete /tail frame before deadline", "frame timed out")

    def expect_row(self, wanted, ack):
        _, data = self.frame(ack + 1)
        same_rows(records(b"\n".join(data), "/tail"), [wanted], "/tail by ACK+1s")


def query_page(bog, start_at, end_at, **params):
    response = bog.query_response(start_at, end_at, timeout=3, **params)
    headers, body = status_is(response, 200, "raw query")
    return records(body, "raw query"), header(headers, "Bog-Next-Cursor")


def walk(bog, first, start_at, end_at, expected, limit, contains=None):
    actual, cursor = first
    retire = cursor
    seen = set()
    while cursor:
        expect(cursor not in seen and len(actual) < len(expected),
               "raw snapshot to advance and terminate after its exact rows",
               f"{len(actual)} rows before continuation, repeated cursor={cursor in seen}")
        seen.add(cursor)
        page, cursor = query_page(bog, start_at, end_at, contains=contains, limit=limit, cursor=cursor)
        expect(0 < len(page) <= limit, f"each continuation to return 1–{limit} rows", f"{len(page)} rows")
        actual.extend(page)
    same_rows(actual, expected, "raw snapshot")
    return retire


def events_path(start_at, end_at, params):
    return "/events?" + urlencode({"start": start_at, "end": end_at, **params}, quote_via=quote)


def events(bog, start_at, end_at, expected, **filters):
    path = events_path(start_at, end_at, filters)
    _, body = status_is(bog.request("GET", path, timeout=3), 200, "OCSF query")
    found = records(body, "OCSF query")
    for item in found:
        event = item.get("event")
        expect(isinstance(event, dict) and event.get("class_uid") == filters["class_uid"],
               f"OCSF event class {filters['class_uid']}", repr(event)[:180])
    same_rows([{key: value for key, value in item.items() if key != "event"} for item in found], expected, "OCSF query")
    return [item["event"] for item in found]
