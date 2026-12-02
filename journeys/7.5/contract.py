"""Public HTTP and concurrency helpers for the frozen 7.5 journeys."""

import http.client
import json
import os
import signal
import socket
import sys
import threading
import time
from contextlib import closing, contextmanager
from pathlib import Path
from urllib.parse import urlencode

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from lib import expect
from fixture import BATCH, key, mixed_fields, timestamp

WRITERS = 8
SEED = 200_000
NDJSON = {"Content-Type": "application/x-ndjson"}


def remaining(deadline, action):
    left = deadline - time.monotonic()
    expect(left > 0, action, "deadline expired")
    return left


def bundled(name):
    path = Path(__file__).resolve().parents[2] / name
    if not path.is_file() or not os.access(path, os.X_OK):
        raise RuntimeError(f"bundled executable is missing or not executable: {name}")
    return path


def linux():
    if sys.platform != "linux":
        raise RuntimeError("the 7.5 journey requires Linux")


@contextmanager
def managed(bog):
    try:
        yield bog
        code = bog.stop(signal.SIGTERM, timeout=4)
        expect(code == 0, "Bog to exit 0 and be reaped within 4s of SIGTERM",
               f"exit {bog.proc.returncode}")
    finally:
        bog.kill(timeout=2)


class Threads:
    def __init__(self):
        self.threads = []
        self.cancel = threading.Event()
        self.failure = None

    def start(self, target, *args):
        def work():
            try:
                target(*args)
            except Exception as exc:
                if not self.cancel.is_set():
                    self.failure = exc
                    self.cancel.set()

        thread = threading.Thread(target=work, daemon=True)
        self.threads.append(thread)
        thread.start()
        return thread

    def join(self, deadline, action, threads=None):
        for thread in self.threads if threads is None else threads:
            while thread.is_alive() and not self.cancel.is_set():
                thread.join(min(0.02, remaining(deadline, action)))
        self.check()

    def check(self):
        if self.failure is not None:
            raise self.failure

    def pause(self, when):
        return self.cancel.wait(max(0, when - time.monotonic()))


class Client(http.client.HTTPConnection):
    def __init__(self, port, *, persistent=False):
        super().__init__("127.0.0.1", port)
        self.persistent = persistent
        self.original_socket = None

    def prepare(self, deadline, action):
        timeout = remaining(deadline, action)
        self.timeout = timeout
        if self.persistent and self.original_socket is not None:
            expect(self.sock is self.original_socket, action, "persistent HTTP connection closed")
        if self.sock is None:
            self.connect()
            self.original_socket = self.sock
        self.sock.settimeout(timeout)

    def exchange(self, deadline, method, path, *, body=None, status=200, capture=None):
        action = f"{method} {path} to return HTTP {status} before its deadline"
        try:
            self.prepare(deadline, action)
            self.request(method, path, body, NDJSON if body is not None else {})
            with self.getresponse() as response:
                payload = response.read() if capture is None or response.status != status else capture(response)
                finished = time.monotonic()
                headers = response.headers
                expect(response.status == status, action, f"HTTP {response.status}: {payload[:120]!r}")
                expect(finished <= deadline, action, "response completed after its deadline")
                if status == 204:
                    empty_ack(response.status, headers, payload)
                return payload, headers, finished
        except (OSError, http.client.HTTPException) as exc:
            expect(False, action, repr(exc))

    def interrupt(self):
        sock = self.sock
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


def empty_ack(status, headers, body):
    expect(status == 204 and not body and headers.get("Content-Length") in (None, "0")
           and headers.get("Transfer-Encoding") is None,
           "POST /ingest to return an empty 204",
           f"HTTP {status}, {len(body)} body bytes, Content-Length={headers.get('Content-Length')!r}, "
           f"Transfer-Encoding={headers.get('Transfer-Encoding')!r}")


def writers(bog, stack):
    return [stack.enter_context(closing(Client(bog.port, persistent=True))) for _ in range(WRITERS)]


def route(start, end, path="/query", **params):
    return path + "?" + urlencode({"start": timestamp(start), "end": timestamp(end), **params}, safe=":")


def checkpoint(client, deadline):
    body, _, finished = client.exchange(deadline, "GET", "/checkpointz")
    try:
        rows = json.loads(body)["rows"]
    except (ValueError, KeyError, TypeError, RecursionError):
        rows = None
    expect(type(rows) is int, "GET /checkpointz to report integer rows", repr(body[:160]))
    return rows, finished


def wait_checkpoint(client, deadline, target):
    rows = None
    while time.monotonic() < deadline:
        rows, finished = checkpoint(client, deadline)
        if rows == target:
            return finished
        time.sleep(min(0.02, max(0, deadline - time.monotonic())))
    expect(False, f"GET /checkpointz rows={target} before the deadline", f"rows={rows}")


def probe_fixture(n):
    i = n // 2 % 100
    _, b, c, _ = mixed_fields(i)
    return (None, "missing-7.5") if n % 2 else (i, key(b, c))


def raw_probe(client, fixture, n, deadline):
    i, literal = probe_fixture(n)
    path = route(0, 1000, contains=literal)
    body, _, _ = client.exchange(deadline, "GET", path)
    records = body.splitlines()
    expect(len(records) == int(i is not None), f"GET {path} to return {'one exact hit' if i is not None else 'no rows'}",
           f"{len(records)} rows")
    if i is not None:
        fixture.match(records[0], i, i + 1, path)


def cadence(group, done, started, probe):
    n = 0
    tick = started
    while not group.pause(tick) and not done.is_set():
        probe(n)
        n += 1
        tick = started + n * 0.02


def write_phase(group, clients, send, first, end, start, deadline, *, interval=0, on_ack=None, done=None):
    acks = {}

    def write(writer, client):
        step = WRITERS * BATCH
        for wave, index in enumerate(range(first + writer * BATCH, end, step)):
            if group.pause(start + wave * interval):
                return
            ack = send(client, index, deadline)
            acks[index] = ack
            if on_ack is not None:
                on_ack(index, ack)
            if done is not None and len(acks) == (end - first) // BATCH:
                done.set()

    threads = [group.start(write, w, client) for w, client in enumerate(clients)]
    return acks, threads


def ingest(fixture):
    def send(client, first, deadline):
        return client.exchange(deadline, "POST", "/ingest", body=fixture.batch(first), status=204)[2]

    return send


def seed(group, clients, send, deadline):
    _, threads = write_phase(group, clients, send, 0, SEED, time.monotonic(), deadline)
    group.join(deadline, f"{SEED} seed rows to receive durable acknowledgments", threads)
