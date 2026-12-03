"""Drain the SSE stream continuously and keep receipt times for selected rows."""

import http.client
import socket
import threading
import time

from contract import Client, decode, expect, finish, launch, remaining
from fixture import exact_row


class Tail:
    def __init__(self, bog, rows, ready_by):
        self.client = Client(bog)
        self.expected = {row["line"]: row for row in rows}
        self.received = {}
        self.ready = threading.Event()
        self.changed = threading.Event()
        self.closed = threading.Event()
        self.socket = None
        self.reader = launch(self.read, ready_by)

    def __enter__(self):
        return self

    def __exit__(self, error_type, *_):
        self.closed.set()
        if self.socket is not None:
            try:
                self.socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        if error_type is None:
            finish(self.reader, time.monotonic() + 1, "/tail reader to stop after disconnect")

    def wait_ready(self, deadline):
        self.wait(self.ready.is_set, deadline, "GET /tail to send an SSE ready frame before the deadline")

    def wait(self, predicate, deadline, action):
        while not predicate():
            if self.reader.done():
                self.reader.result()
                expect(False, action, "SSE stream closed")
            self.changed.wait(min(0.02, remaining(deadline, action)))
            self.changed.clear()

    def check_row(self, row, ack):
        ts = row["ts"]
        self.wait(lambda: ts in self.received, ack + 1,
                  f"/tail to deliver exact row {ts} within 1s of its ingest 204")
        arrived = self.received[ts]
        expect(arrived <= ack + 1, f"/tail row {ts} within 1s of its ingest 204",
               f"{arrived - ack:.3f}s after ACK")

    def read(self, ready_by):
        action = "GET /tail to return HTTP 200 and hold a readable SSE stream"
        with self.client:
            try:
                self.client.prepare(ready_by, action)
                self.socket = self.client.sock
                self.client.request("GET", "/tail", headers={"Accept": "text/event-stream"})
                with self.client.getresponse() as response:
                    media_type = response.getheader("Content-Type", "").partition(";")[0].strip()
                    expect(response.status == 200 and media_type.lower() == "text/event-stream",
                           action, f"HTTP {response.status}, Content-Type {media_type!r}")
                    self.drain(response, self.socket, ready_by)
            except (OSError, http.client.HTTPException) as exc:
                if not self.closed.is_set():
                    expect(False, action, repr(exc))

    def drain(self, response, sock, ready_by):
        data = []
        ready = False
        while not self.closed.is_set():
            raw = response.readline()
            if not raw:
                expect(self.closed.is_set(), "GET /tail to stay connected", "SSE stream ended")
                return
            if raw in (b"\n", b"\r\n"):
                if ready and not self.ready.is_set():
                    remaining(ready_by, "GET /tail to send an SSE ready frame before the deadline")
                    sock.settimeout(None)
                    self.ready.set()
                    self.changed.set()
                if data:
                    self.record(b"\n".join(data), time.monotonic())
                    data.clear()
                ready = False
                continue
            field, _, value = raw.rstrip(b"\r\n").partition(b":")
            value = value.removeprefix(b" ")
            if (field, value) in ((b"", b"ready"), (b"event", b"ready")):
                ready = True
            if field == b"data":
                data.append(value)

    def record(self, data, arrived):
        # Most tail rows are unrelated. Match by the fixture line, then check
        # the timestamp as an instant regardless of RFC3339 wire formatting.
        got = decode(data, "/tail")
        expect(isinstance(got, dict) and isinstance(got.get("line"), str),
               "/tail data to contain an original line", repr(got)[:150])
        row = self.expected.get(got["line"])
        if row is not None:
            exact_row(got, row, "/tail")
            self.received.setdefault(row["ts"], arrived)
            self.changed.set()
