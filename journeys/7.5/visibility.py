"""Record live delivery times and validate both routes against the same fixture."""

import http.client
import queue
import socket
import threading
import time
from array import array
from bisect import bisect_left
from contextlib import closing
from tempfile import TemporaryFile

from contract import BATCH, Client, Threads, expect, remaining, route

CHUNK = 128 * 1024


def sse_field(raw):
    field, _, value = raw.rstrip(b"\r\n").partition(b":")
    return field, value.removeprefix(b" ")


class Tail:
    def __init__(self, bog, workdir, evidence, clients, deadline):
        self.client = clients.enter_context(closing(Client(bog.port)))
        self.file = evidence.enter_context(TemporaryFile(dir=workdir))
        self.ends = array("Q")
        self.times = array("d")
        self.ready = threading.Event()
        self.closing = threading.Event()
        self.group = Threads()
        self.socket = None
        self.group.start(self.read, deadline)
        clients.callback(self.close)
        action = "GET /tail to return a ready HTTP 200 SSE stream before its deadline"
        while not self.ready.wait(min(0.02, remaining(deadline, action))):
            self.group.check()

    def read(self, deadline):
        action = "GET /tail to return a ready HTTP 200 SSE stream and stay connected"
        try:
            self.client.prepare(deadline, action)
            self.socket = self.client.sock
            self.client.request("GET", "/tail", headers={"Accept": "text/event-stream"})
            with self.client.getresponse() as response:
                mime = response.getheader("Content-Type", "").partition(";")[0].lower().strip()
                expect(response.status == 200 and mime == "text/event-stream", action,
                       f"HTTP {response.status}, Content-Type {mime!r}")
                frame_ready, frame_data = False, False
                while True:
                    raw = response.readline()
                    expect(raw, action, "SSE disconnected before ready")
                    field, value = sse_field(raw)
                    if (field, value) in ((b"", b"ready"), (b"event", b"ready")):
                        frame_ready = True
                    frame_data |= field == b"data"
                    if raw in (b"\n", b"\r\n"):
                        if frame_ready:
                            break
                        expect(not frame_data, action, "unexpected data before the ready frame")
                        frame_data = False
                remaining(deadline, action)
                self.socket.settimeout(None)
                self.ready.set()
                offset = 0
                while not self.closing.is_set():
                    block = response.read1(CHUNK)
                    arrived = time.monotonic()
                    if not block:
                        expect(self.closing.is_set(), action, "SSE disconnected")
                        break
                    offset += len(block)
                    self.file.write(block)
                    self.ends.append(offset)
                    self.times.append(arrived)
        except (OSError, http.client.HTTPException) as exc:
            if not self.closing.is_set():
                expect(False, action, repr(exc))

    def close(self):
        if self.closing.is_set():
            return
        self.closing.set()
        if self.socket is not None:
            try:
                self.socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        self.group.join(time.monotonic() + 1, "SSE reader to finish after client shutdown")
        self.client.close()

    def check(self, fixture, acks, first, end, query_seen, deadline):
        self.file.seek(0)
        seen = bytearray(end - first)
        timely_on_both = 0
        position = 0
        values = []
        chunk_index = 0
        chunk_end = self.ends[0] if self.ends else 0
        for raw in self.file:
            position += len(raw)
            if raw not in (b"\n", b"\r\n"):
                if raw.startswith(b"data:"):
                    values.append(sse_field(raw)[1])
                continue
            if not values:
                continue
            if position > chunk_end:
                chunk_index = bisect_left(self.ends, position, chunk_index)
                chunk_end = self.ends[chunk_index]
            i = fixture.match(b"\n".join(values), first, end, "SSE /tail")
            values.clear()
            index = i - first
            if seen[index]:
                expect(False, "SSE /tail to return each row at most once", f"duplicate row {i}")
            seen[index] = 1
            if query_seen[index] and self.times[chunk_index] <= acks[i // BATCH * BATCH] + 1:
                timely_on_both += 1
            if i % BATCH == 0:
                remaining(deadline, "SSE row verification to finish within the journey budget")
        expect(timely_on_both * 100 >= (end - first) * 99,
               "at least 99% of timed rows on both /query and /tail within 1s of their 204",
               f"{timely_on_both}/{end - first} rows matched on both routes in time")


class Queries:
    def __init__(self, bog, workdir, evidence, clients, group, deadline):
        self.pending = queue.Queue()
        self.captures = {}
        self.clients = [clients.enter_context(closing(Client(bog.port))) for _ in range(7)]
        self.readers = []
        for client in self.clients:
            spool = evidence.enter_context(TemporaryFile(dir=workdir))
            self.readers.append(group.start(self.read, client, spool, group, deadline))
        clients.callback(self.interrupt)

    def interrupt(self):
        for client in self.clients:
            client.interrupt()

    def read(self, client, spool, group, deadline):
        while not group.cancel.is_set():
            try:
                i = self.pending.get(timeout=0.02)
            except queue.Empty:
                continue
            if i is None:
                spool.flush()
                return
            path = route(i, i + BATCH, limit=BATCH)
            start = spool.tell()
            chunks = []

            def capture(response):
                while block := response.read1(CHUNK):
                    arrived = time.monotonic()
                    spool.write(block)
                    chunks.append((len(block), arrived))
                expect(response.length in (0, None), "a complete post-ACK /query response",
                       f"connection closed with {response.length} body bytes missing")
                return b""

            client.exchange(deadline, "GET", path, capture=capture)
            self.captures[i] = (spool, start, chunks)

    def after_ack(self, i, _):
        self.pending.put(i)

    def finish(self, group, deadline):
        for _ in self.readers:
            self.pending.put(None)
        group.join(deadline, "post-ACK /query requests to finish before the deadline", self.readers)

    def check(self, fixture, acks, first, end, deadline):
        seen = bytearray(end - first)
        for batch, ack in acks.items():
            remaining(deadline, "raw query verification to finish within the journey budget")
            spool, start, chunks = self.captures[batch]
            spool.seek(start)
            pending = b""
            returned = set()

            def record(raw, arrived):
                i = fixture.match(raw, batch, batch + BATCH, "post-ACK /query")
                if i in returned:
                    expect(False, "each post-ACK /query response to contain no duplicates", f"duplicate row {i}")
                returned.add(i)
                if arrived <= ack + 1:
                    seen[i - first] = 1

            for size, arrived in chunks:
                *rows, pending = (pending + spool.read(size)).split(b"\n")
                for raw in rows:
                    record(raw, arrived)
            if pending:
                record(pending, arrived)
        return seen
