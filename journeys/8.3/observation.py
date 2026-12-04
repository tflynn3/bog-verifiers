"""Continuously drain SSE and collect complete-ack visibility observations."""

import http.client
import select
import socket
import subprocess
import sys
import threading
import time
from array import array
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

from contract import (Client, JourneyFailed, NS, bundled, decode, expect, instant,
                      p95, remaining, require_fraction, search)
from fixture import DAY


class Tail:
    def __init__(self, server, fixture, count):
        self.server = server
        self.fixture = fixture
        self.received = array("Q", [0]) * count
        self.ready = threading.Event()
        self.closed = threading.Event()
        self.error = None
        self.socket = None

    def __enter__(self):
        self.ready_by = time.monotonic() + 5
        self.thread = threading.Thread(target=self.drain, daemon=True)
        self.thread.start()
        if not self.ready.wait(max(0, self.ready_by - time.monotonic())):
            self.close()
            expect(False, "/tail ready frame within 5s", "no ready frame")
        self.check()
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        if self.closed.is_set():
            return
        self.closed.set()
        if self.socket is not None:
            try:
                self.socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        self.thread.join(timeout=1)
        expect(not self.thread.is_alive(), "/tail reader to stop after disconnect", "reader still running")

    def check(self):
        if self.error is not None:
            raise self.error

    def drain(self):
        try:
            with Client(self.server, 5) as client:
                client.connect()
                self.socket = client.sock
                client.request("GET", "/tail", headers={"Accept": "text/event-stream"})
                with client.getresponse() as response:
                    media = response.getheader("Content-Type", "").partition(";")[0].strip().lower()
                    expect(response.status == 200 and media == "text/event-stream",
                           "/tail to return 200 text/event-stream", f"HTTP {response.status}, {media!r}")
                    self.frames(response)
        except (OSError, http.client.HTTPException) as exc:
            if not self.closed.is_set():
                self.error = JourneyFailed(f"expected /tail to stay connected; observed {exc!r}")
        except Exception as exc:
            self.error = exc
        finally:
            self.ready.set()

    def frames(self, response):
        data = []
        ready = False
        while not self.closed.is_set():
            raw = response.readline()
            if not raw:
                expect(self.closed.is_set(), "/tail to stay connected", "SSE stream ended")
                return
            if raw in (b"\n", b"\r\n"):
                if ready and not self.ready.is_set():
                    remaining(self.ready_by, "/tail ready frame within 5s")
                    self.socket.settimeout(None)
                    self.ready.set()
                if data:
                    self.record(b"\n".join(data), time.monotonic_ns())
                    data.clear()
                ready = False
            elif raw.startswith(b"data:"):
                data.append(raw[5:].rstrip(b"\r\n").removeprefix(b" "))
            elif raw.rstrip(b"\r\n") == b"event: ready":
                ready = True

    def record(self, data, arrived):
        row = decode(data, "/tail")
        ts = instant(row.get("ts")) if isinstance(row, dict) else None
        line = row.get("line") if isinstance(row, dict) else None
        if ts is None or not isinstance(line, str):
            expect(False, "/tail data with a timestamp and line", repr(row)[:150])
        day = int(ts >= self.fixture.epoch)
        i = ts - self.fixture.epoch + (1 - day) * DAY
        if not 0 <= i < len(self.received) or day != self.fixture.day(i):
            expect(False, "/tail timestamp from the fixture", repr(row.get("ts")))
        if line != self.fixture.row(i, day)[1]:
            expect(False, f"/tail to preserve row {i}", repr(line)[:150])
        if self.received[i]:
            expect(False, f"/tail to deliver row {i} once", "duplicate")
        self.received[i] = arrived

class BufferedTail:
    def __init__(self, server, fixture, count, *, fixture_path=None):
        self.output = server.log_path.with_suffix(".tail-times")
        self.stderr = server.log_path.with_suffix(".tail-errors")
        self.count = count
        self.command = [str(bundled("bog-83-tail")), server.base + "/tail", str(fixture.epoch),
                        str(count), str(self.output)]
        if fixture_path is not None:
            self.command.append(str(fixture_path))
        self.received = None

    def __enter__(self):
        with self.stderr.open("wb") as log:
            self.process = subprocess.Popen(self.command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                            stderr=log)
        try:
            ready, _, _ = select.select([self.process.stdout], [], [], 5)
            if ready:
                marker = self.process.stdout.readline()
                if marker != b"ready\n":
                    self.process.wait(timeout=2)
                    self.check(marker)
                return self
            expect(False, "/tail ready frame within 5s", "no ready frame")
        except Exception:
            self.__exit__(*sys.exc_info())
            raise

    def check(self, message=b""):
        code = self.process.poll()
        if code == 1:
            detail = (message or self.process.stdout.read()).decode(errors="replace").strip()
            raise JourneyFailed(" ".join(detail.splitlines()))
        if code is not None:
            if code != 0:
                raise RuntimeError(f"SSE probe exited {code}: {self.stderr.read_text()[:180]}")
            expect(self.process.stdin.closed, "/tail to stay connected", "SSE probe stopped")

    def close(self):
        if self.received is not None:
            return
        self.process.stdin.close()
        try:
            self.process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=2)
            raise RuntimeError("SSE probe did not stop after disconnect")
        self.check()
        self.received = array("Q")
        with self.output.open("rb") as data:
            self.received.fromfile(data, self.count)
        if sys.byteorder != "little":
            self.received.byteswap()

    def __exit__(self, error_type, *_):
        try:
            if error_type is None:
                self.close()
            elif self.process.poll() is None:
                self.process.kill()
                self.process.wait(timeout=2)
        finally:
            self.process.stdin.close()
            self.process.stdout.close()


def report_tail(tail, acks, seed, batch_size, received_by, *, every=None):
    tail.check()
    timely = 0
    missing = 0
    for batch, ack in enumerate(acks):
        first = seed + batch * batch_size
        arrivals = tail.received[first:first + batch_size]
        timely += sum(0 < arrived <= ack + NS for arrived in arrivals)
        missing += sum(not 0 < arrived <= received_by for arrived in arrivals)
        if every is not None and batch < every:
            expect(0 < arrivals[0] <= ack + NS, f"j=0 /tail sample for writer {batch} within 1s of its 204",
                   "late or missing SSE frame")
    require_fraction(timely, len(acks) * batch_size, "/tail")
    return missing


class Queries:
    def __init__(self, server, fixture, *, http, deadline, retry):
        self.server = server
        self.fixture = fixture
        self.http = http
        self.deadline = deadline
        self.retry = retry
        self.local = threading.local()
        self.clients = []
        self.jobs = []
        self.pool = ThreadPoolExecutor(max_workers=4)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.pool.shutdown(cancel_futures=True)
        for client in self.clients:
            client.close()

    def read(self, i, surface, ack):
        if not hasattr(self.local, "client"):
            self.local.client = Client(self.server, self.http)
            self.clients.append(self.local.client)
        return search(self.local.client, self.fixture, i, surface, ack, self.deadline, retry=self.retry)

    def schedule(self, batch, ack, new, retained=None):
        for surface in ("/query", "/events"):
            self.jobs.append((batch, surface, True, self.pool.submit(self.read, new, surface, ack)))
            if retained is not None:
                self.jobs.append((batch, surface, False, self.pool.submit(self.read, retained, surface, ack)))

    def report(self, samples, *, qualify, first_wave=None, latency=None):
        timings = {"/query": [], "/events": []}
        timely = {"/query": 0, "/events": 0}
        for batch, surface, recent, job in self.jobs:
            delay, elapsed = job.result()
            if recent and delay is not None and delay <= NS:
                timely[surface] += 1
            if recent and elapsed is not None:
                timings[surface].append(elapsed)
            if first_wave is not None and batch < first_wave:
                expect(delay is not None and delay <= NS, f"j=0 {surface} sample for writer {batch} within 1s of its 204",
                       "late or missing exact match")
        if qualify:
            for surface, count in timely.items():
                require_fraction(count, samples, surface)
        if latency is not None:
            for surface, limit in zip(timings, latency):
                measured = p95(timings[surface])
                expect(measured <= limit * 1_000_000, f"recent {surface} round-trip p95 at most {limit}ms",
                       f"{measured / 1_000_000:.3f}ms")


def stay_connected_until(tail, until):
    while time.monotonic() < until:
        tail.check()
        time.sleep(min(0.02, max(0, until - time.monotonic())))
    tail.check()


@contextmanager
def memory_cap(server, cap_mib):
    done = threading.Event()
    status = Path(f"/proc/{server.proc.pid}/status")
    if not Path("/proc/self/status").exists():
        raise RuntimeError("Linux /proc is required for VmHWM")
    failure = []

    def sample():
        try:
            field = next(line.split() for line in status.read_text().splitlines() if line.startswith("VmHWM:"))
            if field[2] != "kB":
                raise RuntimeError(f"unexpected VmHWM units {field[2]!r}")
            kib = int(field[1])
            expect(kib <= cap_mib * 1024, f"candidate VmHWM at most {cap_mib} MiB", f"{kib} KiB")
        except (FileNotFoundError, StopIteration):
            expect(False, "candidate to expose VmHWM while running", "VmHWM unavailable")

    def monitor():
        try:
            while not done.is_set():
                sample()
                done.wait(0.01)
        except Exception as exc:
            failure.append(exc)
            if server.proc.poll() is None:
                server.proc.kill()

    thread = threading.Thread(target=monitor, daemon=True)
    thread.start()
    try:
        yield
    finally:
        done.set()
        thread.join()
        if failure:
            raise failure[0]
        sample()
