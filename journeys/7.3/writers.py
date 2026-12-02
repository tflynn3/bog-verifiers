"""Paced loopback POSTs and dispatch synchronization for the latency journeys."""

import http.client
import select
import socket
import threading
import time
from contextlib import contextmanager

from contract import NDJSON, connection, remaining
from lib import JourneyFailed, expect


class Writers:
    def __init__(self, port, bodies, count, deadline):
        self.port = port
        self.deadline = deadline
        self.changed = threading.Condition()
        self.stop = threading.Event()
        self.pending = {}
        self.sent = {}
        self.error = None
        self.active = count
        self.threads = [threading.Thread(target=self.write, args=(n, bodies[n::count]), daemon=True)
                        for n in range(count)]
        self.watchdog = threading.Thread(target=self.watch, daemon=True)

    def __enter__(self):
        self.watchdog.start()
        for thread in self.threads:
            thread.start()
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.stop.set()
        with self.changed:
            self.changed.notify_all()
        for thread in [*self.threads, self.watchdog]:
            thread.join(max(0, self.deadline - time.monotonic()) + 0.01)
        if self.error is not None:
            raise self.error
        if exc is None:
            expect(not any(thread.is_alive() for thread in self.threads),
                   "all started writer POSTs to finish within 4s and before the deadline", "writers still active")

    def write(self, index, bodies):
        conn = connection(self.port)
        try:
            next_start = time.monotonic()
            for body in bodies:
                if self.stop.wait(max(0, next_start - time.monotonic())):
                    break
                action = f"writer {index + 1} POST /ingest to return 204 within 4s"
                conn.timeout = min(4, remaining(self.deadline, action))
                if conn.sock is None:
                    conn.connect()
                sock = conn.sock
                with self.changed:
                    started = time.monotonic()
                    expires = min(self.deadline, started + 4)
                    self.pending[index] = (sock, expires)
                    self.changed.notify_all()
                next_start = started + 0.010
                conn.request("POST", "/ingest", body=body, headers=NDJSON)
                with self.changed:
                    self.sent[index] = sock
                    self.changed.notify_all()
                ready, _, _ = select.select([sock], [], [], max(0, expires - time.monotonic()))
                with self.changed:
                    self.sent.pop(index, None)
                expect(ready, action, "no response by the deadline")
                with conn.getresponse() as reply:
                    data = reply.read()
                    expect(reply.status == 204 and time.monotonic() <= expires, action,
                           f"HTTP {reply.status} after {time.monotonic() - started:.3f}s, body {data[:120]!r}")
                with self.changed:
                    self.pending.pop(index, None)
                    self.changed.notify_all()
        except (OSError, http.client.HTTPException) as exc:
            self.fail(JourneyFailed(f"expected writer {index + 1} POST /ingest to return 204; observed {exc!r}"))
        except Exception as exc:
            self.fail(exc)
        finally:
            with self.changed:
                self.sent.pop(index, None)
                self.pending.pop(index, None)
                self.active -= 1
                self.changed.notify_all()
            conn.close()

    def fail(self, error):
        with self.changed:
            if self.error is None:
                self.error = error
            self.stop.set()
            self.changed.notify_all()

    def watch(self):
        with self.changed:
            while self.active:
                if not self.pending:
                    self.changed.wait()
                    continue
                index, (sock, expires) = min(self.pending.items(), key=lambda item: item[1][1])
                left = expires - time.monotonic()
                if left > 0:
                    self.changed.wait(left)
                    continue
                self.fail(JourneyFailed(f"expected writer {index + 1} POST /ingest to finish within 4s; "
                                       "observed request deadline expired"))
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                self.changed.wait_for(lambda: self.pending.get(index) != (sock, expires))

    @contextmanager
    def dispatch(self, deadline):
        action = "timed GET to dispatch while a writer POST is outstanding"
        with self.changed:
            while True:
                if self.error is not None:
                    raise self.error
                expect(self.active, action, "writers exhausted their 1000-batch budget")
                sockets = list(self.sent.values())
                readable, _, _ = select.select(sockets, [], [], 0)
                if len(readable) < len(sockets):
                    break
                self.changed.wait(remaining(deadline, action))
            # Workers keep the socket registered until the response is
            # readable. Holding the condition prevents them from consuming it
            # between the readiness check and dispatch of this GET.
            yield
