"""Coordinate independent paced writers and record completed 204 responses."""

import threading
import time
from contextlib import closing

from contract import connection, exchange, remaining
from lib import expect


class Writers:
    def __init__(self, port, plans, interval, seconds, deadline):
        self.port = port
        self.interval_ns = round(interval * 1e9)
        self.seconds = seconds
        self.work_deadline = deadline
        self.changed = threading.Condition()
        self.stopping = threading.Event()
        self.acks = [[] for _ in plans]
        self.error = None
        self.threads = [threading.Thread(target=self.write, args=(w, bodies), daemon=True)
                        for w, bodies in enumerate(plans)]

    def __enter__(self):
        self.deadline = min(self.work_deadline, time.monotonic() + self.seconds)
        for thread in self.threads:
            thread.start()
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.stopping.set()
        for thread in self.threads:
            drain_deadline = min(self.work_deadline, self.deadline + 0.05)
            thread.join(max(0, drain_deadline - time.monotonic()))
        if exc is None:
            self.check()
            expect(not any(thread.is_alive() for thread in self.threads),
                   "all in-flight writer POSTs to finish within their deadline", "a writer is still active")

    def write(self, w, bodies):
        try:
            with closing(connection(self.port)) as conn:
                next_send = time.monotonic_ns()
                for n, body in enumerate(bodies):
                    if self.stopping.wait(max(0, next_send - time.monotonic_ns()) / 1e9):
                        return
                    reply = exchange(conn, self.deadline, "POST", "/ingest", 204, body=body, reuse=n > 0)
                    next_send = reply.started + self.interval_ns
                    with self.changed:
                        self.acks[w].append(reply.finished)
                        self.changed.notify_all()
        except Exception as exc:
            with self.changed:
                if self.error is None:
                    self.error = exc
                self.stopping.set()
                self.changed.notify_all()

    def check(self):
        with self.changed:
            if self.error is not None:
                raise self.error

    def ready(self, indexes, *, all_writers=False):
        """Wait for reserved or initial ACKs from any (or all) requested writers."""
        action = f"writer(s) {', '.join(map(str, indexes))} to ACK before their probes"
        with self.changed:
            while True:
                self.check()
                ready = [w for w in indexes if self.acks[w]]
                if ready and (not all_writers or len(ready) == len(indexes)):
                    return ready
                self.changed.wait(remaining(self.deadline, action))

    def initial_ack(self, w):
        with self.changed:
            return self.acks[w][0]

    def require_overlap(self, w, first_send, last_reply):
        expect(any(first_send <= ack <= last_reply for ack in self.acks[w][1:]),
               f"writer {w} to ACK a batch during its probes", "no ACK in the probe window")
