"""Crash during paced backfill and verify the recovered public query results."""

import http.client
import signal
import socket
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, suppress
from hashlib import sha256
from io import BytesIO
from subprocess import TimeoutExpired

from contract import CHECKPOINT, decode, expect, instant, remaining, run
from fixture import DAY, JAN_2, OPS, row_bytes, stamp

BATCH = 1000
SEED = 96
WRITERS = 32
RESUME = SEED + 16 * WRITERS
HTTP = 3
START = "2026-01-01T00:00:00Z"
END = "2026-01-03T00:00:00Z"


def timestamp(i):
    return JAN_2 + i - (DAY if i // BATCH % WRITERS < 31 else 0)


def line_for(i):
    digest = sha256(str(i).encode()).digest()
    h = digest.hex()
    service = i // BATCH % WRITERS
    if i % 2:
        return f"service=svc{service} op={OPS[i % 3]} request_id={h[:24]} bytes={i % 131072}"
    day = "02" if service == 31 else "01"
    peer = ".".join(map(str, digest[:4]))
    return (f"Jan {day} 00:00:00 svc{service} sshd[{1000 + i % 32768}]: "
            f"Accepted password for u{h[:12]} from {peer} port 2222 ssh2")


def payload(batch):
    first = batch * BATCH
    return b"".join(row_bytes(stamp(timestamp(i)), line_for(i)) for i in range(first, first + BATCH))


def headers_for(body):
    return {"Content-Type": "application/x-ndjson", "Content-Length": str(len(body))}


def empty_ack(status, length, transfer, body, batch):
    expect(status == 204 and length in (None, "0") and transfer is None and body == b"",
           f"batch {batch} to return an empty 204",
           f"HTTP {status}, Content-Length={length!r}, Transfer-Encoding={transfer!r}, body={body[:80]!r}")


def post(bog, batch, body, deadline):
    status, headers, response = bog.request("POST", "/ingest", body, headers_for(body),
                                            timeout=min(HTTP, remaining(deadline, f"batch {batch} intake deadline")))
    fields = {name.lower(): value for name, value in headers.items()}
    empty_ack(status, fields.get("content-length"), fields.get("transfer-encoding"), response, batch)


def paced_ack(conn, batch):
    # http.client accepts EOF as a header terminator. An interrupted 204 only
    # counts if the entire response header block reached the client.
    with conn.sock.makefile("rb") as response:
        status_line = response.readline(65537)
        if not status_line.endswith(b"\r\n"):
            raise http.client.IncompleteRead(status_line[:80])
        fields = status_line.split(maxsplit=2)
        expect(len(fields) >= 2 and fields[0] in (b"HTTP/1.0", b"HTTP/1.1") and fields[1] == b"204",
               f"batch {batch} to return HTTP 204", repr(status_line[:100]))
        raw = bytearray()
        while True:
            line = response.readline(65537)
            expect(len(raw) + len(line) <= 65536, f"batch {batch} to return bounded HTTP headers",
                   "headers exceeded 64 KiB")
            if not line.endswith(b"\r\n"):
                raise http.client.IncompleteRead(line[:80])
            raw.extend(line)
            if line == b"\r\n":
                break
        headers = http.client.parse_headers(BytesIO(raw))
        empty_ack(204, headers.get("Content-Length"), headers.get("Transfer-Encoding"), b"", batch)


def checkpoint(bog, deadline, matches, expected, stopped=None):
    observed = "no response"
    while time.monotonic() < deadline and (stopped is None or not stopped.is_set()):
        started = time.monotonic()
        status, _, body = bog.request("GET", CHECKPOINT,
                                      timeout=min(HTTP, remaining(deadline, expected)))
        value = decode(body, CHECKPOINT) if status == 200 else None
        rows = value.get("rows") if isinstance(value, dict) else None
        if type(rows) is int and matches(rows) and time.monotonic() <= deadline:
            return
        observed = f"HTTP {status}, rows={rows!r}"
        time.sleep(max(0, min(started + 0.020, deadline) - time.monotonic()))
    expect(False, expected, observed)


def crash_during_writes(bog, batches, deadline):
    lock = threading.Lock()
    stop = threading.Event()
    crash = threading.Event()
    drained = threading.Event()
    ready = threading.Barrier(WRITERS + 1)
    checkpoint_seen = None
    sent = set()
    acknowledged = set()
    pending = {}
    killed_at = None

    def expire():
        # Socket timeouts bound individual reads. Also enforce the whole-request limit.
        while not drained.wait(0.005):
            with lock:
                now = time.monotonic()
                for sock, expires in pending.values():
                    if now >= expires:
                        with suppress(OSError):
                            sock.shutdown(socket.SHUT_RDWR)

    def writer(w):
        nonlocal killed_at
        ready.wait(timeout=remaining(deadline, "all 32 writers to start"))
        next_start = 0
        for batch in range(SEED + w, RESUME, WRITERS):
            if stop.wait(max(0, next_start - time.monotonic())):
                return
            started = time.monotonic()
            next_start = started + 0.150
            timeout = min(HTTP, remaining(deadline, "paced writers to finish"))
            with closing(http.client.HTTPConnection("127.0.0.1", bog.port, timeout=timeout)) as conn:
                try:
                    conn.connect()
                    with lock:
                        if stop.is_set():
                            return
                        sent.add(batch)
                        pending[batch] = (conn.sock, min(deadline, started + HTTP))
                    body = batches[batch]
                    conn.request("POST", "/ingest", body, headers_for(body))
                    paced_ack(conn, batch)
                    finished = time.monotonic()
                    expect(finished - started <= HTTP, f"batch {batch} to complete within 3s",
                           f"{finished - started:.3f}s")
                    with lock:
                        del pending[batch]
                        acknowledged.add(batch)
                        if (checkpoint_seen is not None and finished >= checkpoint_seen and pending
                                and killed_at is None and not stop.is_set()):
                            killed_at = time.monotonic()
                            bog.proc.send_signal(signal.SIGKILL)
                            crash.set()
                            stop.set()
                except (OSError, http.client.HTTPException) as exc:
                    failed_at = time.monotonic()
                    with lock:
                        interrupted = (batch in pending and killed_at is not None and failed_at >= killed_at
                                       and failed_at < pending[batch][1] and
                                       isinstance(exc, (ConnectionError, http.client.IncompleteRead)))
                    expect(interrupted, f"batch {batch} to return an empty 204 before the crash", repr(exc))
                finally:
                    with lock:
                        pending.pop(batch, None)

    def write(w):
        try:
            writer(w)
        except Exception:
            stop.set()
            raise

    watchdog = threading.Thread(target=expire)
    watchdog.start()
    try:
        with ThreadPoolExecutor(max_workers=WRITERS) as pool:
            jobs = [pool.submit(write, w) for w in range(WRITERS)]
            try:
                ready.wait(timeout=remaining(deadline, "all 32 writers to start"))
                checkpoint(bog, min(deadline, time.monotonic() + 15), lambda rows: rows > SEED * BATCH,
                           "checkpoint rows to exceed 96000 within 15s while writers are active", stop)
                observed_at = time.monotonic()
                with lock:
                    expect(any(not job.done() for job in jobs) and not stop.is_set(),
                           "writers to be active at checkpoint advancement", "writers stopped")
                    checkpoint_seen = observed_at
                while not crash.is_set() and not stop.is_set() and not all(job.done() for job in jobs):
                    crash.wait(min(0.020, remaining(deadline, "an overlapping POST acknowledgement")))
                if killed_at is not None:
                    action = "Bog to be reaped within 2s of SIGKILL"
                    try:
                        code = bog.proc.wait(timeout=max(0, killed_at + 2 - time.monotonic()))
                    except TimeoutExpired:
                        expect(False, action, "process still running")
                    expect(code == -signal.SIGKILL and time.monotonic() <= killed_at + 2, action, f"exit {code}")
            finally:
                stop.set()
                for job in jobs:
                    job.result()
            expect(crash.is_set(), "an empty 204 with another POST outstanding after checkpoint advancement",
                   "no qualifying acknowledgement")
    finally:
        drained.set()
        watchdog.join()
    return sent, acknowledged


def query(bog, deadline, start, end, **paging):
    status, headers, body = bog.query_response(start, end, limit=BATCH,
                                               timeout=min(HTTP, remaining(deadline, "recovery query deadline")),
                                               **paging)
    expect(status == 200, "GET /query to return HTTP 200", f"HTTP {status}, body {body[:120]!r}")
    rows = [decode(raw, "/query") for raw in body.splitlines()]
    expect(len(rows) <= BATCH, "at most 1000 rows per page", f"{len(rows)} rows")
    cursor = next((value for name, value in headers.items() if name.lower() == "bog-next-cursor"), None)
    return rows, cursor


def row_index(row, allowed, previous):
    ts = instant(row.get("ts")) if isinstance(row, dict) else None
    i = ts % DAY if ts is not None else -1
    batch = i // BATCH
    expect(batch in allowed and ts == timestamp(i) and previous < ts and row.get("line") == line_for(i),
           "an exact submitted row in strictly increasing timestamp order",
           f"after timestamp {previous}: {row!r}"[:230])
    return i, ts


def verify_replay(bog, deadline, sent, acknowledged):
    counts = Counter()
    previous = -1
    cursors = set()
    paging = {"page": 1}
    while True:
        rows, cursor = query(bog, deadline, START, END, **paging)
        for row in rows:
            i, previous = row_index(row, sent, previous)
            counts[i // BATCH] += 1
        if cursor is None:
            break
        expect(cursor and cursor not in cursors, "a new nonempty Bog-Next-Cursor", repr(cursor)[:100])
        cursors.add(cursor)
        paging = {"cursor": cursor}
    for batch in sorted(sent):
        allowed = (BATCH,) if batch in acknowledged else (0, BATCH)
        expect(counts[batch] in allowed, f"batch {batch} to recover {'all or none of' if len(allowed) == 2 else 'all'} its rows",
               f"{counts[batch]} of {BATCH} rows")
    remaining(deadline, "cursor walk to finish within 45s")


def journey(args, bog):
    batches = [payload(batch) for batch in range(RESUME + 1)]
    deadline = args.deadline - 6
    bog.extra_args.append("-ocsf=true")
    try:
        bog.start(timeout=min(5, remaining(deadline, "initial health deadline")), request_timeout=HTTP)
        seed_by = min(deadline, time.monotonic() + 10)
        for batch in range(SEED):
            post(bog, batch, batches[batch], seed_by)
        remaining(seed_by, "batches 0 through 95 to finish within 10s")
        checkpoint(bog, min(deadline, time.monotonic() + 15), lambda rows: rows == SEED * BATCH,
                   "checkpoint rows=96000 within 15s")
        sent, acknowledged = crash_during_writes(bog, batches, deadline)
        seed = set(range(SEED))
        bog.start(timeout=min(10, remaining(deadline, "restart health deadline")), request_timeout=HTTP)
        verify_replay(bog, min(deadline, time.monotonic() + 45), sent | seed, acknowledged | seed)

        post(bog, RESUME, batches[RESUME], deadline)
        first = RESUME * BATCH
        rows, _ = query(bog, deadline, stamp(timestamp(first)), stamp(timestamp(first + BATCH - 1) + 1))
        expect(len(rows) == BATCH, "the batch 608 time window to return 1000 rows", f"{len(rows)} rows")
        previous = -1
        for row in rows:
            _, previous = row_index(row, {RESUME}, previous)
    finally:
        try:
            bog.stop(timeout=4)
        finally:
            bog.kill(timeout=2)


if __name__ == "__main__":
    run(journey, timeout=110, cleanup=False)
