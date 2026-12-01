"""Compare exact literal lookup with concurrent writes on v6.1.0 and the RC."""

import hashlib
import http.client
import re
import signal
import socket
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from pathlib import Path
from urllib.parse import urlencode

from common import (BASELINE, NDJSON, check_row, checkpoint, encode_rows, raw_line,
                    reap_on_failure, remaining, request, row, start, stop, timestamp)
from lib import Bog, expect, run
from packed import disk_bytes

ROW_COUNT = 200_000
BATCH_SIZE = 1000
SOURCES = ("SSH", "Apache", "Linux", "HDFS", "SSH", "Apache", "HDFS", "HDFS")
CLASSES = ("request ID hit", "request ID miss", "error phrase hit", "error phrase miss")
HITS = {n: 150001 + 1650 * n for n in (*range(10), *range(20, 30))}
WRITE_ROWS = 40 * 2 * 8
START, END = timestamp(0), timestamp(ROW_COUNT + WRITE_ROWS)


def literals():
    for n in range(40):
        digest = hashlib.sha256(f"bog62/{n}".encode("ascii")).hexdigest()
        yield f"req-{digest[:20]}" if n < 20 else f"lease {digest[:8]} expired {digest[8:16]}"


def corpus_lines(corpus):
    with ExitStack() as stack:
        streams = {name: stack.enter_context((corpus / "loghub-6.2" / f"{name}.log").open("rb"))
                   for name in dict.fromkeys(SOURCES)}
        for _ in range(ROW_COUNT // len(SOURCES)):
            for name in SOURCES:
                raw = streams[name].readline()
                if not raw:
                    raise ValueError(f"bundled {name} prefix ended early")
                yield raw_line(raw).decode("utf-8", errors="replace")


def fixture(corpus, keys, deadline):
    offsets = {}
    for n, key in enumerate(keys):
        offsets[37 * (2 * n) % 250] = key[:18]
        offsets[37 * (2 * n + 1) % 250] = key[10:]
    full = {i: keys[n] for n, i in HITS.items()}
    pattern = re.compile("|".join(map(re.escape, keys)))
    counts = Counter()
    wanted = {}
    batches, batch, writes = [], [], []
    for i, line in enumerate(corpus_lines(corpus)):
        if i < WRITE_ROWS:
            writes.append(row(ROW_COUNT + i, line))
        fragment = offsets.get(i % 250)
        if fragment is not None:
            line += " | " + fragment
        if i in full:
            line += " | " + full[i]
        record = row(i, line)
        if i in full:
            wanted[full[i]] = record
        counts.update(pattern.findall(line))
        batch.append(record)
        if len(batch) == BATCH_SIZE:
            remaining(deadline, "the corpus to be prepared within the journey deadline")
            batches.append(encode_rows(batch))
            batch.clear()
    for n, key in enumerate(keys):
        count = int(n in HITS)
        expect(counts[key] == count, f"seed corpus literal {n} to occur {count} times",
               f"{counts[key]} occurrences")
    return batches, writes, wanted


def seed(bog, batches, deadline):
    deadline = min(deadline, time.monotonic() + 22)
    for i, body in enumerate(batches, 1):
        request(bog, deadline, "POST", "/ingest", 204, body=body, headers=NDJSON)
        if i % 50 == 0:
            checkpoint(bog, deadline, i * BATCH_SIZE)


def check_peak(proc, *, required=False):
    if proc is None:
        return
    source = Path(f"/proc/{proc.pid}/status")
    try:
        fields = dict(line.split(":", 1) for line in source.read_text().splitlines() if ":" in line)
    except FileNotFoundError:
        fields = {}
    if "VmHWM" not in fields:
        # Procfs can lose the memory fields while SIGTERM is tearing down the process.
        expect(not required, "RC to be running with a measurable VmHWM", "VmHWM unavailable")
        return
    amount, unit = fields["VmHWM"].split()
    if unit != "kB":
        raise RuntimeError(f"unexpected VmHWM unit {unit!r}")
    expect(int(amount) <= 192 * 1024, "RC VmHWM at or below 192 MiB", f"{amount} KiB")


@contextmanager
def watch_peak(bog):
    done = threading.Event()
    failures = []

    def monitor():
        while not done.is_set():
            proc = bog.proc
            try:
                check_peak(proc)
            except Exception as exc:
                failures.append(exc)
                if proc is not None:
                    proc.kill()
                return
            done.wait(0.02)

    watcher = threading.Thread(target=monitor)
    watcher.start()
    try:
        yield
    finally:
        done.set()
        watcher.join()
        if failures:
            raise failures[0]


def post(connection, body, sent, deadline, action):
    try:
        connection.sock.settimeout(remaining(deadline, action))
        connection.request("POST", "/ingest", body=body, headers=NDJSON)
    finally:
        sent.set()
    connection.sock.settimeout(remaining(deadline, action))
    with connection.getresponse() as response:
        acknowledged = time.monotonic()
        response.read()
        return response.status, acknowledged


def exchange(writer, reader, worker, body, path, deadline, label):
    deadline = min(deadline, time.monotonic() + 2)
    action = f"{label} paired POST /ingest and GET /query to finish within 2s"
    sent = threading.Event()

    def expire(signum, frame):
        raise TimeoutError("pair deadline expired")

    previous = signal.signal(signal.SIGALRM, expire)
    try:
        signal.setitimer(signal.ITIMER_REAL, remaining(deadline, action))
        future = worker.submit(post, writer, body, sent, deadline, action)
        expect(sent.wait(remaining(deadline, action)), action, "POST send timed out")
        reader.sock.settimeout(remaining(deadline, action))
        started = time.monotonic()
        reader.request("GET", path)
        get_sent = time.monotonic()
        with reader.getresponse() as response:
            status, result = response.status, response.read()
            eof = time.monotonic()
        post_status, acknowledged = future.result(timeout=remaining(deadline, action))
        remaining(deadline, action)
    except (OSError, http.client.HTTPException) as exc:
        expect(False, action, repr(exc))
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)
    expect(post_status == 204, f"{label} POST /ingest to return HTTP 204", f"HTTP {post_status}")
    expect(status == 200, f"{label} GET /query to return HTTP 200", f"HTTP {status}, body {result[:100]!r}")
    return result, (started, get_sent, eof, acknowledged)


def measure(bog, label, keys, writes, wanted, deadline):
    sockets = []
    connections = [http.client.HTTPConnection("127.0.0.1", bog.port) for _ in range(2)]
    writer, reader = connections
    index = 0
    p95 = []
    with ThreadPoolExecutor(max_workers=1) as worker:
        try:
            for connection in connections:
                connection.timeout = remaining(deadline, f"{label} to open two HTTP connections")
                connection.connect()
                sockets.append(connection.sock)
            for decade, name in enumerate(CLASSES):
                samples = []
                for n in list(range(decade * 10, (decade + 1) * 10)) * 2:
                    sample = f"{label} {name} literal {n}"
                    expect(all(conn.sock is sock for conn, sock in zip(connections, sockets)),
                           f"{sample} to reuse both HTTP connections", "a connection closed")
                    key = keys[n]
                    body = encode_rows(writes[index:index + 8])
                    index += 8
                    path = "/query?" + urlencode(dict(start=START, end=END, contains=key, limit=2))
                    result, timing = exchange(writer, reader, worker, body, path, deadline, sample)
                    if key in wanted:
                        check_row(result, wanted[key], sample)
                    else:
                        expect(result == b"", f"{sample} to return an empty body", repr(result[:140]))
                    samples.append(timing)
                concurrent = sum(sent < ack for _, sent, _, ack in samples)
                expect(concurrent >= 10, f"{label} {name} to send at least 10 GETs before paired HTTP 204s",
                       f"{concurrent} overlapping sends out of 20")
                first_send, last_eof = samples[0][1], samples[-1][2]
                expect(any(first_send < ack < last_eof for _, _, _, ack in samples),
                       f"{label} {name} to receive an HTTP 204 between the first GET send and last GET EOF",
                       "no HTTP 204 in the interval")
                p95.append(sorted((eof - started) * 1000 for started, _, eof, _ in samples)[18])
        except (OSError, http.client.HTTPException) as exc:
            expect(False, f"{label} to complete the workload on two reused HTTP connections", repr(exc))
        finally:
            for sock in sockets:
                # Interrupt any pending worker read before joining the executor.
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
            for connection in connections:
                connection.close()
    return p95


def journey(args, bog: Bog):
    if not Path("/proc/self/status").is_file():
        raise RuntimeError("Linux /proc is required for the RC VmHWM check")
    deadline = args.deadline - 2
    baseline = Bog(BASELINE, args.workdir, name="baseline")
    keys = tuple(literals())
    batches, writes, wanted = fixture(Path(args.corpus), keys, deadline)
    with reap_on_failure(args.deadline, baseline, bog):
        start(baseline, deadline)
        seed(baseline, batches, deadline)
        stop(baseline, deadline)
        with watch_peak(bog):
            start(bog, deadline)
            seed(bog, batches, deadline)
            check_peak(bog.proc, required=True)
            stop(bog, deadline)
        del batches

        allocations = []
        for label, server in (("v6.1.0", baseline), ("RC", bog)):
            action = f"du -s -B1 to measure stopped {label} allocation"
            size, observed = disk_bytes(server.data_dir, deadline, action)
            if size is None:
                raise RuntimeError(f"{action}: {observed}")
            allocations.append(size)
        before, after = allocations
        expect(after * 100 <= before * 115, "RC disk allocation at most 115% of v6.1.0",
               f"RC {after} bytes, v6.1.0 {before} bytes")

        start(baseline, deadline)
        baseline_p95 = measure(baseline, "v6.1.0", keys, writes, wanted, deadline)
        stop(baseline, deadline)
        with watch_peak(bog):
            start(bog, deadline)
            rc_p95 = measure(bog, "RC", keys, writes, wanted, deadline)
            check_peak(bog.proc, required=True)
            stop(bog, deadline)

        for name, old, new in zip(CLASSES, baseline_p95, rc_p95):
            expect(new < 5 and new * 2 <= old, f"RC {name} p95 below 5 ms and at most half v6.1.0",
                   f"RC {new:.3f} ms, v6.1.0 {old:.3f} ms")


if __name__ == "__main__":
    run(journey, timeout=120, cleanup=False)
