"""Measure exact request lookups during ingest against VictoriaLogs and compressed ripgrep."""

import http.client
import json
import math
import os
import select
import shutil
import signal
import socket
import subprocess
import tempfile
import time
from contextlib import closing, contextmanager
from pathlib import Path

from contract import (boot, encode_rows, exchange, managed, post, remaining, requests_path, url,
                      verify_reply, wait_checkpoint, watch_peak)
from dataset import ARCHIVE, BASE, BATCH, COUNT, END, SLOTS, START, WRITES, batches, disk_row, live_row, mapped
from lib import Bog, JourneyFailed, expect, run

VICTORIA = "victoria-logs-1.55.0"
INSERT = "/insert/jsonline?_time_field=_time&_msg_field=_msg&_stream_fields=service,request_id"


@contextmanager
def wire_deadline(deadline, action):
    def expire(signum, frame):
        raise TimeoutError("deadline expired")

    timeout = remaining(deadline, action)
    previous = signal.signal(signal.SIGALRM, expire)
    signal.setitimer(signal.ITIMER_REAL, timeout)
    try:
        yield
        remaining(deadline, action)
    except (OSError, http.client.HTTPException) as exc:
        expect(False, action, repr(exc))
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def warm(port, health, deadline):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
    try:
        with wire_deadline(min(deadline, time.monotonic() + 2), f"GET {health} to warm the HTTP connection"):
            connection.request("GET", health)
            with connection.getresponse() as response:
                response.read()
                expect(response.status == 200 and connection.sock is not None,
                       f"GET {health} to return 200 on a reusable connection",
                       f"HTTP {response.status}, reusable={connection.sock is not None}")
    except BaseException:
        connection.close()
        raise
    return connection


def dispatch_slot(writer, reader, insert, post_status, body, path, action, deadline):
    expect(writer.sock is not None and reader.sock is not None,
           f"{action} to use separate warm HTTP connections", "a connection closed before dispatch")
    with wire_deadline(deadline, f"{action} concurrent POST to send its body"):
        writer.request("POST", insert, body=body, headers={"Content-Type": "application/x-ndjson"})
        sent = time.perf_counter_ns()

    with wire_deadline(min(deadline, time.monotonic() + 1), f"{action} GET to complete within 1s"):
        dispatched = time.perf_counter_ns()
        reader.request("GET", path)
        # If any POST bytes are already readable after GET send, their order
        # relative to dispatch is ambiguous. Exclude that slot from overlap.
        pending = bool(select.select([writer.sock], [], [], 0)[0])
        with reader.getresponse() as response:
            first = response.readline()
            completed = time.perf_counter_ns()
            expect(not first or first.endswith(b"\n"), f"{action} to return a complete NDJSON row",
                   f"unterminated row {first[:120]!r}")
            reply = response.status, dict(response.getheaders()), first + response.read()

    with wire_deadline(deadline, f"{action} concurrent POST to return HTTP {post_status}"):
        first_post_byte = writer.sock.recv(1, socket.MSG_PEEK)
        post_received = time.perf_counter_ns()
        expect(first_post_byte, f"{action} concurrent POST to return a response", "socket EOF")
        with writer.getresponse() as response:
            result = response.read()
            expect(response.status == post_status, f"{action} concurrent POST to return HTTP {post_status}",
                   f"HTTP {response.status}, body {result[:120]!r}")
    return reply, completed - dispatched, not pending and sent < dispatched < post_received


def originals(index):
    n, miss = divmod(index, 2)
    if miss:
        return f"m{n:02d}", []
    return f"h{n:02d}", [live_row(n) if n % 2 == 0 else disk_row(n)]


def mapped_batch(body, first):
    return encode_rows(mapped(json.loads(line), first + offset) for offset, line in enumerate(body.splitlines()))


def http_slots(server, corpus, deadline, *, victoria=False):
    insert, post_status, health = (INSERT, 200, "/health") if victoria else ("/ingest", 204, "/healthz")
    name = "VictoriaLogs" if victoria else "Bog"
    results = []
    with closing(warm(server.port, health, deadline)) as writer, closing(warm(server.port, health, deadline)) as reader:
        for index, batch in enumerate(batches(corpus / WRITES, SLOTS * BATCH)):
            request_id, wanted = originals(index)
            if victoria:
                batch = mapped_batch(batch, COUNT + 20 + index * BATCH)
                query = (f'_time:[{START},{END}) _stream:{{service="api",request_id="{request_id}"}}'
                         ' | sort by (_time, append_order) limit 1')
                path = url("/select/logsql/query", query=query)
            else:
                path = requests_path(request_id, START, END, 1)
            action = f"{name} slot {index} ({request_id})"
            response, elapsed, overlaps = dispatch_slot(writer, reader, insert, post_status, batch, path,
                                                         action, deadline)
            verify_reply(response, wanted, action, comparator_id=request_id if victoria else None)
            results.append((elapsed, overlaps))
    return results


def bog_slots(args, bog, corpus, deadline):
    with managed(bog, args.deadline), watch_peak(bog):
        boot(args, bog)
        for batch in batches(corpus / BASE, COUNT):
            post(bog, deadline, batch, call_timeout=None)
        wait_checkpoint(bog, min(deadline, time.monotonic() + 30), COUNT,
                        description="GET /checkpointz to report rows=200000 within 30s of the final base HTTP 204",
                        call_timeout=None)
        post(bog, deadline, encode_rows(live_row(n) for n in range(20)), call_timeout=None)
        return http_slots(bog, corpus, deadline)


def start_victoria(server, executable, deadline):
    args = [executable, f"-httpListenAddr=127.0.0.1:{server.port}", f"-storageDataPath={server.data_dir}",
            "-retentionPeriod=100y", "-futureRetention=100y"]
    boot_deadline = min(deadline, time.monotonic() + 8)
    with server.log_path.open("wb") as log:
        server.proc = subprocess.Popen(args, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
    observed = "no healthy response"
    while (left := boot_deadline - time.monotonic()) > 0:
        if server.proc.poll() is not None:
            observed = f"process exit {server.proc.returncode} ({server.log_tail()})"
            break
        try:
            status, _, _ = server.request("GET", "/health", timeout=min(1, left))
            if status == 200 and time.monotonic() <= boot_deadline:
                return
            observed = f"HTTP {status}"
        except JourneyFailed as exc:
            observed = str(exc).partition("; observed ")[2]
        time.sleep(max(0, min(0.05, boot_deadline - time.monotonic())))
    expect(False, "VictoriaLogs to return HTTP 200 on /health within 8s of launch", observed)


def victoria_slots(args, corpus, deadline, executable):
    server = Bog(executable, args.workdir, name="victoria")
    with managed(server, args.deadline):
        start_victoria(server, executable, deadline)
        for index, batch in enumerate(batches(corpus / BASE, COUNT)):
            post(server, deadline, mapped_batch(batch, index * BATCH), path=INSERT, status=200, call_timeout=None)
        live = encode_rows(mapped(live_row(n), COUNT + n) for n in range(20))
        post(server, deadline, live, path=INSERT, status=200, call_timeout=None)
        exchange(server, deadline, "POST", "/internal/force_flush")
        return http_slots(server, corpus, deadline, victoria=True)


def rg_slot(archive, request_id, deadline, action):
    # The archive only contains rows within [START, END) and is sorted by
    # timestamp and append order. Adjacent JSON fields make the fixed match exact.
    pattern = f'"service":"api","request_id":"{request_id}"'
    command = ["rg", "--no-config", "-z", "-F", "-m1", "--line-buffered", "--no-filename", "--color=never",
               "--", pattern, str(archive)]
    with tempfile.TemporaryFile() as stderr:
        proc = None
        try:
            with wire_deadline(min(deadline, time.monotonic() + 1), f"{action} to complete within 1s"):
                dispatched = time.perf_counter_ns()
                proc = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=stderr,
                                        start_new_session=True)
                with proc.stdout:
                    body = b""
                    completed = None
                    while chunk := os.read(proc.stdout.fileno(), 4096):
                        body += chunk
                        if completed is None and b"\n" in body:
                            completed = time.perf_counter_ns()
                    if completed is None:
                        completed = time.perf_counter_ns()
                code = proc.wait()
        finally:
            if proc is not None and proc.returncode is None:
                # zstd is an rg child. Signal both together if the slot fails.
                try:
                    os.killpg(proc.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    proc.wait(timeout=max(0, min(4, deadline - time.monotonic() - 2)))
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(proc.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    proc.wait(timeout=2)
        if code not in (0, 1):
            stderr.seek(0)
            raise RuntimeError(f"{action} exited {code}: {stderr.read(200)!r}")
    expect(code == (0 if body else 1) and (not body or body.endswith(b"\n")),
           f"{action} to return a complete match or clean empty EOF", f"exit {code}, body {body[:120]!r}")
    return body, completed - dispatched


def rg_slots(archive, deadline):
    results = []
    for index in range(SLOTS):
        request_id, wanted = originals(index)
        action = f"{archive.name} rg slot {index} ({request_id})"
        body, elapsed = rg_slot(archive, request_id, deadline, action)
        verify_reply((200, {}, body), wanted, action, comparator_id=request_id)
        results.append((elapsed, False))
    return results


def p95(results, indices):
    samples = sorted(results[index][0] for index in indices)
    return samples[math.ceil(0.95 * len(samples)) - 1]


def journey(args, bog: Bog):
    corpus = Path(args.corpus)
    archives = [corpus / f"{ARCHIVE}-level{level}.zst" for level in (3, 19)]
    executable = shutil.which(VICTORIA)
    if not executable or not shutil.which("rg") or not shutil.which("zstd"):
        raise RuntimeError("missing bundled VictoriaLogs 1.55.0, rg or zstd")
    for path in [corpus / BASE, corpus / WRITES, *archives]:
        if not path.is_file():
            raise RuntimeError(f"missing bundled fixture {path.name}")

    deadline = args.deadline - 2
    candidate = bog_slots(args, bog, corpus, deadline)
    comparators = {"VictoriaLogs": victoria_slots(args, corpus, deadline, executable)}
    for archive in archives:
        comparators[archive.name] = rg_slots(archive, deadline)
    for parity, label in enumerate(("hit", "miss")):
        indices = [index for index in range(parity, SLOTS, 2) if candidate[index][1]]
        expect(len(indices) >= 10, f"at least 10 {label} probes overlapping POSTs", f"{len(indices)} overlaps")
        bog_p95 = p95(candidate, indices)
        other_p95 = {name: p95(results, indices) for name, results in comparators.items()}
        observed = ", ".join(f"{name} {value / 1e6:.3f}ms" for name, value in other_p95.items())
        expect(bog_p95 < 1_000_000 and bog_p95 < min(other_p95.values()),
               f"Bog {label} p95 below 1ms and below every comparator on the same {len(indices)} slots",
               f"Bog {bog_p95 / 1e6:.3f}ms, {observed}")


if __name__ == "__main__":
    run(journey, timeout=115, cleanup=False)
