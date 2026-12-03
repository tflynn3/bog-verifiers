"""Compare warm exact-request tracing and allocated bytes with SQLite."""

import sys
from contextlib import closing
from hashlib import sha256
from pathlib import Path

from contract import (Bog, PairedQueries, allocated_bytes, check_rows, connection, encode, exchange,
                      expect, p95, request_query, run, running, seed, start_peer, wait_count)
from fixture import COUNT, request_row


def start_sqlite(server, deadline):
    start_peer(server, deadline, [server.binary, "-B", str(Path(__file__).with_name("sqlite_peer.py")),
                                  str(server.data_dir), str(server.port)],
               "/ready", "SQLite adapter")


def cases():
    for j in range(1, 129):
        i = 4 * j
        request_id = sha256(str(i).encode()).hexdigest()[:16]
        yield "hit", request_id, [request_row(i)]
        yield "miss", "x" + request_id, []


def replay(server, deadline, label, *, sqlite=False):
    samples = {"hit": [], "miss": []}
    with running(server, deadline, start=start_sqlite if sqlite else None), \
            closing(connection(server)) as intake, closing(connection(server)) as reader:
        seed(intake, deadline, generator=request_row)
        if not sqlite:
            wait_count(intake, deadline, "/checkpointz", COUNT)
        seeded = allocated_bytes(server, deadline)
        for kind, request_id, wanted in cases():
            path = request_query(0, COUNT, request_id)
            _, body = exchange(reader, deadline, "GET", path)
            check_rows(body, wanted, f"{label} warm {kind} {request_id}")
        pairs = PairedQueries(intake, reader, deadline)
        for batch, (kind, request_id, wanted) in enumerate(cases(), 1):
            first = COUNT + (batch - 1) * 100
            data = encode(request_row(i) for i in range(first, first + 100))
            path = request_query(0, COUNT, request_id)
            _, body, elapsed = pairs.query(path, data)
            if batch == 16:
                live = allocated_bytes(server, deadline)
            check_rows(body, wanted, f"{label} timed {kind} {request_id}")
            samples[kind].append(elapsed)
    return (seeded, live), {kind: p95(series) for kind, series in samples.items()}


def journey(args, bog: Bog):
    deadline = args.deadline - 6
    sqlite = Bog(sys.executable, args.workdir, name="sqlite")
    peer_disk, peer_times = replay(sqlite, deadline, "SQLite", sqlite=True)
    disk, times = replay(bog, deadline, "candidate")
    for kind, elapsed in times.items():
        peer = peer_times[kind]
        expect(elapsed < 1_000_000 and elapsed <= 2 * peer,
               f"candidate {kind} p95 below 1 ms and at most twice SQLite",
               f"candidate {elapsed / 1e6:.3f} ms, SQLite {peer / 1e6:.3f} ms")
    for point, actual, peer in zip(("seed", "live commit 16"), disk, peer_disk):
        expect(actual * 10 <= peer, f"candidate allocated bytes after {point} at most 10% of SQLite",
               f"candidate {actual} bytes, SQLite {peer} bytes")


if __name__ == "__main__":
    run(journey, timeout=110, cleanup=False)
