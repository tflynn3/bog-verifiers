"""Compare rare text and four-row windows while writes are in flight."""

import json
import re
import shutil
from contextlib import closing, nullcontext

from contract import (Bog, PairedQueries, bundled, check_rows, connection, encode,
                      exchange, expect, p95, raw_query, route, run, running, seed, start_peer, wait_count,
                      watch_memory)
from fixture import COUNT, marker, raw_row, stamp

VICTORIA_INGEST = route("/insert/jsonline", _time_field="ts", _msg_field="line")
VICTORIA_QUERY = "/select/logsql/query"


def start_victoria(server, deadline):
    start_peer(server, deadline,
               [server.binary, f"-storageDataPath={server.data_dir}",
                f"-httpListenAddr=127.0.0.1:{server.port}", "-retentionPeriod=3660d"],
               "/health", "VictoriaLogs")


def victoria_query(start, end, *, contains=None):
    query = f"_time:[{stamp(start)},{stamp(end)})"
    if contains is not None:
        literal = re.sub(r"([\\.^$|?*+()\[\]{}])", r"\\\1", contains)
        query += " _msg:~" + json.dumps(literal)
    return route(VICTORIA_QUERY, query=query + " | sort by (_time) | limit 10")


def replay(server, deadline, label, *, victoria=False, cap=None):
    ingest, status = (VICTORIA_INGEST, 200) if victoria else ("/ingest", 204)
    ready = "/health" if victoria else "/ready"
    checkpoint = (route(VICTORIA_QUERY, query=f"_time:[{stamp(0)},{stamp(COUNT)}) | stats count() as n")
                  if victoria else "/checkpointz")
    path = victoria_query if victoria else raw_query
    samples = {"hit": [], "miss": [], "window": []}
    monitor = watch_memory(server, cap) if cap is not None else nullcontext()
    with monitor as sample, running(server, deadline, start=start_victoria if victoria else None), \
            closing(connection(server)) as intake, closing(connection(server)) as reader:
        seed(intake, deadline, ingest, status)
        wait_count(intake, deadline, checkpoint, COUNT, field="n" if victoria else "rows", ndjson=victoria)
        exchange(reader, deadline, "GET", ready)
        pairs = PairedQueries(intake, reader, deadline, ingest=ingest, status=status)
        next_row = COUNT
        for j in range(1, 129):
            first = 997 * j
            cases = (
                ("hit", path(0, COUNT, contains=marker(j)), [raw_row(first)]),
                ("miss", path(0, COUNT, contains=marker(j + 128)), []),
                ("window", path(first, first + 4), [raw_row(i) for i in range(first, first + 4)]),
            )
            for kind, query, wanted in cases:
                batch = encode(raw_row(i) for i in range(next_row, next_row + 100))
                next_row += 100
                _, body, elapsed = pairs.query(query, batch)
                check_rows(body, wanted, f"{label} {kind} {j}",
                           fields=("_time", "_msg") if victoria else ("ts", "line"))
                samples[kind].append(elapsed)
        if sample is not None:
            sample()
    return {kind: p95(series) for kind, series in samples.items()}


def journey(args, bog: Bog):
    victoria = shutil.which("victoria-logs-1.55.0")
    if not victoria:
        raise RuntimeError("missing bundled VictoriaLogs v1.55.0")
    baseline = Bog(bundled("bog-v8.1.0"), args.workdir, name="v8.1")
    victoria_server = Bog(victoria, args.workdir, name="victoria")
    deadline = args.deadline - 6
    peer = replay(victoria_server, deadline, "VictoriaLogs", victoria=True)
    prior = replay(baseline, deadline, "Bog v8.1.0")
    candidate = replay(bog, deadline, "candidate Bog", cap=128)
    for kind, elapsed in candidate.items():
        cap_ms = 1.5 if kind == "window" else 10
        observed = f"candidate {elapsed / 1e6:.3f} ms, VictoriaLogs {peer[kind] / 1e6:.3f} ms"
        expect(elapsed < cap_ms * 1e6 and elapsed < peer[kind],
               f"candidate {kind} p95 below {cap_ms:g} ms and faster than VictoriaLogs", observed)
    expect(4 * candidate["window"] <= 3 * prior["window"],
           "candidate window p95 at most 75% of Bog v8.1.0",
           f"candidate {candidate['window'] / 1e6:.3f} ms, v8.1.0 {prior['window'] / 1e6:.3f} ms")


if __name__ == "__main__":
    run(journey, timeout=115, cleanup=False)
