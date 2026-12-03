"""Compare live OCSF authentication searches and ingest ACK rate with Bog v8.1."""

from contextlib import closing, nullcontext

from contract import (Bog, PairedQueries, bundled, check_rows, connection, encode, exchange, expect,
                      p95, require_status, route, run, running, send, wait_count, watch_memory)
from fixture import BATCH, event_ip, event_row, stamp

COUNT = 40_000


def check_events(body, start):
    wanted = [event_row(i) for i in range(start, start + 1000, 2)]
    rows = check_rows(body, wanted, f"/events window at {stamp(start)}")
    for (i, _), row in zip(wanted, rows):
        event = row.get("event")
        user = event.get("user") if isinstance(event, dict) else None
        source = event.get("src_endpoint") if isinstance(event, dict) else None
        fields = (event.get("class_uid") if isinstance(event, dict) else None,
                  event.get("status_id") if isinstance(event, dict) else None,
                  user.get("name") if isinstance(user, dict) else None,
                  source.get("ip") if isinstance(source, dict) else None)
        target = (3002, 1, f"u{i}", event_ip(i))
        expect(fields == target and type(fields[0]) is int and type(fields[1]) is int,
               f"event fields for row {i} to be {target!r}", repr(fields)[:250])


def replay(server, deadline, batches, *, candidate=False):
    samples = []
    monitor = watch_memory(server, 128) if candidate else nullcontext()
    with monitor as sample, running(server, deadline), closing(connection(server)) as intake, \
            closing(connection(server)) as reader:
        first_dispatch = None
        for batch in batches:
            dispatched, reply = send(intake, deadline, "POST", "/ingest", batch)
            require_status(reply, 204, "POST /ingest")
            if first_dispatch is None:
                first_dispatch = dispatched
        upload_ns = reply[3] - first_dispatch
        wait_count(intake, deadline, "/checkpointz", COUNT)
        exchange(reader, deadline, "GET", "/ready")
        pairs = PairedQueries(intake, reader, deadline)
        for j in range(40):
            start = 1000 * j
            first = COUNT + 100 * j
            path = route("/events", start=stamp(start), end=stamp(start + 1000), class_uid=3002, limit=500)
            _, body, elapsed = pairs.query(path, encode(event_row(i) for i in range(first, first + 100)))
            check_events(body, start)
            samples.append(elapsed)
        if sample is not None:
            sample()
    return upload_ns, p95(samples)


def journey(args, bog: Bog):
    deadline = args.deadline - 6
    baseline = Bog(bundled("bog-v8.1.0"), args.workdir, name="v8.1", extra_args=["-ocsf=true"])
    bog.extra_args.append("-ocsf=true")
    batches = [encode(event_row(i) for i in range(first, first + BATCH))
               for first in range(0, COUNT, BATCH)]
    prior_upload, prior_p95 = replay(baseline, deadline, batches)
    upload, latency = replay(bog, deadline, batches, candidate=True)
    expect(100 * latency <= 105 * prior_p95, "candidate /events p95 at most 105% of Bog v8.1.0",
           f"candidate {latency / 1e6:.3f} ms, v8.1.0 {prior_p95 / 1e6:.3f} ms")
    expect(95 * upload <= 100 * prior_upload, "candidate seed ACK rate at least 95% of Bog v8.1.0",
           f"candidate {COUNT * 1e9 / upload:.0f} rows/s, v8.1.0 {COUNT * 1e9 / prior_upload:.0f} rows/s")


if __name__ == "__main__":
    run(journey, timeout=100, cleanup=False)
