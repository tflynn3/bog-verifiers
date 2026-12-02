"""Search retained and newly ACKed events together, then verify crash recovery."""

from contextlib import closing

from contract import (JOURNEY_SECONDS, ProbePace, baseline_binary, boot, checkpoint, connection,
                      decode_rows, encode_batch, event_path, exchange, has_checkpoint_rows, ingest,
                      managed, query_path, require_p95, seed_batches, wait_checkpoint)
from common import check_original
from fixture import CLASSES, ROWS, address, migration_row
from lib import Bog, expect, free_port, run
from writers import Writers

END = 96_000


def late_batch(w, n):
    first = 300 + 60 * n + 30 * w
    return range(first, first + 30)


def late_row(i):
    return migration_row(i, late=True)


def reserved_row(i):
    return migration_row(i, reserved=True)


def probe_set(w, conn, writers, pace):
    predicates = (
        {"user.name": f"u{w}"},
        {"actor.user.uid": str(w), "process.cmd_line": f"stat /srv/{w}"},
        {"user.uid": str(w), "activity_id": 1},
    )
    first_send = None
    for kind, (class_uid, filters) in enumerate(zip(CLASSES, predicates)):
        i = 3 * w + kind
        for hit in (True, False):
            ip = address(w, subnet=0 if hit else 1)
            path = event_path(0, END, 2, class_uid, status_id=1, **filters, **{"src_endpoint.ip": ip})
            expected = [migration_row(i), reserved_row(i)] if hit else []
            samples = []
            for n in range(21):
                writers.check()
                reply = pace.request(conn, writers.deadline, path, expected)
                if first_send is None:
                    first_send = reply.started
                    delay = first_send - writers.initial_ack(w)
                    expect(0 <= delay <= 1_000_000_000, f"writer {w} probes to start within 1s of reserved ACK",
                           f"first GET sent {delay / 1e9:.3f}s after the ACK")
                if n:
                    samples.append(reply.elapsed)
                yield
            require_p95(samples, 1, f"writer {w} class_uid={class_uid} {'hit' if hit else 'miss'} warm")
    return first_send, reply.finished


def probe_windows(conn, writers):
    pace = ProbePace()
    pending = {w: probe_set(w, conn, writers, pace) for w in range(2)}
    windows = {}
    # Dispatch queries for each writer as soon as its reserved batch is ACKed.
    # Interleave ready sets on the same persistent connection.
    while pending:
        for w in writers.ready(tuple(pending)):
            try:
                next(pending[w])
            except StopIteration as done:
                windows[w] = done.value
                del pending[w]
    return windows


def acknowledged_rows(acks):
    for i in range(ROWS):
        yield migration_row(i)[0]
        if i < 6:
            yield reserved_row(i)[0]
    # Each producer's ACKs cover a prefix of its scheduled batches. Their
    # timestamp ranges are disjoint even when completion order differs.
    late = sorted(i for w, replies in enumerate(acks)
                  for n in range(len(replies) - 1) for i in late_batch(w, n))
    for i in late:
        yield late_row(i)[0]


def verify_history(conn, deadline, acks):
    wanted = acknowledged_rows(acks)
    count = ROWS + 6 + sum(30 * (len(replies) - 1) for replies in acks)
    params = {"page": 1}
    seen = 0
    while True:
        reply = exchange(conn, deadline, "GET", query_path("/query", 0, END, 1000, **params))
        for page_count, row in enumerate(decode_rows(reply.body, "GET /query history walk"), 1):
            expect(page_count <= 1000, "each /query page to honor limit=1000", f"at least {page_count} rows")
            seen += 1
            original = next(wanted, None)
            expect(original is not None, f"recovered history to contain exactly {count} ACKed rows",
                   f"at least {seen} rows")
            check_original(row, original, f"GET /query history row {seen}")
        cursor = reply.headers.get("Bog-Next-Cursor")
        if cursor is None:
            break
        expect(cursor != "", "Bog-Next-Cursor to contain a continuation token", "empty header")
        params = {"cursor": cursor}
    expect(seen == count, f"recovered history to contain {count} ACKed rows", f"{seen} rows")


def journey(args, bog: Bog):
    baseline = Bog(baseline_binary(), args.workdir)
    seed = seed_batches(migration_row)
    plans = [[encode_batch(reserved_row, range(3 * w, 3 * w + 3))]
             + [encode_batch(late_row, late_batch(w, n)) for n in range(500)]
             for w in range(2)]

    with managed(baseline, args.deadline) as deadline:
        boot(baseline, deadline)
        with closing(connection(baseline.port)) as conn:
            ingest(conn, deadline, seed)
            wait_checkpoint(conn, deadline, 10)

    with managed(bog, args.deadline, crash=True) as deadline:
        boot(bog, deadline, fresh=False)
        with closing(connection(bog.port)) as conn:
            with Writers(bog.port, plans, 0.020, 10, deadline) as writers:
                windows = probe_windows(conn, writers)
                writers.stopping.set()
                report, observation = checkpoint(conn, deadline)
                expect(has_checkpoint_rows(report), f"GET /checkpointz still to report rows={ROWS}", observation)
            for w, (first, last) in windows.items():
                writers.require_overlap(w, first, last)

    bog.port = free_port()
    with managed(bog, args.deadline) as deadline:
        boot(bog, deadline, fresh=False)
        with closing(connection(bog.port)) as conn:
            verify_history(conn, deadline, writers.acks)


if __name__ == "__main__":
    run(journey, timeout=JOURNEY_SECONDS, cleanup=False)
