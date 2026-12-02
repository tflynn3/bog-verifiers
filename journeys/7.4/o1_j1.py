"""Measure selective and warm event searches under live mixed-format ingest."""

from contextlib import closing

from contract import (JOURNEY_SECONDS, ProbePace, boot, connection, encode_batch, event_path, exchange,
                      ingest, managed, require_p95, seed_batches, wait_checkpoint)
from fixture import CLASSES, ROWS, address, mixed_row
from lib import Bog, run
from memory import watch_peak
from writers import Writers


def probes(conn, writers, pace, *, warm):
    first_send = None
    for kind, class_uid in enumerate(CLASSES):
        for hit in (True, False):
            samples = []
            for k in range(100):
                writers.check()
                j = 73 * k
                x = 7919 * j % 65536
                ip = address(x, subnet=0 if hit else 1)
                start, end = (0, 90_000) if warm else (max(0, 6 * j - 2000), 6 * j + 2000)
                path = event_path(start, end, 2, class_uid, **{"src_endpoint.ip": ip})
                expected = [mixed_row(6 * j + kind)] if hit else []
                if warm:
                    pace.request(conn, writers.deadline, path, expected)
                reply = pace.request(conn, writers.deadline, path, expected)
                if first_send is None:
                    first_send = reply.started
                samples.append(reply.elapsed)
            require_p95(samples, 1 if warm else 10,
                        f"class_uid={class_uid} {'hit' if hit else 'miss'} {'warm' if warm else 'first-use'}")
    return first_send, reply.finished


def journey(args, bog: Bog):
    seed = seed_batches(mixed_row)
    plans = [[encode_batch(mixed_row, range(first, first + 50))
              for first in (ROWS + 100 * n + 50 * w for n in range(400))]
             for w in range(2)]
    with managed(bog, args.deadline) as deadline, watch_peak(bog, 256):
        boot(bog, deadline)
        with closing(connection(bog.port)) as conn:
            ingest(conn, deadline, seed)
            wait_checkpoint(conn, deadline, 12)
            with Writers(bog.port, plans, 0.050, 20, deadline) as writers:
                writers.ready((0, 1), all_writers=True)
                pace = ProbePace()
                first, _ = probes(conn, writers, pace, warm=False)
                _, last = probes(conn, writers, pace, warm=True)
            for w in range(2):
                writers.require_overlap(w, first, last)
            exchange(conn, deadline, "POST", "/events", 405)
            exchange(conn, deadline, "PUT", "/query", 405)


if __name__ == "__main__":
    run(journey, timeout=JOURNEY_SECONDS, cleanup=False)
