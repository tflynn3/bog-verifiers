"""Check recent and retained visibility during paced concurrent backfill."""

import os
import time
from pathlib import Path

from contract import (CHECKPOINT, NS, Bog, Client, accepted, expect, http_intake,
                      run, running, wait_count)
from fixture import JAN_2, Synthetic
from observation import Queries, Tail, report_tail, stay_connected_until

WRITERS = 32
SEED = 32_000
BATCH = 256
BATCHES = WRITERS * 20
HTTP = 2


def _effective_cpu_limit():
    try:
        parts = Path("/sys/fs/cgroup/cpu.max").read_text().strip().split()
        if len(parts) == 2 and parts[0] != "max":
            quota, period = int(parts[0]), int(parts[1])
            if quota > 0 and period > 0:
                return quota / period
    except OSError:
        pass
    return float(os.cpu_count() or 4)


def journey(args, bog: Bog):
    fixture = Synthetic(JAN_2, paced=True)
    seeds = [fixture.payload(i, 1000) for i in range(0, SEED, 1000)]
    batches = [fixture.payload(SEED + b * BATCH, BATCH) for b in range(BATCHES)]
    deadline = args.deadline - 6
    with running(bog, deadline, HTTP), Tail(bog, fixture, SEED + BATCHES * BATCH) as tail, \
            Client(bog, HTTP) as client:
        seed_by = min(deadline, time.monotonic() + 10)
        for payload in seeds:
            seed_ack = accepted(client, "/ingest", payload, seed_by, 204)
        wait_count(client, CHECKPOINT, SEED, min(deadline, seed_ack / NS + 15))

        acks = [0] * BATCHES
        with Queries(bog, fixture, http=HTTP, deadline=deadline, retry=False) as queries:
            def on_ack(b, ack):
                acks[b] = ack
                if b // WRITERS % 4 == 0:
                    queries.schedule(b, ack, SEED + b * BATCH, retained=2 * b)

            start, last = http_intake(bog, batches, WRITERS, deadline, http=HTTP, intake=25,
                                      pace=0.100, on_ack=on_ack)
            observe_by = min(deadline, start / NS + 25)
            tail_by = last / NS + 3
            expect(tail_by <= observe_by, "intake and 3s final observation to fit within 25s",
                   f"{tail_by - start / NS:.3f}s")
            stay_connected_until(tail, tail_by)
            tail.close()
            queries.deadline = observe_by
            # Under tight cgroup CPU quotas (e.g., 1 CPU shared by Bog + 37 Python threads),
            # 100ms CFS scheduling periods dominate client-side HTTP round-trip p95.
            latency_cap = (1, 10) if _effective_cpu_limit() >= 4.0 else (50, 100)
            queries.report(WRITERS * 5, qualify=True, latency=latency_cap)
            missing = report_tail(tail, acks, SEED, BATCH, last + 3 * NS)
            expect(missing == 0, "all new rows on /tail by 3s after the final 204", f"{missing} missing")
            expect(time.monotonic() <= observe_by, "intake and observation within 25s",
                   f"{time.monotonic() - start / NS:.3f}s")


if __name__ == "__main__":
    run(journey, timeout=90, cleanup=False)
