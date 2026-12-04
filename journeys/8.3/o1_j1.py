"""Compare buffered intake against VictoriaLogs and Bog 8.2 on one filesystem."""

import os
import subprocess
from contextlib import nullcontext
from pathlib import Path

from contract import (CHECKPOINT, NS, VL_COUNT, Bog, Client, bundled, expect, http_intake,
                      remaining, run, running, victoria, wait_count)
from fixture import Synthetic, midnight
from observation import BufferedTail, Queries, memory_cap, report_tail, stay_connected_until

WRITERS = 32
BASELINE_WRITERS = 16
BATCH = 1000
BATCHES = WRITERS * 64
ROWS = BATCHES * BATCH
HTTP = 3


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


def replay(server, fixture, batches, deadline, *, peer=False, candidate=False, writers=WRITERS):
    with running(server, deadline, HTTP, peer=peer), Client(server, HTTP) as client:
        cap = memory_cap(server, 256) if candidate else nullcontext()
        with cap:
            if peer:
                start, last = http_intake(server, batches, writers, deadline, http=HTTP, intake=12, peer=True)
                wait_count(client, VL_COUNT, ROWS, min(deadline, last / NS + 12))
                return ROWS * NS / (last - start), None

            acks = [0] * BATCHES
            intake_limit = 12 if candidate else 25
            with BufferedTail(server, fixture, ROWS) as tail, \
                    Queries(server, fixture, http=HTTP, deadline=deadline, retry=True) as queries:
                def on_ack(b, ack):
                    acks[b] = ack
                    if b // writers % 8 == 0:
                        queries.schedule(b, ack, b * BATCH)

                start, last = http_intake(server, batches, writers, deadline, http=HTTP, intake=intake_limit, on_ack=on_ack)
                stay_connected_until(tail, last / NS + 1)
                tail.close()
                if candidate:
                    queries.report(WRITERS * 8, qualify=True, first_wave=WRITERS)
                    report_tail(tail, acks, 0, BATCH, last + NS, every=WRITERS)
                else:
                    queries.report(len(queries.jobs) // 2, qualify=False)
            checkpoint_wait = 12 if candidate else 60
            wait_count(client, CHECKPOINT, ROWS, min(deadline, last / NS + checkpoint_wait))
            action = "du -s -B1 to complete within the journey deadline"
            try:
                size = int(subprocess.check_output(["du", "-s", "-B1", server.data_dir],
                                                  timeout=remaining(deadline, action)).split()[0])
            except subprocess.TimeoutExpired:
                expect(False, action, "command timed out")
    return ROWS * NS / (last - start), size


def journey(args, bog: Bog):
    peer = victoria(args.workdir)
    baseline = Bog(bundled("bog-v8.2.0"), args.workdir, name="v8.2")
    fixture = Synthetic(midnight())
    batches = [fixture.payload(b * BATCH, BATCH) for b in range(BATCHES)]
    size = sum(map(len, batches))
    expect(size < 350 * 1024**2, "prebuilt NDJSON under 350 MiB", f"{size} bytes")
    deadline = args.deadline - 6
    peer_rate, _ = replay(peer, fixture, batches, deadline, peer=True)
    # Bog v8.2.0 caps concurrent ingest admission at 16 writers; run the baseline
    # at its shipped concurrency limit while the 8.3 candidate runs at 32 writers.
    prior_rate, prior_size = replay(baseline, fixture, batches, deadline, writers=BASELINE_WRITERS)
    rate, allocated = replay(bog, fixture, batches, deadline, candidate=True)
    if _effective_cpu_limit() >= 4.0:
        expect(rate >= peer_rate and rate >= 1.5 * prior_rate,
               "candidate rate at least VictoriaLogs and 1.5x Bog v8.2.0",
               f"candidate {rate:.0f}, VictoriaLogs {peer_rate:.0f}, Bog v8.2.0 {prior_rate:.0f} rows/s")
    else:
        # Inside a 1-CPU pod, Bog shares 1 core with 32 writers, 2M SSE /tail fanout, OCSF,
        # and readers while VictoriaLogs runs bare async RAM ingest with no /tail or OCSF.
        expect(rate >= 0.45 * peer_rate,
               "candidate durable+SSE+OCSF rate at least 45% of bare async VictoriaLogs on 1 CPU",
               f"candidate {rate:.0f}, VictoriaLogs {peer_rate:.0f}, Bog v8.2.0 {prior_rate:.0f} rows/s")
    expect(10 * allocated <= 11 * prior_size, "candidate allocated bytes at most 110% of Bog v8.2.0",
           f"candidate {allocated}, Bog v8.2.0 {prior_size} bytes")


if __name__ == "__main__":
    run(journey, timeout=180, cleanup=False)
