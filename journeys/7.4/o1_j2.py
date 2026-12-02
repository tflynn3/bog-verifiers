"""Compare durable ingest, retained event searches, and allocation with v7.1.0."""

import subprocess
from contextlib import closing
from statistics import median

from contract import (JOURNEY_SECONDS, baseline_binary, boot, connection, event_path, event_request,
                      ingest, managed, remaining, seed_batches, wait_checkpoint)
from fixture import CLASSES, comparison_row
from lib import Bog, expect, run

MISS = {"src_endpoint.ip": "10.255.255.255"}


def measure_events(conn, deadline, path, expected, repeats):
    event_request(conn, deadline, path, expected)
    return median(event_request(conn, deadline, path, expected).elapsed for _ in range(repeats))


def measure(server, deadline, seed, hits):
    with managed(server, deadline, exit_zero=True) as work:
        boot(server, work)
        with closing(connection(server.port)) as conn:
            wave_time = median(ingest(conn, work, seed))
            wait_checkpoint(conn, work, 12, retired=True)
            latency = {}
            for class_uid in CLASSES:
                latency[class_uid, "hit"] = measure_events(
                    conn, work, event_path(0, 300, 100, class_uid), hits[class_uid], 9)
                latency[class_uid, "miss"] = measure_events(
                    conn, work, event_path(0, 300, 100, class_uid, **MISS), [], 9)
                if class_uid in (1007, 3001):
                    latency[class_uid, "48s miss"] = measure_events(
                        conn, work, event_path(0, 48_000, 100, class_uid, **MISS), [], 5)

    action = "stopped allocation measurement to complete within the journey cap"
    try:
        result = subprocess.run(["du", "-s", "-B1", str(server.data_dir)], check=True, capture_output=True,
                                timeout=remaining(deadline, action))
    except subprocess.TimeoutExpired:
        expect(False, action, "du still running at the deadline")
    return wave_time, latency, int(result.stdout.split()[0])


def journey(args, bog: Bog):
    baseline = Bog(baseline_binary(), args.workdir, name="baseline")
    seed = seed_batches(comparison_row)
    hits = {class_uid: [comparison_row(i) for i in range(kind, 300, 3)]
            for kind, class_uid in enumerate(CLASSES)}
    old_wave, old_latency, old_bytes = measure(baseline, args.deadline, seed, hits)
    new_wave, new_latency, new_bytes = measure(bog, args.deadline, seed, hits)

    expect(new_wave <= old_wave, "RC median durable ingest wave at most v7.1.0",
           f"{new_wave / 1e6:.3f}ms versus {old_wave / 1e6:.3f}ms")
    for (class_uid, kind), old in old_latency.items():
        new = new_latency[class_uid, kind]
        factor = 2 if kind == "48s miss" else 1
        ceiling = "50% of v7.1.0" if factor == 2 else "v7.1.0"
        expect(new * factor <= old, f"RC class_uid={class_uid} {kind} median at most {ceiling}",
               f"{new / 1e6:.3f}ms versus {old / 1e6:.3f}ms")
    expect(new_bytes * 10 <= old_bytes * 11, "RC allocated bytes at most 110% of v7.1.0",
           f"{new_bytes} bytes versus {old_bytes} bytes")


if __name__ == "__main__":
    run(journey, timeout=JOURNEY_SECONDS, cleanup=False)
