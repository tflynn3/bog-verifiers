"""Measure acknowledged raw marker hits and misses under concurrent intake."""

import subprocess
import time
from contextlib import closing, nullcontext

from contract import (baseline_binary, boot, check_checkpoint, connection, exchange, managed, p95,
                      post, raw_reply, remaining, url, wait_checkpoint, watch_peak)
from fixture import COUNT, U, encode, line_at, row, seed_batches, timestamp, writer_batches
from lib import Bog, expect, run
from writers import Writers

START, END = timestamp(0), timestamp(U + 1000)


def literal(k):
    return f"rid=R{k:04d}"


def query(k):
    return url("/query", start=START, end=END, limit=2, contains=literal(k))


def allocation(data_dir, deadline):
    action = "whole-directory du -s -B1 to give three equal samples 100ms apart within 2s"
    stop = min(deadline, time.monotonic() + 2)
    samples = []
    while time.monotonic() < stop:
        started = time.monotonic()
        try:
            result = subprocess.run(["du", "-s", "-B1", data_dir], check=True, capture_output=True,
                                    timeout=remaining(stop, action))
        except subprocess.TimeoutExpired:
            expect(False, action, "du timed out")
        samples.append(int(result.stdout.split(maxsplit=1)[0]))
        if len(samples) >= 3 and len(set(samples[-3:])) == 1 and time.monotonic() <= stop:
            return samples[-1]
        time.sleep(max(0, min(stop, started + 0.1) - time.monotonic()))
    expect(False, action, f"last samples {samples[-3:]}")


def measure(server, hard_deadline, markers, bodies, *, candidate):
    deadline = hard_deadline - 7
    with managed(server, hard_deadline), watch_peak(server, limit_kib=96 * 1024) if candidate else nullcontext():
        boot(server, deadline)
        with closing(connection(server.port)) as intake, closing(connection(server.port)) as reader:
            for batch in seed_batches(markers=markers):
                post(intake, deadline, batch)
            wait_checkpoint(intake, deadline, COUNT)
            allocated = allocation(server.data_dir, deadline)
            for k in range(160):
                exchange(reader, deadline, "GET", query(k))
            hit, miss = [], []
            with Writers(server.port, bodies, 3, deadline) as writers:
                for k in range(80):
                    i = 4000 + 2000 * k
                    live = row(U + k, "dispatch " + literal(k))
                    post(intake, deadline, encode([live]))
                    for index, wanted, samples in (
                        (k, [row(i, line_at(i) + markers[i]), live], hit), (k + 80, [], miss),
                    ):
                        _, data, elapsed = exchange(reader, deadline, "GET", query(index), writers=writers, reuse=True)
                        raw_reply(data, wanted, f"query for {literal(index)}")
                        samples.append(elapsed)
                check_checkpoint(intake, deadline, COUNT)
    return p95(hit), p95(miss), allocated


def journey(args, bog: Bog):
    baseline = Bog(baseline_binary(), args.workdir, name="baseline")
    markers = {4000 + 2000 * k: " " + literal(k) for k in range(80)}
    bodies = writer_batches()
    old_hit, _, old_allocated = measure(baseline, args.deadline, markers, bodies, candidate=False)
    hit, miss, allocated = measure(bog, args.deadline, markers, bodies, candidate=True)
    for label, latency in (("hit", hit), ("miss", miss)):
        expect(latency < 1_000_000, f"RC {label} p95 below 1ms", f"{latency / 1e6:.3f}ms")
    expect(2 * hit <= old_hit, "RC hit p95 at most 50% of v7.2",
           f"{hit / 1e6:.3f}ms versus {old_hit / 1e6:.3f}ms")
    expect(10 * allocated <= 11 * old_allocated, "RC seed allocation at most 110% of v7.2",
           f"{allocated} bytes versus {old_allocated} bytes")


if __name__ == "__main__":
    run(journey, timeout=115, cleanup=False)
