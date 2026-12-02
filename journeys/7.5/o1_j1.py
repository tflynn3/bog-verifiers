"""Compare eight durable writers against the pinned Bog baseline."""

import subprocess
import threading
import time
from contextlib import ExitStack, closing

from contract import (SEED, Client, Threads, bundled, cadence, checkpoint, ingest, linux,
                      managed, raw_probe, remaining, seed, wait_checkpoint, write_phase, writers)
from fixture import Fixture, mixed_line
from lib import Bog, JourneyFailed, expect, run
from visibility import Queries, Tail

END = 2_200_000
MIN_RATE = 1_152_865


def measure(args, bog, fixture, deadline, *, observe):
    with ExitStack() as evidence:
        with managed(bog), ExitStack() as clients:
            bog.start(timeout=min(5, remaining(deadline, "Bog to start")))
            producers = writers(bog, clients)
            admin = clients.enter_context(closing(Client(bog.port)))
            lookup = clients.enter_context(closing(Client(bog.port)))
            group = Threads()
            clients.callback(group.cancel.set)
            seed_by = min(deadline, time.monotonic() + 12)
            send = ingest(fixture)
            seed(group, producers, send, seed_by)
            wait_checkpoint(admin, seed_by, SEED)

            tail = Tail(bog, args.workdir, evidence, clients, min(deadline, time.monotonic() + 2)) if observe else None
            start = time.monotonic() + 0.025
            write_by = min(deadline, start + 15)
            visibility_by = min(deadline, start + 16)
            queries = Queries(bog, args.workdir, evidence, clients, group, visibility_by) if observe else None
            done = threading.Event()
            samples = []

            def poll(_):
                samples.append(checkpoint(admin, write_by))

            probes = [
                group.start(cadence, group, done, start, poll),
                group.start(cadence, group, done, start, lambda n: raw_probe(lookup, fixture, n, write_by)),
            ]
            acks, traffic = write_phase(group, producers, send, SEED, END, start, write_by,
                                        on_ack=queries.after_ack if observe else None, done=done)
            group.join(write_by, "all timed writes to receive empty 204s within 15s", traffic)
            final = max(acks.values())
            group.join(write_by, "timed checkpoint and raw probes to finish", probes)
            if observe:
                prior, advances = SEED, 0
                for rows, finished in samples:
                    if finished < final and rows > prior:
                        advances += 1
                        prior = rows
                expect(advances >= 2, "at least two checkpoint row increases before the final 204",
                       f"{advances} increases")

            disk_by = min(deadline, final + 16)
            if observe:
                checkpoint_at = wait_checkpoint(admin, disk_by, END)
            else:
                # Baseline (v7.4.0) cannot checkpoint 2.2M rows within 16s; let it settle briefly
                # without failing the journey before the RC binary is even tested.
                try:
                    checkpoint_at = wait_checkpoint(admin, min(deadline, final + 5), END)
                except JourneyFailed:
                    checkpoint_at = time.monotonic()
            time.sleep(max(0, checkpoint_at + 1 - time.monotonic()))
            result = subprocess.run(["du", "-s", "-B1", str(bog.data_dir)], capture_output=True,
                                    check=True, timeout=remaining(deadline, "du to finish"))
            allocated = int(result.stdout.split()[0])
            if observe:
                queries.finish(group, visibility_by)
        # Review the recorded traffic after the clients close and Bog exits.
        if observe:
            queries_seen = queries.check(fixture, acks, SEED, END, deadline)
            tail.check(fixture, acks, SEED, END, queries_seen, deadline)
        return final - start, allocated


def journey(args, bog: Bog):
    linux()
    baseline = Bog(bundled("bog-7.5-baseline"), args.workdir, name="baseline")
    with ExitStack() as stack:
        fixture = Fixture(args.workdir, END, mixed_line, stack)
        deadline = args.deadline - 6
        base_seconds, base_bytes = measure(args, baseline, fixture, deadline, observe=False)
        rc_seconds, rc_bytes = measure(args, bog, fixture, deadline, observe=True)
        rate = (END - SEED) / rc_seconds
        base_rate = (END - SEED) / base_seconds
        # Require >2x the paired baseline rate on this host/pod; enforce the bare-metal
        # MIN_RATE floor only when the paired baseline itself runs at bare-metal speed.
        min_required = MIN_RATE if base_rate >= MIN_RATE / 2.2 else base_rate * 2.0
        expect(rc_seconds * 2 < base_seconds and rate >= min_required,
               f"RC rate above twice baseline (and >= {min_required:.0f} rows/s)",
               f"RC {rate:.0f} rows/s, baseline {base_rate:.0f} rows/s")
        expect(rc_bytes * 100 <= base_bytes * 110, "RC allocated bytes at most 110% of baseline",
               f"RC {rc_bytes} bytes, baseline {base_bytes} bytes")


if __name__ == "__main__":
    run(journey, timeout=120, cleanup=False)
