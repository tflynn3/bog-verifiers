"""Compare exact OCSF field searches, bulk reads and seed ingest with v8.0."""

import threading
import time
from collections import defaultdict

from contract import (Bog, Client, bundled, check_row, checkpoint, encode, expect, finish, launch,
                      p95, records, remaining, route, run, running)

CLASSES = (3002, 1007)
FIELDS = ("user.name", "process.cmd_line")
MISS = ("u-1", "echo job-1")


def hex_part(k):
    return f"{1 + k % 65535:x}"


def field_value(k):
    return f"u{k}" if k % 2 == 0 else f"echo job{k}"


def row(i):
    k = i % 80_000
    ip = f"2001:0DB8::{hex_part(k)}"
    if i % 2 == 0:
        line = f"Jan 2 00:00:01 edge sshd[{k}]: Accepted password for {field_value(k)} from {ip} port 4242 ssh2"
    else:
        line = f'type=USER_CMD msg=audit(1767312000:{k}): auid=1001 cmd="{field_value(k)}" addr={ip} res=success'
    return i, line


def check_event(record, i, source):
    entry = check_row(record, row(i), source)
    k = i % 80_000
    parity = k % 2
    expected = {
        "class_uid": CLASSES[parity],
        FIELDS[parity]: field_value(k),
        "status_id": 1,
        "src_endpoint.ip": f"2001:db8::{hex_part(k)}",
    }
    for field, value in expected.items():
        observed = entry.get("event")
        for part in field.split("."):
            observed = observed.get(part) if isinstance(observed, dict) else None
        expect(type(observed) is type(value) and observed == value,
               f"{source} row {i} to have event {field}={value!r}", repr(observed)[:100])


def read(client, path, wanted, deadline):
    data, _, sent, received = client.exchange("GET", path, deadline, reuse=True)
    for record, i in zip(records(data, len(wanted), path), wanted):
        check_event(record, i, path)
    return sent, received


def sweep(client, deadline):
    samples = defaultdict(list)
    first = None
    for k in range(200):
        parity = k % 2
        class_uid, field = CLASSES[parity], FIELDS[parity]
        for kind, value, wanted in (("hit", field_value(k), (k, k + 80_000)),
                                    ("miss", MISS[parity], ())):
            path = route("/events", 0, 81_000, limit=4, class_uid=class_uid, **{field: value})
            sent, received = read(client, path, wanted, deadline)
            if first is None:
                first = sent
            samples[class_uid, kind].append(received - sent)
    return {group: p95(values) for group, values in samples.items()}, first


def bulk(client, deadline):
    samples = []
    for start in range(0, 20_000, 1000):
        path = route("/events", start, start + 1000, class_uid=3002, limit=500)
        sent, received = read(client, path, range(start, start + 1000, 2), deadline)
        samples.append(received - sent)
    return p95(samples), received


def seed(client, deadline):
    first_post = None
    seed_deadline = deadline
    for offset in range(0, 80_000, 1000):
        sent, ack = client.post(encode(row(i) for i in range(offset, offset + 1000)), seed_deadline)
        if first_post is None:
            first_post = sent
            seed_deadline = min(deadline, first_post + 20)
    checkpoint(client, seed_deadline, 80_000)
    client.post(encode(row(i) for i in range(80_000, 80_200)), deadline)
    return ack - first_post


def write_during_reads(bog, stop, deadline):
    acks = []
    offset = 81_000
    with Client(bog, 2) as writer:
        while not stop.is_set():
            sent, ack = writer.post(encode(row(i) for i in range(offset, offset + 16)), deadline)
            acks.append(ack)
            offset += 16
            stop.wait(max(0, sent + 0.010 - time.monotonic()))
    return acks


def measure(bog):
    deadline = time.monotonic() + 54
    with running(bog, deadline, cap=2), Client(bog, 2) as reader:
        seed_time = seed(reader, deadline)
        stop = threading.Event()
        writer = launch(write_during_reads, bog, stop, deadline)
        try:
            first, reads_start = sweep(reader, deadline)
            warm, _ = sweep(reader, deadline)
            bulk_time, reads_end = bulk(reader, deadline)
        finally:
            stop.set()
        acks = finish(writer, deadline, "background writes to stop and drain with HTTP 204")
        expect(any(reads_start <= ack <= reads_end for ack in acks),
               "at least one background POST 204 during reads", f"{len(acks)} ACKs, none during reads")
    remaining(deadline, "each OCSF run including shutdown to finish within 54s")
    return (first, warm), bulk_time, seed_time


def journey(args, bog):
    baseline = Bog(bundled("bog-v8.0.0"), args.workdir, name="baseline", extra_args=["-ocsf=true"])
    bog.extra_args = ["-ocsf=true"]
    old_sweeps, old_bulk, old_seed = measure(baseline)
    new_sweeps, new_bulk, new_seed = measure(bog)
    for sweep_name, cap, old, new in zip(("first", "warm"), (0.010, 0.001), old_sweeps, new_sweeps):
        for (class_uid, kind), latency in new.items():
            previous = old[class_uid, kind]
            expect(latency < cap and latency < previous,
                   f"{sweep_name} class {class_uid} {kind} p95 below {cap * 1000:g}ms and below v8.0",
                   f"RC {latency * 1000:.3f}ms, v8.0 {previous * 1000:.3f}ms")
    expect(new_bulk <= max(0.001, 1.10 * old_bulk),
           "bulk p95 at most the greater of 1ms and 110% of v8.0",
           f"RC {new_bulk * 1000:.3f}ms, v8.0 {old_bulk * 1000:.3f}ms")
    expect(new_seed <= 1.10 * old_seed, "seed ingest time at most 110% of v8.0",
           f"RC {new_seed:.3f}s, v8.0 {old_seed:.3f}s")


if __name__ == "__main__":
    run(journey, cleanup=False)
