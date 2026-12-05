"""Compare live OCSF lookup and cache behavior against Bog 8.0.0."""

import hashlib
import sys
import time

from archive import Bog, events_path, expect, records, row, run, same_rows, stamp, status_is
from bench import Client, NS, Paced, bundled, cpus, http_send, intake, p95, partition, running


def fixtures():
    rows, probes = [], []
    for i in range(8192):
        h = hashlib.sha256(str(i).encode()).hexdigest()
        if i % 2:
            line = f'type=USER_CMD cmd="stat /srv/{h}" auid=1000 res=success'
            filters = {"class_uid": 1007, "process.cmd_line": f"stat /srv/{h}"}
        else:
            line = f"Jan 2 00:00:00 edge sshd[42]: Accepted password for u{h} from 192.0.2.8 port 2222 ssh2"
            filters = {"class_uid": 3002, "user.name": f"u{h}"}
        item = row(line, milliseconds=i)
        rows.append(item)
        if 128 <= i < 128 + 128 * 20 and i % 128 < 2:
            probes.append((item, filters))
    return partition(rows), probes


def search(server):
    def query(probe):
        item, filters, miss = probe
        fields = dict(filters)
        key = next(key for key in filters if key != "class_uid")
        if miss:
            fields[key] += "absent"
        url = events_path(stamp(), stamp(86400), fields)
        with Client(server, 2) as client:
            code, body, _, elapsed = client.exchange("GET", url, time.monotonic() + 2)
        found = records(status_is((code, {}, body), 200, "live OCSF lookup", b"" if miss else None)[1], "OCSF lookup")
        for record in found:
            event = record.pop("event", {})
            who = event.get("user", {}).get("name") if filters["class_uid"] == 3002 else event.get("process", {}).get("cmd_line")
            expect(event.get("class_uid") == fields["class_uid"] and who == filters[key],
                   "OCSF query to preserve the projected class and exact filter value", repr(event)[:180])
            if fields["class_uid"] == 3002:
                expect(event.get("status_id") == 1 and event.get("src_endpoint", {}).get("ip") == "192.0.2.8",
                       "SSH success from 192.0.2.8", repr(event)[:180])
            else:
                expect(event.get("actor", {}).get("user", {}).get("uid") == "1000",
                       "audit actor UID 1000", repr(event)[:180])
        return found, elapsed / NS

    return query


def timed(query, probes, writer, *, prime=False):
    if prime:
        for case in probes:
            same_rows(query(case)[0], [] if case[2] else [case[0]], "OCSF prime")
    start = time.monotonic()
    samples = []
    while True:
        for case in probes:
            found, elapsed = query(case)
            same_rows(found, [] if case[2] else [case[0]], "OCSF lookup")
            samples.append(elapsed)
        if time.monotonic() - start >= .025:
            break
    writer.check()
    expect(any(ack >= start for ack, _ in writer.acks), "OCSF timing during a successful write", "no ACK")
    return p95(samples)


def journey(args, _bog: Bog):
    cpus()
    batches, probes = fixtures()
    hits = [(*pair, False) for pair in probes]
    misses = [(*pair, True) for pair in probes]
    results = []
    for name, binary in (("rc", args.bog), ("v8.0.0", bundled("bog-v8.0.0"))):
        server = Bog(binary, args.workdir, name=name, extra_args=("-ocsf=true",))
        with running(server, ready=3, http=2):
            start, last = intake(server, batches, 8, args.deadline - 5, http=2)
            query = search(server)
            with Paced(http_send(server, "bog", 2)) as writer:
                results.append((8192 * NS / (last - start), timed(query, hits, writer),
                                timed(query, hits, writer, prime=True), timed(query, misses, writer, prime=True)))
    rc, peer = results
    print(f"RC {rc!r}; v8.0.0 {peer!r}", file=sys.stderr)
    expect(rc[0] >= peer[0], "RC ACK rate at least v8.0.0", f"{rc[0]:.0f} versus {peer[0]:.0f} rows/s")
    expect(rc[1] < min(.010, peer[1]), "live OCSF p95 below 10ms and v8.0.0", f"{rc[1]:.6f}s versus {peer[1]:.6f}s")
    expect(max(rc[2:]) < .001, "primed OCSF hit and miss p95 each below 1ms", f"{rc[2]:.6f}s and {rc[3]:.6f}s")


if __name__ == "__main__":
    run(journey, timeout=60, cleanup=False)
