"""Retain exact security-event projections across an archive transition."""

import hashlib
import time
from pathlib import Path

from archive import Bog, events_path, row, run, stamp, status_is, records
from bench import Client, bundled, cpus, intake, p95, partition, running
from parquet import check_result
from search import Probe
from small_archive import compare, raw_cases


def journey(args, _bog: Bog):
    cpus()
    start, end = stamp(), stamp(86400)
    rows, indices = [], []
    cases = {str(cls): [] for cls in (3002, 1007, 3001)}
    for i in range(16384):
        h = hashlib.sha256(str(i).encode()).hexdigest()
        ip = f"192.0.2.{1+i%254}"
        r = i % 4
        if r < 2:
            decision = ("Accepted", "Failed")[r]
            line = f"Jan 2 00:00:00 edge sshd[{i+42}]: {decision} password for u{h} from {ip} port 2222 ssh2"
            filters = {"class_uid": 3002, "user.name": "u" + h, "status_id": r + 1}
        elif r == 2:
            line = f'type=USER_CMD cmd="stat /srv/{h}" auid=1000 addr={ip} res=success'
            filters = {"class_uid": 1007, "process.cmd_line": "stat /srv/" + h, "actor.user.uid": "1000"}
        else:
            line = f"type=ADD_USER acct=u{h} id={i+1000} auid=0 addr={ip} res=success"
            filters = {"class_uid": 3001, "user.name": "u" + h, "user.uid": str(i+1000), "activity_id": 1}
        item = row(line, milliseconds=i)
        rows.append(item)
        if i >= 128 and (i - 128) // 736 < 20 and (i - 128) % 736 < 4:
            projection = {**filters, "src_endpoint.ip": ip}
            cases[str(filters["class_uid"])].append((Probe(start, end, [item]), filters, projection))
            if r == 0:
                indices.append((i, h[8:24]))

    def window(rows, i):
        return Probe(stamp(milliseconds=i-50), stamp(milliseconds=i+50), rows[i-50:i+50])

    event_timings = {}
    for label, binary in (("rc", args.bog), ("baseline", bundled("bog-v8.3.0"))):
        server = Bog(binary, args.workdir, name="events-" + label)
        with running(server, ready=3, http=2, term=2, kill=1):
            intake(server, partition(rows), 8, args.deadline - 3, http=2)
            for name, group in cases.items():
                samples = []
                for probe, filters, projection in group:
                    url = events_path(start, end, filters)
                    with Client(server, 2) as client:
                        code, data, _, elapsed = client.exchange("GET", url, time.monotonic() + 2)
                    check_result(records(status_is((code, {}, data), 200, url)[1], url), probe, projection)
                    samples.append(elapsed / 1e9)
                event_timings.setdefault(name, []).append(p95(samples))
    raw = raw_cases(rows, indices, end, window)
    archive = {**cases, **{key: [(probe, {}, {}) for probe in group] for key, group in raw.items()}}
    compare(args, Path(args.workdir) / "security", "sec", rows, raw, archive, end, events=event_timings)


if __name__ == "__main__":
    run(journey, timeout=120, cleanup=False)
