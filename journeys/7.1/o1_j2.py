"""Recover v7.0.0, RC checkpoint and acknowledged crash rows with exact raw and OCSF search."""

from common import (BASELINE, boot, check_rows, check_walk, checkpoint, decode_rows, encode_rows, exchange,
                    has_rows, ingest, phase, post_batch, remaining, stop, timestamp, url)
from lib import Bog, expect, run

WITNESSES = {7: ("ana", "192.0.2.7"), 4103: ("lee", "192.0.2.8")}
CRASH_LINE = " \tcafé\r\n\0" + "λ" * 1200 + " "


def ssh_row(i):
    name, ip = WITNESSES.get(i, ("bob", "198.51.100.9"))
    line = f"Jan 2 00:00:00 edge sshd[{i + 1000}]: Accepted password for {name} from {ip} port 2222 ssh2"
    return {"ts": timestamp(i // 2), "line": line}


def check_events(args, bog, originals):
    deadline = phase(args, 10)
    for i, (name, ip) in WITNESSES.items():
        path = url("/events", start=timestamp(0), end=timestamp(5000), class_uid=3002, **{"src_endpoint.ip": ip})
        _, _, body = exchange(bog, deadline, "GET", path, call_timeout=4)
        action = f"GET /events for src_endpoint.ip={ip}"
        entry, = check_rows(decode_rows(body, action), [originals[i]], action)
        try:
            event = entry["event"]
            fields = (event["class_uid"], event["src_endpoint"]["ip"], event["user"]["name"], event["status_id"])
        except (KeyError, TypeError) as exc:
            expect(False, f"{action} to return class_uid, source IP, user name and status_id", repr(exc))
        expect(fields == (3002, ip, name, 1) and type(fields[0]) is int and type(fields[3]) is int,
               f"{action} to return class_uid=3002, IP={ip}, user={name} and status_id=1", repr(fields)[:160])
    remaining(deadline, "both OCSF witness checks to finish within 10s")


def journey(args, bog: Bog):
    originals = [ssh_row(i) for i in range(8192)]
    crash_rows = [{"ts": timestamp(0), "line": CRASH_LINE}] * 2

    bog.binary = str(BASELINE)
    boot(args, bog)
    ingest(bog, phase(args, 8), originals[:4096])
    checkpoint(bog, phase(args, 12),
               lambda report: (has_rows(report, 4096) and type(report.get("packed_rows")) is int
                               and report["packed_rows"] > 0 and report.get("ordinary_wal_retired") is True),
               "v7.0.0 GET /checkpointz to show rows=4096, packed_rows>0 and ordinary_wal_retired=true within 12s",
               call_timeout=4)
    stop(args, bog)

    bog.binary = args.bog
    boot(args, bog, fresh=False)
    ingest(bog, phase(args, 8), originals[4096:])
    checkpoint(bog, phase(args, 12), lambda report: has_rows(report, 8192),
               "RC GET /checkpointz to show rows=8192 within 12s", call_timeout=4)
    post_batch(bog, args.deadline, encode_rows(crash_rows), call_timeout=4)
    stop(args, bog, crash=True)

    boot(args, bog, fresh=False)
    # The late acknowledgments sort after the two existing rows at T.
    expected = originals[:2] + crash_rows + originals[2:]
    check_walk(bog, phase(args, 12), 5000, expected, 8194, call_timeout=4)
    check_events(args, bog, originals)
    stop(args, bog)


if __name__ == "__main__":
    run(journey, timeout=110)
