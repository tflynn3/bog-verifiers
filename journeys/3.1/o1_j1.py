"""Download a reversed selection and inspect the report offline on two viewports."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from browser import offline_report
from checks import FILENAME, attachment, check_report, fixture, ingest, row, serving, submit, timeline


def journey(args, bog: Bog):
    a = row(1, "INFO service=cache state=warm")
    b = row(2, "Jan 2 00:00:02 edge-01 sshd[41]: Accepted password for ana from 192.0.2.7 port 4022 ssh2")
    c = row(2, "WARN service=orders user=ana msg=<b>rétry</b>&queued")
    d = row(3, '192.0.2.9 - - [02/Jan/2026:00:00:03 +0000] "GET /orders?request_id=r-7 HTTP/1.1" 502 532')
    e = row(4, "INFO service=auth user=ana probe=skip")
    f = row(5, "INFO service=worker state=idle")
    records = [a, b, c, d, e, f]
    data = fixture([b, c, e, a, d, f])
    if len(data) != 567:
        raise ValueError(f"J1 fixture is {len(data)} bytes instead of 567")

    with serving(args, bog):
        ingest(args, bog, data)
        _, fields, choices = timeline(args, bog, 0, 6, "user", "ana", records)
        tokens = dict(choices)
        expect([index for index, _ in choices].count(1) == 1 and
               [index for index, _ in choices].count(2) == 1,
               "one checkbox for B and one for C", repr([index for index, _ in choices]))
        body = attachment(submit(args, bog, fields, tokens[2], tokens[1]))
        report = Path(args.workdir) / FILENAME
        report.write_bytes(body)

    entries = [(a, b, c, {"class_uid": "3002", "user.name": "ana", "src_endpoint.ip": "192.0.2.7",
                          "status_id": "1"}),
               (b, c, d, {})]
    for html in offline_report(args, report):
        check_report(html, records, entries, absent=(e, f))


if __name__ == "__main__":
    run(journey, timeout=90, cleanup=False)
