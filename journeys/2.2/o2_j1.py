"""Search OpenSSH public-key and password sign-ins alongside raw history."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from checks import JOURNEY_SECONDS, expect_events, expect_raw, ingest, row, serving


def journey(args, bog: Bog):
    messages = [
        "Accepted publickey for ana from 192.0.2.8 port 4222 ssh2: "
        "ED25519 SHA256:47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU",
        "Failed publickey for invalid user bob from 192.0.2.9 port 4223 ssh2",
        "Accepted password for ana from 192.0.2.9 port 4224 ssh2",
        "Accepted publickey for ana from 999.0.2.8 port 4225 ssh2",
    ]
    rows = [row(n, f"Jan 2 00:00:0{n} host sshd[4{n}]: {message}") for n, message in enumerate(messages, 1)]
    events = [
        (rows[0], {"user.name": "ana", "status_id": 1, "src_endpoint.ip": "192.0.2.8"}),
        (rows[1], {"user.name": "bob", "status_id": 2, "src_endpoint.ip": "192.0.2.9"}),
        (rows[2], {"user.name": "ana", "status_id": 1, "src_endpoint.ip": "192.0.2.9"}),
    ]
    with serving(args, bog) as deadline:
        ingest(bog, deadline, rows)
        expect_events(bog, deadline, 3002, events)
        expect_events(bog, deadline, 3002, [events[1]], status_id=2, **{"user.name": "bob"})
        expect_raw(bog, deadline, rows)


if __name__ == "__main__":
    run(journey, timeout=JOURNEY_SECONDS, cleanup=False)
