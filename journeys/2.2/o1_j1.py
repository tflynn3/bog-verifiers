"""Search Linux audit command events and recover every raw line."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from checks import ABSENT, JOURNEY_SECONDS, expect_events, expect_raw, ingest, row, serving


def journey(args, bog: Bog):
    a = row(1, "type=USER_CMD msg=audit(1767312001.001:11): pid=51 uid=1000 auid=1000 ses=4 "
            """msg='cwd="/home/ana" cmd=2F7573722F62696E2F6964202D75 exe="/usr/bin/sudo" terminal=pts/0 res=success'""")
    b = row(2, "type=USER_CMD msg=audit(1767312002.001:12): pid=52 uid=1001 auid=1001 ses=5 "
            """msg='cwd="/home/bob" cmd="/usr/bin/true" exe="/usr/bin/sudo" addr=192.0.2.8 res=failed'""")
    c = row(3, "type=USER_CMD msg=audit(1767312003.001:13): pid=53 uid=1000 auid=1000 ses=4 "
            """msg='cmd=XYZ exe="/usr/bin/sudo" res=success'""")
    event_a = (a, {
        "activity_id": 1, "actor.user.uid": "1000", "process.cmd_line": "/usr/bin/id -u",
        "status_id": 1, "src_endpoint.ip": ABSENT,
    })
    event_b = (b, {
        "activity_id": 1, "actor.user.uid": "1001", "process.cmd_line": "/usr/bin/true",
        "status_id": 2, "src_endpoint.ip": "192.0.2.8",
    })
    with serving(args, bog) as deadline:
        ingest(bog, deadline, [a, b, c])
        expect_events(bog, deadline, 1007, [event_a, event_b])
        expect_events(bog, deadline, 1007, [event_b],
                      **{"actor.user.uid": "1001", "src_endpoint.ip": "192.0.2.8"})
        expect_events(bog, deadline, 1007, [], **{"actor.user.uid": "1000", "src_endpoint.ip": "192.0.2.8"})
        expect_raw(bog, deadline, [a, b, c])


if __name__ == "__main__":
    run(journey, timeout=JOURNEY_SECONDS, cleanup=False)
