"""Search Linux audit account changes and check the browser's class options."""

import sys
from html.parser import HTMLParser
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from checks import ABSENT, JOURNEY_SECONDS, expect_events, ingest, request, row, serving


class SelectOptions(HTMLParser):
    """Collect enabled option values for each select in the root page."""

    def __init__(self):
        super().__init__()
        self.selects = []
        self.current = None
        self.disabled_group = False

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "select":
            self.current = None if "disabled" in attrs else set()
            if self.current is not None:
                self.selects.append(self.current)
        elif tag == "optgroup":
            self.disabled_group = "disabled" in attrs
        elif tag == "option" and self.current is not None and not self.disabled_group:
            if "disabled" not in attrs and "value" in attrs:
                self.current.add(attrs["value"] or "")

    def handle_endtag(self, tag):
        if tag == "select":
            self.current = None
        if tag in ("select", "optgroup"):
            self.disabled_group = False


def journey(args, bog: Bog):
    a = row(1, "type=ADD_USER msg=audit(1767312001.001:21): pid=61 uid=0 auid=1000 ses=4 "
            """msg='op=adding user id=1001 exe="/usr/sbin/useradd" hostname=? addr=192.0.2.8 """
            "terminal=pts/0 res=success'")
    b = row(2, "type=DEL_USER msg=audit(1767312002.001:22): pid=62 uid=0 auid=1000 ses=4 "
            """msg='op=deleting user acct="ana" exe="/usr/sbin/userdel" hostname=? addr=? """
            "terminal=pts/0 res=failed'")
    event_a = (a, {
        "activity_id": 1, "status_id": 1, "actor.user.uid": "1000",
        "user.uid": "1001", "user.name": ABSENT, "src_endpoint.ip": "192.0.2.8",
    })
    event_b = (b, {
        "activity_id": 6, "status_id": 2, "actor.user.uid": "1000",
        "user.name": "ana", "src_endpoint.ip": ABSENT,
    })
    with serving(args, bog) as deadline:
        ingest(bog, deadline, [a, b])
        expect_events(bog, deadline, 3001, [event_a, event_b])
        expect_events(bog, deadline, 3001, [event_a], activity_id=1,
                      **{"user.uid": "1001", "src_endpoint.ip": "192.0.2.8"})
        expect_events(bog, deadline, 3001, [event_b], activity_id=6, **{"user.name": "ana"})
        expect_events(bog, deadline, 3001, [], activity_id=6,
                      **{"user.name": "ana", "src_endpoint.ip": "192.0.2.8"})

        _, body = request(bog, deadline, "GET", "/", 200)
        parser = SelectOptions()
        parser.feed(body.decode("utf-8", errors="replace"))
        parser.close()
        expect(any({"1007", "3001"} <= options for options in parser.selects),
               "the OCSF class selector to offer 1007 and 3001",
               f"select option values {list(map(sorted, parser.selects))!r}"[:160])


if __name__ == "__main__":
    run(journey, timeout=JOURNEY_SECONDS, cleanup=False)
