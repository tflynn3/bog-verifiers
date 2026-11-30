"""Investigate one authorized project through the real Chromium UI."""

import html
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from browser import ProjectBrowser
from common import BOUNDS, END, START, config, ingest, project, row, serving, ssh_row
from html_checks import Timeline, timeline_matches


def journey(args, bog: Bog):
    config(bog, ["a", "b"], {"w": {"a": ["send"], "b": ["send"]}, "r": {"a": ["search"]}})
    a, b = ssh_row("a", 7), ssh_row("b", 8)
    live_a, live_b = row(2, "live-a"), row(2, "live-b")
    a3 = row(3, "app=api user=ana id=A3")
    filters = {"start": START, "end": "", "key": "user", "value": "ana"}
    home, timeline = project("a", ""), project("a", "timeline")
    with serving(bog):
        for project_id, record in (("a", a), ("b", b)):
            ingest(bog, project(project_id, "ingest"), [record], "w")
        with ProjectBrowser(args, bog) as browser:
            until = browser.deadline()
            browser.checked("Page.navigate", {"url": browser.origin + "/"}, until)
            browser.get("/", 0, until)
            since = len(browser.responses)
            browser.click_control(f"projectLink({json.dumps(home)})", until, "the project a link to open")
            browser.get(home, since, until)

            until = browser.deadline()
            since = len(browser.responses)
            bounds = json.dumps([START, END])
            browser.click_control(f"rawSearch(...{bounds})", until, "the Search history controls to submit")
            browser.get(project("a", "query"), since, until, filters={**BOUNDS, "contains": "sshd"})
            browser.wait("logTable()", lambda shown: shown == [[a["ts"], a["line"]]],
                         "the raw search table to show only project a's exact row", deadline=until)

            until = browser.deadline()
            since = len(browser.responses)
            browser.click_control(f"projectEvents(...{bounds})", until, "the Search events controls to submit")
            browser.get(project("a", "events"), since, until,
                        filters={**BOUNDS, "class_uid": "3002", "user.name": "ana"})
            browser.wait("eventResults()", lambda state: state and not state["busy"]
                         and state["timestamps"] == [a["ts"]],
                         "event search to show one Authentication result", deadline=until)
            until = browser.deadline()
            browser.click_control(f"eventResultPoint({json.dumps(a['ts'])})", until,
                                  "the Authentication result to open")
            browser.wait(f"inspected({json.dumps(a['line'])})", bool,
                         "the inspected event to show class UID 3002 and project a's exact raw line", deadline=until)

            until = browser.deadline()
            since = len(browser.responses)
            browser.click_control('pointAt(matchingControl(/^live tail$/i))', until, "Live tail to open")
            browser.get(project("a", "tail"), since, until, mime="text/event-stream")
            wanted = [[live_a["ts"], live_a["line"]]]
            browser.wait(f"trackTail({json.dumps(wanted)})", bool, "Live with an empty tail table", deadline=until)
            ingest(bog, project("b", "ingest"), [live_b], "w")
            ingest(bog, project("a", "ingest"), [live_a], "w")

            until = browser.deadline()
            expected = "only live-a and its timestamp, with no other row for 1s"

            def isolated(state):
                if state:
                    expect(state["unexpected"] is None, expected, repr(state["unexpected"]))
                    return state["rows"] == wanted
                return False

            browser.wait("window.projectTailEvidence", isolated, expected, deadline=until)
            time.sleep(1)
            browser.wait("window.projectTailEvidence", isolated, expected, deadline=until)
            browser.click_control('pointAt(matchingControl(/^stop(?: live)?(?: tail)?$/i))', until, "tail to stop")

            until = browser.deadline()
            since = len(browser.responses)
            browser.click_control(f"projectLink({json.dumps(timeline)}, 'Incident timeline')",
                                  until, "the project Incident timeline link to open")
            browser.get(timeline, since, until)
            since = len(browser.responses)
            browser.click_control(f"timelineSearch({json.dumps(timeline)}, {json.dumps(filters)})",
                                  until, "the incident timeline search form to submit")
            browser.get(timeline, since, until, filters=filters)

            until = browser.deadline()
            since = len(browser.responses)
            browser.click_control("pointAt(watchControl())", until, "the Watch control to start")
            ingest(bog, project("a", "ingest"), [a3], "w")
            until = browser.deadline()
            browser.get(project("a", "timeline/watch"), since, until, filters=filters)

            def matches(source):
                return bool(source and b["line"] not in html.unescape(source) and
                            timeline_matches(Timeline(source, [a, b, a3, live_a, live_b]), [a, a3]))

            browser.wait("timelineEvidence()", matches, "Watch to display only project a's SSH line then A3",
                         deadline=until)


if __name__ == "__main__":
    run(journey, timeout=115, cleanup=False)
