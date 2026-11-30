"""Act on the rendered Incident timeline in the verifier's bundled Chromium."""

import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from checks import stamp, until
from lib import JourneyFailed, expect
from markup import Page, observed_rows, rows_match

sys.path.append(str(Path(__file__).resolve().parents[1] / "0.4"))
from support import Browser

SCRIPT = Path(__file__).with_name("timeline_ui.js")


class TimelineBrowser(Browser):
    def __init__(self, args, bog, records):
        super().__init__(args, bog)
        self.ui += "\n" + SCRIPT.read_text(encoding="utf-8")
        self.records = records
        self.launch_deadline = None

    def __enter__(self):
        self.launch_deadline = self.deadline(5)
        try:
            return super().__enter__()
        except JourneyFailed as exc:
            raise RuntimeError(f"bundled Chromium could not start: {exc}") from exc
        finally:
            self.launch_deadline = None

    def command(self, method, params, deadline, expected):
        if self.launch_deadline is not None:
            deadline = min(deadline, self.launch_deadline)
        return super().command(method, params, deadline, expected)

    def close(self):
        try:
            os.killpg(self.proc.pid, signal.SIGTERM)
            self.proc.wait(timeout=max(0, min(3, self.args.deadline - time.monotonic() - 6)))
        except ProcessLookupError:
            self.proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(self.proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            self.proc.wait(timeout=2)
        finally:
            self.proc.stdin.close()
            self.proc.stdout.close()

    def deadline(self, seconds):
        return until(self.args, seconds, reserve=11)

    def navigate(self, path):
        expected = f"the browser to open GET {path} within 5s"
        deadline = self.deadline(5)
        reply = self.command("Page.navigate", {"url": self.origin + path}, deadline, expected)
        expect(not (reply.get("error") or reply.get("errorText")), expected, repr(reply))
        return self.wait("navigation()", lambda state: state and state["http"] == 200
                         and urlsplit(state["url"]).path == urlsplit(path).path,
                         expected, deadline=deadline)

    def click_action(self, expression, expected, *, deadline=None):
        deadline = self.deadline(5) if deadline is None else deadline
        point = self.wait(expression, bool, expected, deadline=deadline)
        self.click_point(point, deadline, expected)

    def click_point(self, point, deadline, expected):
        for event in ("mousePressed", "mouseReleased"):
            reply = self.command("Input.dispatchMouseEvent", {**point, "type": event, "button": "left",
                                 "clickCount": 1}, deadline, expected)
            expect("error" not in reply, expected, repr(reply))

    def snapshot(self, deadline, expected):
        state = self.wait("timelineSnapshot()", lambda result: isinstance(result, dict), expected, deadline=deadline)
        return state, Page(state["html"], self.records)

    def await_page(self, predicate, expected, *, seconds=5):
        deadline = self.deadline(seconds)
        observation = "no rendered timeline"
        while time.monotonic() < deadline:
            state, page = self.snapshot(deadline, expected)
            if predicate(state, page):
                return state, page
            observation = f"{state['url']!r}, {observed_rows(page)}, text {page.root.text[:280]!r}"
            time.sleep(min(0.1, max(0, deadline - time.monotonic())))
        expect(False, expected, observation)

    def results(self, rows, start, key, value, end=None, *, seconds=5, document=None,
                details=None, allow_form=False):
        expected = f"the active {key}={value} filter to show exactly {[record['ts'] for record in rows]!r} in order"
        if details:
            expected += f" with exact raw and {details[1]!r} for {details[0]['ts']}"
        if document is not None:
            expected += " in the same page"

        def matches(state, page):
            return (filter_matches(state, start, key, value, end, allow_form=allow_form) and
                    (document is None or state["document"] == document) and rows_match(page, rows) and
                    (details is None or page.detail_scope(*details) is not None))

        return self.await_page(matches, expected, seconds=seconds)

    def open_result(self, record):
        expected = f"the timeline match at {record['ts']} to open within 5s"
        deadline = self.deadline(5)
        _, page = self.snapshot(deadline, expected)
        node = next((node for node, (ts, _) in page.matches if ts == record["ts"]), None)
        expect(node is not None, expected, observed_rows(page))
        self.click_action(f"resultPoint({int(node.attrs['data-verifier-node'])})", expected, deadline=deadline)

    def assert_stays(self, rows, document):
        expected = "the paused timeline to keep exactly T01, T03, T05 in order in the same page for 5s"
        cutoff = time.monotonic() + 5
        deadline = until(self.args, 6, reserve=11)
        while True:
            sample_started = time.monotonic()
            state, page = self.snapshot(deadline, expected)
            expect(state["document"] == document and filter_matches(state, 0, "request", "r-7")
                   and rows_match(page, rows), expected, f"{state['url']!r}, {observed_rows(page)}")
            if sample_started >= cutoff:
                return
            time.sleep(min(0.1, max(0, cutoff - time.monotonic())))


def filter_matches(state, start, key, value, end=None, *, allow_form=False):
    location = urlsplit(state["url"])
    query = parse_qs(location.query, keep_blank_values=True)
    if location.path != "/timeline" or state["http"] != 200:
        return False
    bounds = {"start": stamp(start), "end": "" if end is None else stamp(end)}
    wanted = {**bounds, "key": key, "value": value}
    if all(query.get(name, [""] if name == "end" else []) == [value] for name, value in wanted.items()):
        return True
    return allow_form and state["filter"] == wanted
