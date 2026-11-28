"""Drive the visible event search using the verifier's Chromium pipe transport."""

import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

from checks import BOG_CLEANUP, deadline, remaining
from lib import expect

sys.path.append(str(Path(__file__).resolve().parents[1] / "0.4"))
from support import Browser

BROWSER_CLEANUP = 7
STEP_LIMIT = 10


class EventBrowser(Browser):
    def __init__(self, args, bog):
        super().__init__(args, bog)
        self.ui += "\n" + Path(__file__).with_name("event_ui.js").read_text(encoding="utf-8")

    def __enter__(self):
        until = self.step_deadline()
        super().__enter__()
        try:
            expected = "headless Chromium to launch and open GET / within 10s"
            result = self.command("Emulation.setTimezoneOverride", {"timezoneId": "UTC"}, until, expected)
            expect(not result.get("error"), expected, repr(result))
            result = self.command("Page.navigate", {"url": f"{self.origin}/"}, until, expected)
            expect(not (result.get("errorText") or result.get("error")), expected, repr(result))
            self.wait("[location.href, document.readyState]",
                      lambda value: value in ([f"{self.origin}/", "interactive"], [f"{self.origin}/", "complete"]),
                      expected, deadline=until)
        except BaseException:
            self.close()
            raise
        return self

    def close(self):
        expected = "Chromium to close and be reaped within 5s"
        until = min(time.monotonic() + 5, self.args.deadline - BOG_CLEANUP - 2)
        try:
            try:
                os.killpg(self.proc.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                self.proc.wait(timeout=max(0, until - time.monotonic()))
                remaining(until, expected)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(self.proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                try:
                    self.proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    expect(False, expected, "still running after SIGKILL")
                expect(False, expected, "SIGTERM timed out and Chromium required SIGKILL")
        finally:
            self.proc.stdin.close()
            self.proc.stdout.close()

    def step_deadline(self):
        return deadline(self.args, STEP_LIMIT, BOG_CLEANUP + BROWSER_CLEANUP)

    def click_at(self, point, until, expected):
        for event in ("mousePressed", "mouseReleased"):
            reply = self.command("Input.dispatchMouseEvent", {**point, "type": event,
                                 "button": "left", "clickCount": 1}, until, expected)
            expect(not reply.get("error"), expected, repr(reply))

    def search(self, start, end, event_class, field, value, timestamp=None):
        until = self.step_deadline()
        expected = f"visible {event_class} search controls to accept {field} {value!r}"
        parameters = json.dumps([start, end, event_class, field, value])
        point = self.wait(f"prepareSearch(...{parameters})", lambda result: isinstance(result, dict),
                          expected, deadline=until)
        self.click_at(point, until, expected)
        wanted = [] if timestamp is None else [timestamp]
        expected = f"{event_class} search for {field} {value!r} to show "
        expected += "zero results and a visible empty state" if timestamp is None else f"one result at {timestamp}"
        self.wait("eventResults()", lambda result: isinstance(result, dict) and not result["busy"]
                  and result["timestamps"] == wanted and (timestamp is not None or result["empty"]),
                  expected, deadline=until)

    def inspect(self, timestamp, raw, event_class):
        until = self.step_deadline()
        expected = f"the result at {timestamp} to open"
        point = self.wait(f"eventResultPoint({json.dumps(timestamp)})", bool, expected, deadline=until)
        details = f"eventDetails({json.dumps(raw)}, {json.dumps(event_class)})"
        before = self.wait(details, lambda result: isinstance(result, list), expected, deadline=until)
        self.click_at(point, until, expected)
        fields = ("user ana, source IP 192.0.2.10, and success status" if event_class == "Authentication"
                  else "method GET, path /health, and status code 200")
        expected = f"the open {event_class} result to show {fields} beside the exact raw line {raw!r}"
        self.wait(details, lambda result: isinstance(result, list) and any(group not in before for group in result),
                  expected, deadline=until)
