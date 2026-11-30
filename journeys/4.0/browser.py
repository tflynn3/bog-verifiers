"""Observe the browser's actual requests while driving visible project controls."""

import json
import os
import select
import signal
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from common import basic
from lib import expect

journeys = Path(__file__).resolve().parents[1]
sys.path.append(str(journeys / "0.4"))
from support import Browser, remaining

SCRIPTS = [
    journeys / "0.5" / "event_ui.js",
    journeys / "3.0" / "timeline_ui.js",
    Path(__file__).with_name("project_ui.js"),
]


class ProjectBrowser(Browser):
    def __init__(self, args, bog):
        super().__init__(args, bog)
        self.ui += "\n" + "\n".join(path.read_text(encoding="utf-8") for path in SCRIPTS)
        self.requests = {}
        self.responses = []

    def __enter__(self):
        super().__enter__()
        try:
            deadline = self.deadline()
            self.checked("Emulation.setTimezoneOverride", {"timezoneId": "UTC"}, deadline)
            self.checked("Network.enable", {}, deadline)
            self.checked("Network.setExtraHTTPHeaders", {"headers": {"Authorization": basic("r")}}, deadline)
        except BaseException:
            self.close()
            raise
        return self

    def deadline(self):
        return min(time.monotonic() + 8, self.args.deadline - 10)

    def checked(self, method, params, deadline):
        expected = f"Chromium to complete {method}"
        result = self.command(method, params, deadline, expected)
        expect(not (result.get("error") or result.get("errorText")), expected, repr(result))
        return result

    def close(self):
        expected = "Chromium to close within 4s"
        deadline = time.monotonic() + 4
        try:
            if self.proc.poll() is None:
                try:
                    os.killpg(self.proc.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
            try:
                self.proc.wait(timeout=max(0, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(self.proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                try:
                    self.proc.wait(timeout=1)
                except subprocess.TimeoutExpired:
                    expect(False, expected, "still running 1s after SIGKILL")
                expect(False, expected, "SIGTERM timed out and required SIGKILL")
            expect(time.monotonic() <= deadline, expected, "Chromium exited after the deadline")
        finally:
            self.proc.stdin.close()
            self.proc.stdout.close()

    def command(self, method, params, deadline, expected):
        # Keep network events from the same pipe that carries the command replies.
        self.sequence += 1
        message = {"id": self.sequence, "method": method, "params": params}
        if self.session is not None:
            message["sessionId"] = self.session
        pending = memoryview(json.dumps(message).encode() + b"\0")
        outgoing, incoming = self.proc.stdin.fileno(), self.proc.stdout.fileno()
        try:
            while pending:
                _, ready, _ = select.select([], [outgoing], [], remaining(deadline, expected))
                expect(ready, expected, "Chromium command pipe write timed out")
                pending = pending[os.write(outgoing, pending):]
        except BrokenPipeError:
            expect(False, expected, f"Chromium command pipe closed (exit {self.proc.poll()})")

        while True:
            end = self.buffer.find(b"\0")
            if end >= 0:
                reply = json.loads(self.buffer[:end])
                del self.buffer[:end + 1]
                if reply.get("id") == self.sequence:
                    remaining(deadline, expected, "Chromium replied after the deadline")
                    return reply.get("result", {"error": reply.get("error")})
                self.record(reply)
                continue
            ready, _, _ = select.select([incoming], [], [], remaining(deadline, expected))
            expect(ready, expected, "Chromium reply pipe read timed out")
            chunk = os.read(incoming, 65536)
            expect(chunk, expected, f"Chromium reply pipe closed (exit {self.proc.poll()})")
            self.buffer.extend(chunk)

    def record(self, event):
        method = event.get("method")
        if method == "Network.requestWillBeSent":
            params = event["params"]
            self.requests[params["requestId"]] = (params["request"]["method"], params["timestamp"])
        if method == "Network.responseReceived":
            params = event["params"]
            if params["requestId"] not in self.requests:
                return
            verb, started = self.requests.pop(params["requestId"])
            response = params["response"]
            self.responses.append((verb, response, params["timestamp"] - started))

    def get(self, path, since, deadline, *, filters=None, mime=None):
        expected = f"the browser to receive HTTP 200 for GET {path}" + (f" as {mime}" if mime else "")
        matched = None

        def received(_):
            nonlocal matched
            for verb, response, elapsed in self.responses[since:]:
                url = urlsplit(response["url"])
                actual = parse_qs(url.query, keep_blank_values=True)
                if (url.scheme + "://" + url.netloc == self.origin and url.path == path
                        and verb == "GET" and response["status"] == 200
                        and (not mime or response["mimeType"] == mime)
                        and all(actual.get(name, [""] if name == "end" else []) == [value]
                                for name, value in (filters or {}).items())):
                    matched = elapsed
                    return True
            return False

        self.wait("null", received, expected, deadline=deadline)
        if path.endswith(("/query", "/events", "/tail", "/watch")):
            expect(matched <= 2, f"GET {path} response headers within 2s", f"{matched:.3f}s")

    def click_control(self, expression, deadline, expected):
        point = self.wait(expression, bool, expected, deadline=deadline)
        for event in ("mousePressed", "mouseReleased"):
            self.checked("Input.dispatchMouseEvent", {**point, "type": event, "button": "left",
                                                        "clickCount": 1}, deadline)
