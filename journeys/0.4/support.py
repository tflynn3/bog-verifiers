"""Loopback Bog and Chromium drivers for the 0.4 browser journeys."""

import json
import os
import select
import shutil
import signal
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

from lib import expect


ACTION_LIMIT = 100
CLEANUP_LIMIT = 120
STEP_LIMIT = 5
LAUNCH_LIMIT = 10
UI_PATH = Path(__file__).with_name("ui.js")


def timestamp(second):
    return f"2026-01-02T00:00:{second:02d}Z"


def action_deadline(args, seconds):
    return min(time.monotonic() + seconds, args.deadline - CLEANUP_LIMIT + ACTION_LIMIT)


def remaining(deadline, expected, observed="deadline expired"):
    seconds = deadline - time.monotonic()
    expect(seconds > 0, expected, observed)
    return seconds


def ingest(args, bog, rows, size, *, status=204, suffix=b""):
    body = "".join(json.dumps({"ts": timestamp(second), "line": line}, ensure_ascii=False,
                              separators=(",", ":")) + "\n" for second, line in rows).encode("utf-8") + suffix
    if len(body) != size:
        raise ValueError(f"ingest fixture has {len(body)} bytes, expected {size}")
    expected = f"POST /ingest ({size} bytes) to return HTTP {status}"
    deadline = action_deadline(args, STEP_LIMIT)
    actual, _, _ = bog.request("POST", "/ingest", body, {"Content-Type": "application/x-ndjson"},
                               timeout=remaining(deadline, expected))
    remaining(deadline, expected, f"HTTP {actual} arrived after the deadline")
    expect(actual == status, expected, f"HTTP {actual}")


def start_bog(args, bog):
    deadline = action_deadline(args, LAUNCH_LIMIT)
    bog.start(timeout=remaining(deadline, "Bog launch within 10s"), request_timeout=STEP_LIMIT)


def terminate(proc, name, deadline, cleanup_deadline, *, group=False):
    if proc is None:
        return None

    def send(sig):
        try:
            if group:
                os.killpg(proc.pid, sig)
            else:
                proc.send_signal(sig)
        except ProcessLookupError:
            pass

    send(signal.SIGTERM)
    expected = f"{name} to exit and be reaped within 5s of SIGTERM"
    try:
        code = proc.wait(timeout=max(0, deadline - time.monotonic()))
    except subprocess.TimeoutExpired:
        send(signal.SIGKILL)
        try:
            code = proc.wait(timeout=max(0, min(STEP_LIMIT, cleanup_deadline - time.monotonic())))
        except subprocess.TimeoutExpired:
            code = "still running after SIGKILL"
        expect(False, expected, f"shutdown timed out ({code})")
    remaining(deadline, expected, f"exit {code} after the deadline")
    return code


def stop_bog(args, bog):
    expected = "Bog to exit 0 and be reaped within 5s of SIGTERM"
    deadline = action_deadline(args, STEP_LIMIT)
    remaining(deadline, expected)
    expect(bog.proc.poll() is None, expected, f"already exited with status {bog.proc.returncode}")
    code = terminate(bog.proc, "Bog", deadline, args.deadline)
    expect(code == 0, expected, f"exit {code}")


@contextmanager
def serving(args, bog):
    try:
        start_bog(args, bog)
        yield
    finally:
        if bog.proc is not None and bog.proc.poll() is None:
            terminate(bog.proc, "Bog", min(time.monotonic() + STEP_LIMIT, args.deadline), args.deadline)


class Browser:
    """Drive a real tab with Chromium's private DevTools pipe."""

    def __init__(self, args, bog):
        self.args = args
        self.origin = bog.base
        self.ui = UI_PATH.read_text(encoding="utf-8")
        self.proc = None
        self.session = None
        self.sequence = 0
        self.buffer = bytearray()

    def __enter__(self):
        chromium = shutil.which("chromium")
        if chromium is None:
            raise RuntimeError("bundled Chromium executable is missing")
        expected = "headless Chromium to launch within 10s"
        deadline = action_deadline(self.args, LAUNCH_LIMIT)
        profile = tempfile.mkdtemp(prefix="chromium-", dir=self.args.workdir)
        command = [
            # Chromium reads the DevTools pipe on fd 3 and writes to fd 4.
            "/bin/sh", "-c", 'exec 3<&0 4>&1 1>&2; exec "$@"', "chromium", chromium,
            "--headless", "--remote-debugging-pipe", "--no-sandbox", "--disable-dev-shm-usage",
            f"--user-data-dir={Path(profile).resolve()}", "--no-first-run", "--no-default-browser-check",
            "--disable-background-networking", "--disable-component-update", "--disable-extensions",
            "--disable-crashpad-for-testing", "--disable-quic",
            "--force-webrtc-ip-handling-policy=disable_non_proxied_udp",
            # Send all other traffic to a closed loopback proxy and disable implicit bypasses.
            "--proxy-server=http://127.0.0.1:1", f"--proxy-bypass-list=<-loopback>;{self.origin}",
            "--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1",
            "about:blank",
        ]
        with (Path(self.args.workdir) / "chromium.log").open("wb") as log:
            self.proc = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                         stderr=log, start_new_session=True)
        try:
            os.set_blocking(self.proc.stdin.fileno(), False)
            target = self.command("Target.createTarget", {"url": "about:blank"}, deadline, expected)
            attached = self.command("Target.attachToTarget", {"targetId": target["targetId"], "flatten": True},
                                    deadline, expected)
            self.session = attached["sessionId"]
        except BaseException:
            self.close()
            raise
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        try:
            deadline = min(time.monotonic() + STEP_LIMIT, self.args.deadline)
            terminate(self.proc, "Chromium", deadline, self.args.deadline, group=True)
        finally:
            self.proc.stdin.close()
            self.proc.stdout.close()

    def command(self, method, params, deadline, expected):
        self.sequence += 1
        message = {"id": self.sequence, "method": method, "params": params}
        if self.session is not None:
            message["sessionId"] = self.session
        data = memoryview(json.dumps(message).encode("utf-8") + b"\0")
        outgoing, incoming = self.proc.stdin.fileno(), self.proc.stdout.fileno()
        try:
            while data:
                _, writable, _ = select.select([], [outgoing], [], remaining(deadline, expected))
                expect(writable, expected, "Chromium pipe did not accept the command before the deadline")
                data = data[os.write(outgoing, data):]
        except BrokenPipeError:
            expect(False, expected, f"Chromium closed its command pipe (exit {self.proc.poll()})")

        while True:
            if (end := self.buffer.find(b"\0")) >= 0:
                reply = json.loads(self.buffer[:end])
                del self.buffer[:end + 1]
                if reply.get("id") == self.sequence:
                    remaining(deadline, expected, "Chromium replied after the deadline")
                    return reply.get("result", {"error": reply.get("error")})
                continue
            readable, _, _ = select.select([incoming], [], [], remaining(deadline, expected))
            expect(readable, expected, "Chromium did not reply before the deadline")
            chunk = os.read(incoming, 65536)
            expect(chunk, expected, f"Chromium closed its reply pipe (exit {self.proc.poll()})")
            self.buffer.extend(chunk)

    def wait(self, expression, matches, expected, *, deadline=None):
        if deadline is None:
            deadline = action_deadline(self.args, STEP_LIMIT)
        script = f"(() => {{ {self.ui}\nreturn {expression}; }})()"
        observed = "no browser result"
        while time.monotonic() < deadline:
            reply = self.command("Runtime.evaluate", {"expression": script, "returnByValue": True},
                                 deadline, expected)
            value = reply.get("result", {}).get("value")
            if matches(value):
                return value
            observed = repr(reply.get("error") or reply.get("exceptionDetails") or value)
            time.sleep(min(0.05, max(0, deadline - time.monotonic())))
        expect(False, expected, observed)

    def open(self):
        expected = "the Bog UI to open at GET / within 5s"
        deadline = action_deadline(self.args, STEP_LIMIT)
        result = self.command("Page.navigate", {"url": f"{self.origin}/"}, deadline, expected)
        expect(not (result.get("errorText") or result.get("error")), expected, repr(result))
        self.wait("[location.origin, document.readyState]",
                  lambda value: value in ([self.origin, "interactive"], [self.origin, "complete"]),
                  expected, deadline=deadline)

    def fill(self, label, value):
        self.wait(f"fill({json.dumps(label)}, {json.dumps(value)})", lambda result: result is True,
                  f"visible {label} field to accept {value!r} within 5s")

    def click(self, label):
        expected = f"enabled {label} control to be clickable within 5s"
        deadline = action_deadline(self.args, STEP_LIMIT)
        point = self.wait(f"clickPoint({json.dumps(label)})", bool, expected, deadline=deadline)
        for event in ("mousePressed", "mouseReleased"):
            result = self.command("Input.dispatchMouseEvent", {**point, "type": event,
                                  "button": "left", "clickCount": 1}, deadline, expected)
            expect(not result.get("error"), expected, repr(result))

    def results(self, step, rows, *, status=None, next_enabled=None):
        wanted = {"rows": [[timestamp(second), line] for second, line in rows]}
        if status is not None:
            wanted["status"] = True
        if next_enabled is not None:
            wanted["next"] = next_enabled
        expected = f"{step} to show {wanted['rows']!r}"
        if status is not None:
            expected += f" with {status!r}"
        if next_enabled is not None:
            expected += " with" if next_enabled else " without"
            expected += " an enabled Next control"
        self.wait(f"snapshot({json.dumps(status)})",
                  lambda value: isinstance(value, dict) and all(value.get(key) == item for key, item in wanted.items()),
                  expected)

    def status(self, label):
        self.wait(f"visibleText({json.dumps(label)})", lambda result: result is True,
                  f"the live tail to show {label!r} within 5s")
