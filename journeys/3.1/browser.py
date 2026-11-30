"""Open the downloaded file using Chromium's private DevTools pipe."""

import json
import os
import select
import shutil
import signal
import subprocess
import time
from pathlib import Path
from urllib.parse import urlsplit

from lib import JourneyFailed, expect

SNAPSHOT = """(() => {
    if (document.readyState !== "complete" || !document.body) return null;
    const copy = document.body.cloneNode(true);
    const original = document.body.querySelectorAll("*");
    const cloned = copy.querySelectorAll("*");
    for (let i = 0; i < original.length; i++) {
        const style = getComputedStyle(original[i]);
        if (style.display === "none" || style.visibility === "hidden" ||
            (original[i].closest("details:not([open])") &&
             !original[i].closest("summary"))) cloned[i].remove();
    }
    return {url: location.href, html: copy.outerHTML, viewport: innerWidth,
            scrollWidth: Math.max(document.body.scrollWidth, document.documentElement.scrollWidth),
            clientWidth: document.documentElement.clientWidth,
            boldRawFragment: Array.from(document.querySelectorAll("b"))
                .some(element => element.textContent === "rétry")};
})()"""


class Browser:
    def __init__(self, proc, deadline, url):
        self.proc, self.deadline, self.url = proc, deadline, url
        self.sequence = 0
        self.session = None
        self.buffer = bytearray()
        self.requests = []

    def remaining(self):
        left = self.deadline - time.monotonic()
        expect(left > 0, "both offline report views to load within 20s", "browser deadline expired")
        return left

    def command(self, method, **params):
        self.sequence += 1
        message = {"id": self.sequence, "method": method, "params": params}
        if self.session is not None:
            message["sessionId"] = self.session
        pending = memoryview(json.dumps(message).encode() + b"\0")
        outgoing, incoming = self.proc.stdin.fileno(), self.proc.stdout.fileno()
        expected = f"Chromium to complete {method} within the 20s browser budget"
        try:
            while pending:
                _, writable, _ = select.select([], [outgoing], [], self.remaining())
                expect(writable, expected, "command pipe did not accept input")
                pending = pending[os.write(outgoing, pending):]
        except BrokenPipeError:
            expect(False, expected, f"command pipe closed, Chromium exit {self.proc.poll()}")

        while True:
            end = self.buffer.find(b"\0")
            if end < 0:
                readable, _, _ = select.select([incoming], [], [], self.remaining())
                expect(readable, expected, "no timely reply")
                data = os.read(incoming, 65536)
                expect(data, expected, f"reply pipe closed, Chromium exit {self.proc.poll()}")
                self.buffer.extend(data)
                continue
            reply = json.loads(self.buffer[:end])
            del self.buffer[:end + 1]
            if reply.get("id") == self.sequence:
                self.remaining()
                expect("error" not in reply, expected, repr(reply.get("error")))
                return reply["result"]
            event, params = reply.get("method"), reply.get("params", {})
            if event == "Network.requestWillBeSent":
                url = params["request"]["url"]
                if not (url == self.url and params.get("type") == "Document"
                        and params.get("frameId") == self.frame):
                    self.record_request(url)
            elif event in {"Network.webSocketCreated", "Network.webTransportCreated"}:
                self.record_request(params["url"])

    def record_request(self, url):
        if urlsplit(url).scheme not in {"data", "blob", "about"}:
            self.requests.append(url)

    def open(self):
        target = self.command("Target.createTarget", url="about:blank")["targetId"]
        self.session = self.command("Target.attachToTarget", targetId=target, flatten=True)["sessionId"]
        self.command("Page.enable")
        self.frame = self.command("Page.getFrameTree")["frameTree"]["frame"]["id"]
        self.command("Network.enable")
        self.command("Network.emulateNetworkConditions", offline=True, latency=0,
                     downloadThroughput=0, uploadThroughput=0)
        self.command("Network.setBlockedURLs", urls=["http://*", "https://*", "ws://*", "wss://*", "ftp://*"])

    def inspect(self, width):
        self.command("Emulation.setDeviceMetricsOverride", width=width, height=900, deviceScaleFactor=1,
                     mobile=False)
        navigation = self.command("Page.navigate", url=self.url)
        expect(not navigation.get("errorText"), "Chromium to open the downloaded HTML file",
               repr(navigation.get("errorText")))
        while True:
            result = self.command("Runtime.evaluate", expression=SNAPSHOT, returnByValue=True)
            state = result.get("result", {}).get("value")
            if state and state["url"] == self.url:
                break
            time.sleep(min(0.05, self.remaining()))
        expect(not self.requests, f"zero resource requests from the offline report at {width}px",
               repr(self.requests[:8]))
        expect(state["viewport"] == width and state["scrollWidth"] <= state["clientWidth"],
               f"no horizontal overflow at {width}px",
               f"viewport {state['viewport']}px, scroll width {state['scrollWidth']}px, "
               f"client width {state['clientWidth']}px")
        expect(not state["boldRawFragment"], "the raw rétry fragment to create no b element",
               "a b element containing rétry")
        return state["html"]


def stop(proc):
    def signal_group(sig):
        try:
            os.killpg(proc.pid, sig)
        except ProcessLookupError:
            pass

    signal_group(signal.SIGTERM)
    try:
        proc.wait(timeout=4)
    except subprocess.TimeoutExpired:
        signal_group(signal.SIGKILL)
        try:
            status = proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            status = "still running after 2s of SIGKILL"
        expect(False, "Chromium to close and be reaped within 4s", f"shutdown timed out, exit {status}")


def offline_report(args, report):
    chromium = shutil.which("chromium")
    if chromium is None:
        raise RuntimeError("bundled Chromium executable is missing")
    deadline = min(time.monotonic() + 20, args.deadline - 6)
    command = [
        "/bin/sh", "-c", 'exec 3<&0 4>&1 1>&2; exec "$@"', "chromium", chromium,
        "--headless", "--remote-debugging-pipe", "--no-sandbox", "--disable-dev-shm-usage",
        "--no-first-run", "--no-default-browser-check", "--disable-background-networking",
        "--disable-component-update", "--disable-extensions", "--disable-quic",
        "--force-webrtc-ip-handling-policy=disable_non_proxied_udp",
        "--proxy-server=http://127.0.0.1:1", "--proxy-bypass-list=<-loopback>",
        "--host-resolver-rules=MAP * ~NOTFOUND",
        f"--user-data-dir={Path(args.workdir).resolve() / 'chromium-profile'}", "about:blank",
    ]
    with (Path(args.workdir) / "chromium.log").open("wb") as log:
        proc = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                stderr=log, start_new_session=True)
    try:
        os.set_blocking(proc.stdin.fileno(), False)
        browser = Browser(proc, deadline, report.resolve().as_uri())
        try:
            browser.open()
        except JourneyFailed as exc:
            raise RuntimeError(f"bundled Chromium setup failed: {exc}") from exc
        return [browser.inspect(width) for width in (1280, 390)]
    finally:
        try:
            stop(proc)
        finally:
            proc.stdin.close()
            proc.stdout.close()
