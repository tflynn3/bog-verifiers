"""Verify the downloaded report renders locally without network requests."""

import json
import os
import shutil
import subprocess
import time
from pathlib import Path

from lib import JourneyFailed, expect
from browser import Browser, stop


def check_offline(args, body, raw_context):
    chromium = shutil.which("chromium")
    if chromium is None:
        raise RuntimeError("bundled Chromium executable is missing")
    work = Path(args.workdir).resolve()
    report = work / "incident-report.html"
    report.write_bytes(body)
    url = report.as_uri()
    command = [
        "/bin/sh", "-c", 'exec 3<&0 4>&1 1>&2; exec "$@"', "chromium", chromium,
        "--headless", "--remote-debugging-pipe", "--no-sandbox", "--disable-dev-shm-usage",
        "--no-first-run", "--disable-background-networking", "--disable-component-update",
        "--disable-extensions", "--disable-quic", "--force-webrtc-ip-handling-policy=disable_non_proxied_udp",
        "--proxy-server=http://127.0.0.1:1", "--proxy-bypass-list=<-loopback>",
        "--host-resolver-rules=MAP * ~NOTFOUND", f"--user-data-dir={work / 'chromium-profile'}", "about:blank",
    ]
    with (work / "chromium.log").open("wb") as log:
        proc = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                stderr=log, start_new_session=True)
    try:
        os.set_blocking(proc.stdin.fileno(), False)
        browser = Browser(proc, min(args.deadline - 6, time.monotonic() + 20), url)
        try:
            browser.open()
        except JourneyFailed as exc:
            raise RuntimeError(f"bundled Chromium setup failed: {exc}") from exc
        navigation = browser.command("Page.navigate", url=url)
        expect(not navigation.get("errorText"), "the report to open offline", repr(navigation.get("errorText")))
        script = f"""(() => {{
            if (location.href !== {json.dumps(url)} || document.readyState !== "complete") return null;
            return {json.dumps(raw_context)}.map(line => document.body.innerText.includes(line));
        }})()"""
        while True:
            state = browser.command("Runtime.evaluate", expression=script, returnByValue=True)
            rendered = state.get("result", {}).get("value")
            if rendered is not None:
                break
            time.sleep(min(0.05, browser.remaining()))
        expect(all(rendered), "the report to render the literal <b>& in both context lines", repr(rendered))
        expect(not browser.requests, "zero render-time network dependencies", repr(browser.requests[:8]))
    finally:
        try:
            stop(proc)
        finally:
            proc.stdin.close()
            proc.stdout.close()
