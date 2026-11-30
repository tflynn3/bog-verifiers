"""Reads and new writes continue when the original volume runs out of space."""

import errno
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace

JOURNEYS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(JOURNEYS))
sys.path.append(str(JOURNEYS / "0.4"))
from lib import Bog, JourneyFailed, expect, run
from checks import expect_query, ingest, json_object, private_directory, request, row, serving, time_left
from support import Browser


X = row(1, "payments[45] order=731 status=queued")
Y = row(2, "gateway[93] request=842 path=/pay status=201")
ACTIVE = "Active write directory"
AVAILABLE = "Filesystem available (bytes)"
MAX_AVAILABLE = 128 * 1024**2


def tmpfs_root():
    root = Path(os.environ.get("SLIPWAY_PARAM_ENOSPC_MOUNT") or "/dev/shm").resolve()
    kind = subprocess.run(["stat", "-f", "-c", "%T", "--", str(root)], check=True,
                          capture_output=True, timeout=2).stdout.strip()
    stats = os.statvfs(root)
    if kind != b"tmpfs" or not 0 < stats.f_bavail * stats.f_frsize <= MAX_AVAILABLE:
        raise RuntimeError(f"ENOSPC fixture requires writable tmpfs with at most 128 MiB free at {root}")
    return root


def fill_tmpfs(path, deadline):
    end = min(deadline, time.monotonic() + 10)
    large_block = bytes(1024**2)
    final_block = bytes(4096)
    block = large_block
    with path.open("xb", buffering=0) as filler:
        while time.monotonic() < end:
            try:
                if filler.write(block) < len(block):
                    block = final_block
            except OSError as exc:
                if exc.errno != errno.ENOSPC:
                    raise
                if block is final_block and time.monotonic() <= end:
                    return
                block = final_block
    raise RuntimeError("tmpfs filler did not encounter ENOSPC on a 4 KiB write within 10s")


def check_status(bog, deadline, extra):
    _, body = request(bog, deadline, "GET", "/ready", 200)
    ready = json_object(body, "GET /ready").get("ready")
    expect(ready is True, "GET /ready to report ready=true", repr(ready))

    _, body = request(bog, deadline, "GET", "/statusz", 200)
    status = json_object(body, "GET /statusz")
    for field, wanted in (("active_write_directory", str(extra)), ("write_status", "ready")):
        actual = status.get(field)
        expect(actual == wanted, f"GET /statusz to report {field}={wanted!r}", repr(actual)[:200])
    available = status.get("filesystem_available_bytes")
    expect(type(available) is int and available > 0,
           "GET /statusz to report a positive integer filesystem_available_bytes", repr(available)[:200])


def check_browser(args, bog, deadline, extra):
    # Use the existing loopback Chromium transport and rendered status checks.
    browser = Browser(SimpleNamespace(workdir=args.workdir, deadline=deadline), bog)
    browser.ui = (JOURNEYS / "1.0" / "status_ui.js").read_text(encoding="utf-8")
    try:
        browser.__enter__()
    except JourneyFailed as exc:
        raise RuntimeError(f"Chromium setup failed: {exc}") from exc
    try:
        url = f"{bog.base}/"
        expected = "GET / to serve HTTP 200 HTML with a visible Database status panel within 2s"
        end = time.monotonic() + time_left(deadline, 2, expected)
        reply = browser.command("Page.navigate", {"url": url}, end, expected)
        expect(reply.get("loaderId") and not reply.get("errorText"), expected, repr(reply))
        expression = (f"location.href === {json.dumps(url)} && "
                      f"[statusSnapshot({json.dumps([ACTIVE, AVAILABLE])}, location.href), document.contentType]")
        snapshot, media_type = browser.wait(expression, lambda value: bool(value and value[0]),
                                            expected, deadline=end)
        expect(snapshot["http"] == 200 and not snapshot["redirected"] and media_type == "text/html",
               "GET / to serve HTTP 200 HTML", f"HTTP {snapshot['http']}, content type {media_type!r}")
        fields = snapshot["fields"]
        expect(fields is not None, "GET / to show a visible Database status panel", "panel missing")
        active = fields.get(ACTIVE)
        expect(active == str(extra), f"Database status to show {ACTIVE} as {str(extra)!r}", repr(active))
        available = fields.get(AVAILABLE, "")
        digits = available.replace(",", "").replace(" ", "")
        expect(re.fullmatch(r"(?:[0-9]+|[0-9]{1,3}(?:[, ][0-9]{3})+)", available)
               and bool(digits.strip("0")),
               f"Database status to show {AVAILABLE} as a positive integer", repr(available))
    finally:
        browser.close()


def journey(args, bog: Bog):
    extra = private_directory(args.workdir, "B")
    with tempfile.TemporaryDirectory(prefix="bog-3.3-", dir=tmpfs_root()) as work:
        bog.data_dir = private_directory(work, "A")
        if bog.data_dir.stat().st_dev == extra.stat().st_dev:
            raise RuntimeError("ENOSPC fixture requires A and B on different filesystem devices")

        with serving(args, bog) as deadline:
            ingest(bog, deadline, X)

        bog.extra_args = ["-additional-data-dir", str(extra)]
        with serving(args, bog) as deadline:
            fill_tmpfs(Path(work) / "filler", deadline)
            check_status(bog, deadline, extra)
            check_browser(args, bog, deadline, extra)
            ingest(bog, deadline, Y)
            expect_query(bog, deadline, [X, Y])


if __name__ == "__main__":
    run(journey, timeout=75, cleanup=False)
