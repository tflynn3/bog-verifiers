"""Public UI, query, and process checks shared by the 1.0 journeys."""

import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
from contextlib import contextmanager, nullcontext
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

from lib import JourneyFailed, expect

# Reuse the existing unprivileged Chromium pipe transport.
sys.path.append(str(Path(__file__).resolve().parents[1] / "0.4"))
from support import ACTION_LIMIT, CLEANUP_LIMIT, Browser


MEMORY_BYTES = 256 * 1024**2
ALLOCATED = "Data directory allocated (bytes)"
AVAILABLE = "Filesystem available (bytes)"
HEALTH = "Database health"
WRITE = "Write status"
RATIO = "Checkpoint compression ratio"
RSS = "Resident memory (bytes)"
RSS_BUDGET = "Resident memory budget (bytes)"
FIELDS = (ALLOCATED, AVAILABLE, HEALTH, WRITE, RATIO, RSS, RSS_BUDGET)
BOG_CLEANUP = 6
BROWSER_CLEANUP = 3
NDJSON = {"Content-Type": "application/x-ndjson"}


def remaining(until, expected):
    seconds = until - time.monotonic()
    expect(seconds > 0, expected, "deadline expired")
    return seconds


def deadline(args, seconds):
    return min(time.monotonic() + seconds, args.deadline - BOG_CLEANUP - BROWSER_CLEANUP)


def memory(proc, field):
    try:
        with Path(f"/proc/{proc.pid}/status").open() as status:
            for line in status:
                if line.startswith(f"{field}:"):
                    amount, unit = line.split()[1:]
                    if unit != "kB":
                        raise RuntimeError(f"unexpected /proc unit {unit!r}")
                    return int(amount)
    except FileNotFoundError:
        pass
    code = proc.poll()
    expect(code is None, f"Bog to stay running while sampling {field}", f"exit {code}")
    raise RuntimeError(f"/proc/{proc.pid}/status has no {field}")


def check_peak(proc):
    peak = memory(proc, "VmHWM")
    expect(peak <= MEMORY_BYTES // 1024, "Bog VmHWM to be at most 262144 KiB", f"{peak} KiB")


@contextmanager
def watch_peak(bog, previous):
    """Refuse excessive RSS during requests, before the pod can run out of memory."""
    done = threading.Event()
    failures = []

    def watch():
        while not done.wait(0.02):
            proc = bog.proc
            if proc is None or proc is previous:
                continue
            try:
                check_peak(proc)
            except Exception as exc:
                failures.append(exc)
                if isinstance(exc, JourneyFailed):
                    proc.kill()
                return

    watcher = threading.Thread(target=watch)
    watcher.start()
    try:
        yield
    finally:
        done.set()
        watcher.join()
        if failures:
            raise failures[0]


@contextmanager
def serving(args, bog, *, check_memory=False):
    previous = bog.proc
    try:
        with watch_peak(bog, previous) if check_memory else nullcontext():
            until = deadline(args, 8)
            bog.start(timeout=remaining(until, "Bog to become healthy within 8s"))
            yield
    finally:
        proc = bog.proc
        if proc is not None and proc is not previous:
            expected = "Bog to exit 0 and be reaped within 4s of SIGTERM"
            try:
                if check_memory and proc.poll() is None:
                    check_peak(proc)
            finally:
                try:
                    code = bog.stop(timeout=min(4, remaining(args.deadline - 2, expected)))
                except JourneyFailed as exc:
                    try:
                        bog.kill(timeout=min(2, remaining(args.deadline, "Bog to be reaped after SIGKILL")))
                    except JourneyFailed as kill_error:
                        expect(False, expected, f"SIGTERM and SIGKILL reap failed ({kill_error})")
                    expect(False, expected, str(exc).partition("; observed ")[2])
                # Preserve a more specific failed assertion from the body if Bog already died.
                if sys.exc_info()[0] is None or code is not None:
                    expect(code == 0, expected, f"exit {proc.returncode}")


class StatusBrowser(Browser):
    def __init__(self, args, bog, until):
        # The shared transport reserves its own release's cleanup window from args.deadline.
        super().__init__(SimpleNamespace(workdir=args.workdir, deadline=until + CLEANUP_LIMIT - ACTION_LIMIT), bog)
        self.ui = Path(__file__).with_name("status_ui.js").read_text(encoding="utf-8")
        self.cleanup_until = args.deadline - BOG_CLEANUP
        self.until = until

    def __enter__(self):
        try:
            super().__enter__()
        except JourneyFailed as exc:
            raise RuntimeError(f"Chromium launch failed: {exc}") from exc
        try:
            expected = "Chromium to disable caching for status reloads"
            for method, params in (("Network.enable", {}), ("Network.setCacheDisabled", {"cacheDisabled": True})):
                reply = self.command(method, params, self.until, expected)
                expect("error" not in reply, expected, repr(reply))
        except JourneyFailed as exc:
            self.close()
            raise RuntimeError(f"Chromium setup failed: {exc}") from exc
        except BaseException:
            self.close()
            raise
        return self

    def close(self):
        try:
            for sig, seconds in ((signal.SIGTERM, 2), (signal.SIGKILL, 1)):
                try:
                    os.killpg(self.proc.pid, sig)
                except ProcessLookupError:
                    pass
                try:
                    self.proc.wait(timeout=max(0, min(seconds, self.cleanup_until - time.monotonic())))
                    return
                except subprocess.TimeoutExpired:
                    continue
            raise RuntimeError("Chromium did not exit after SIGKILL")
        finally:
            self.proc.stdin.close()
            self.proc.stdout.close()

    def load(self, until):
        expected = "GET / to load the Database status page"
        reply = self.command("Page.navigate", {"url": f"{self.origin}/"}, until, expected)
        expect(reply.get("loaderId") and not reply.get("errorText"), expected, repr(reply))
        loader = reply["loaderId"]
        parameters = json.dumps(FIELDS) + ", " + json.dumps(f"{self.origin}/")
        while time.monotonic() < until:
            frame = self.command("Page.getFrameTree", {}, until, expected)
            if frame.get("frameTree", {}).get("frame", {}).get("loaderId") == loader:
                return self.wait(f"statusSnapshot({parameters})", bool, expected, deadline=until)
            time.sleep(min(0.02, max(0, until - time.monotonic())))
        expect(False, expected, "navigation did not commit before the deadline")


def byte_count(value):
    if isinstance(value, str) and re.fullmatch(r"(?:[0-9]+|[0-9]{1,3}(?:[, ][0-9]{3})+)", value):
        digits = value.replace(",", "").replace(" ", "")
        if len(digits) <= 30:
            return int(digits)
    return None


def status_fields(snapshot):
    expect(not snapshot["redirected"], "GET / to serve the status page directly", "a redirect")
    expect(snapshot["http"] == 200, "GET / to return HTTP 200", f"HTTP {snapshot['http']}")
    fields = snapshot["fields"]
    expect(fields is not None, "GET / to show a visible Database status section", "section missing")
    return fields


def wait_status(browser, until, expected, check):
    observed = "no status response"
    while time.monotonic() < until:
        try:
            fields = status_fields(browser.load(min(until, time.monotonic() + 3)))
            result = check(fields)
            remaining(until, expected)
            return result
        except JourneyFailed as exc:
            assertion, _, result = str(exc).partition("; observed ")
            observed = f"{result} ({assertion.removeprefix('expected ')})"
        time.sleep(min(0.1, max(0, until - time.monotonic())))
    expect(False, expected, observed)


def allocated_bytes(bog, until):
    expected = "du -s -B1 on the data directory to complete before the deadline"
    try:
        result = subprocess.run(["du", "-s", "-B1", str(bog.data_dir)], capture_output=True,
                                text=True, check=True, timeout=remaining(until, expected))
    except subprocess.TimeoutExpired:
        expect(False, expected, "du timed out")
    return int(result.stdout.split()[0])


def same_instant(actual, wanted):
    if actual == wanted:
        return True
    match = re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
                         r"(?:\.([0-9]{1,9}))?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])",
                         actual) if isinstance(actual, str) else None
    if not match or (match[1] or "")[6:].strip("0"):
        return False
    try:
        return datetime.fromisoformat(actual.replace("Z", "+00:00")) == datetime.fromisoformat(
            wanted.replace("Z", "+00:00"))
    except ValueError:
        return False


def match_rows(body, offset, count, row):
    for raw in body.splitlines():
        index = offset + 1
        expect(offset < count, f"GET /query to return exactly {count} rows", f"extra row {index}")
        expected = f"GET /query row {index} to preserve its timestamp instant and raw line"
        try:
            record = json.loads(raw.decode("utf-8"))
        except (ValueError, RecursionError):
            expect(False, expected, f"invalid UTF-8 NDJSON {raw[:80]!r}")
        expect(isinstance(record, dict), expected, repr(record)[:100])
        stamp, line = row(offset)
        actual = record.get("ts")
        expect(same_instant(actual, stamp), expected, f"timestamp {actual!r} instead of {stamp}")
        actual = record.get("line")
        if actual != line:
            if isinstance(actual, str):
                difference = next((i for i, pair in enumerate(zip(actual, line)) if pair[0] != pair[1]),
                                  min(len(actual), len(line)))
                observed = f"raw line differs at offset {difference}: {actual[difference:difference + 40]!r}"
            else:
                observed = f"raw line {repr(actual)[:80]}"
            expect(False, expected, observed)
        offset += 1
    return offset
