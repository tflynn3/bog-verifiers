"""CLI, HTTP and NDJSON checks for the stopped-copy upgrade journeys."""

import http.client
import io
import json
import os
import re
import shutil
import signal
import subprocess
import time
from contextlib import closing, contextmanager
from datetime import datetime
from functools import lru_cache
from itertools import zip_longest
from pathlib import Path

from lib import Bog, JourneyFailed, expect, free_port

V123 = Path(__file__).resolve().parents[2] / "bog-v1.23.0"
START = "2026-01-02T00:00:00Z"
END = "2026-01-02T00:00:01Z"
TERM_SECONDS = 4
KILL_SECONDS = 1
HTTP_SECONDS = 2
HEALTH = "/healthz"
RFC3339 = re.compile(r"(\d{4}-\d{2}-\d{2}[Tt]\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?([Zz]|[+-]\d{2}:\d{2})")
MISMATCH = re.compile(
    r"\b(?:mismatch\w*|differ\w*|miss(?:ing|es)|short\w*|truncat\w*|absent|eof|ended|"
    r"end of (?:file|reference)|(?:do|does|did) not match|expected .+ (?:got|found)|extra|unequal)\b",
    re.IGNORECASE,
)


def time_left(deadline, cap, expected):
    remaining = deadline - time.monotonic()
    expect(remaining > 0, expected, "deadline expired")
    return min(remaining, cap)


def within(deadline, seconds):
    return min(deadline, time.monotonic() + seconds)


def pause(deadline, seconds):
    time.sleep(max(0, min(seconds, deadline - time.monotonic())))


def setup(args, upgrade):
    if not V123.is_file() or not os.access(V123, os.X_OK):
        raise RuntimeError(f"bundled executable is missing or not executable: {V123}")
    work = Path(args.workdir).resolve()
    upgrade.data_dir = work / "U"
    # Leave time for SIGTERM and, if needed, SIGKILL and reaping.
    return Bog(V123, work, name="S"), work, args.deadline - TERM_SECONDS - KILL_SECONDS


def kill(proc, label):
    if proc is not None and proc.poll() is None:
        proc.kill()
        try:
            proc.wait(timeout=KILL_SECONDS)
        except subprocess.TimeoutExpired:
            expect(False, f"{label} to be killed and reaped within 1s", "process still running")


@contextmanager
def serving(bog, deadline, *, reference=None, rows=None, startup=6):
    bog.port = free_port()
    bog.proc = None
    try:
        if reference is None:
            bog.start(timeout=time_left(deadline, startup, "Bog to become healthy before the deadline"),
                      request_timeout=HTTP_SECONDS, create_data_dir=not bog.data_dir.exists())
        else:
            start_verified(bog, within(deadline, startup), reference, rows, startup)
        yield
        code = bog.stop(timeout=TERM_SECONDS)
        expect(code == 0, "Bog to exit 0 and be reaped within 4s of SIGTERM",
               f"exit {bog.proc.returncode}" if code is None else f"exit {code}")
    finally:
        kill(bog.proc, "Bog")


def stopped_copies(source, work, deadline):
    expected = "both stopped copies to finish before the journey deadline"

    def timed_out(signum, frame):
        expect(False, expected, "copy deadline expired")

    previous_handler = signal.signal(signal.SIGALRM, timed_out)
    try:
        signal.setitimer(signal.ITIMER_REAL, time_left(deadline, float("inf"), expected))
        shutil.copytree(source.data_dir, work / "R")
        shutil.copytree(source.data_dir, work / "U")
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous_handler)


def tail(path):
    with path.open("rb") as stream:
        stream.seek(max(0, path.stat().st_size - 240))
        return repr(stream.read(240))


def export_stopped(binary, work, deadline, seconds):
    reference = work / "ref.ndjson"
    stderr = work / "export.stderr"
    expected = f"-export-stopped to exit 0 within {seconds}s"
    deadline = within(deadline, seconds)
    with reference.open("wb") as output, stderr.open("wb") as errors:
        proc = subprocess.Popen([binary, "-data-dir", str(work / "R"), "-export-stopped"],
                                stdin=subprocess.DEVNULL, stdout=output, stderr=errors)
    try:
        try:
            code = proc.wait(timeout=time_left(deadline, seconds, expected))
        except subprocess.TimeoutExpired:
            expect(False, expected, "process still running at the deadline")
        time_left(deadline, seconds, expected)
        expect(code == 0, expected, f"exit {code}, stderr {tail(stderr)}")
    finally:
        kill(proc, "-export-stopped")
    return reference


def launch_verification(bog, reference):
    stdout = reference.with_suffix(".stdout")
    stderr = reference.with_suffix(".stderr")
    with stdout.open("wb") as output, stderr.open("wb") as errors:
        bog.proc = subprocess.Popen(
            [bog.binary, "-data-dir", str(bog.data_dir), "-verify-upgrade-from", str(reference),
             "-addr", f"127.0.0.1:{bog.port}"],
            stdin=subprocess.DEVNULL, stdout=output, stderr=errors,
        )
    return stdout, stderr


def json_object(data):
    try:
        value = json.loads(data)
    except (ValueError, RecursionError):
        return {}
    return value if isinstance(value, dict) else {}


def verification_reports(stdout):
    data = stdout.read_bytes()
    report = json_object(data)
    if "verified_rows" in report:
        return [report["verified_rows"]]
    reports = (json_object(line) for line in data.splitlines())
    return [report["verified_rows"] for report in reports if "verified_rows" in report]


def listener_open(bog, deadline, *, rejected=False):
    """Distinguish connection refusal from an open listener without a healthy response."""
    expected = f"GET {HEALTH} loopback probe to connect or be refused within 2s"
    timeout = time_left(deadline, HTTP_SECONDS, expected)
    with closing(http.client.HTTPConnection("127.0.0.1", bog.port, timeout=timeout)) as connection:
        try:
            connection.connect()
        except ConnectionRefusedError:
            return False
        except OSError as exc:
            expect(False, expected, repr(exc))
        if rejected:
            # TCP acceptance alone violates the closed-listener requirement.
            try:
                connection.request("GET", HEALTH)
            except OSError:
                pass
        return True


def start_verified(bog, deadline, reference, rows, seconds):
    expected = f"-verify-upgrade-from to report verified_rows={rows} before serving GET {HEALTH} 200 within {seconds}s"
    stdout, stderr = launch_verification(bog, reference)
    observed = "listener stayed closed"
    while time.monotonic() < deadline:
        code = bog.proc.poll()
        expect(code is None, expected, f"exit {code}, stderr {tail(stderr)}" if code is not None else "")
        if listener_open(bog, deadline):
            reports = verification_reports(stdout)
            expect(reports == [rows] and type(reports[0]) is int, expected,
                   f"listener open with stdout {tail(stdout)}")
            try:
                status, _, _ = bog.request("GET", HEALTH, timeout=time_left(deadline, HTTP_SECONDS, expected))
            except JourneyFailed as failure:
                observed = str(failure).partition("; observed ")[2]
            else:
                if status == 200:
                    time_left(deadline, HTTP_SECONDS, expected)
                    return
                observed = f"HTTP {status}"
        pause(deadline, 0.02)
    expect(False, expected, observed)


def reject_reference(bog, deadline, reference, row_number):
    expected = f"verification of {reference.name} to exit nonzero within 12s, identify a mismatch at row {row_number}, and keep the listener closed"
    deadline = within(deadline, 12)
    bog.port = free_port()
    stdout, stderr = launch_verification(bog, reference)
    try:
        while time.monotonic() < deadline:
            code = bog.proc.poll()
            expect(not listener_open(bog, deadline, rejected=True), expected, f"GET {HEALTH} could connect")
            if code is not None:
                break
            pause(deadline, 0.01)
        else:
            expect(False, expected, "process still running at the deadline")
        diagnostic = stderr.read_text(encoding="utf-8", errors="replace")
        position = re.compile(rf"""\brow(?:[ _-]number)?\b["']?\s*(?:[:=#]\s*)?["']?{row_number}\b""",
                              re.IGNORECASE)
        expect(code != 0 and position.search(diagnostic) and MISMATCH.search(diagnostic), expected,
               f"exit {code}, stderr {diagnostic[:240]!r}")
        reports = verification_reports(stdout)
        expect(not reports, f"verification of {reference.name} to omit a verified_rows report", repr(reports)[:160])
        time_left(deadline, 12, expected)
    finally:
        kill(bog.proc, f"verification of {reference.name}")


def stamp(seconds, millis=None):
    fraction = "" if millis is None else f".{millis:03d}"
    return f"2026-01-02T00:00:{seconds:02d}{fraction}Z"


def row(ts, line):
    return {"ts": ts, "line": line}


def encode_rows(rows):
    return b"".join(json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n"
                    for record in rows)


def expect_wire_size(actual, expected):
    if actual != expected:
        raise RuntimeError(f"ingest fixture is {actual} bytes, expected {expected}")


def ingest(bog, deadline, payload, label):
    expected = f"POST /ingest {label} to return HTTP 204"
    status, _, body = bog.request("POST", "/ingest", payload, {"Content-Type": "application/x-ndjson"},
                                  timeout=time_left(deadline, HTTP_SECONDS, expected))
    expect(status == 204, expected, f"HTTP {status} with body {body[:120]!r}")


def query(bog, deadline, start, end, *, timeout=HTTP_SECONDS, **params):
    return bog.query_response(start, end, timeout=time_left(deadline, timeout, "GET /query to complete"),
                              raw_headers=True, **params)


def cursor_headers(headers):
    return [value for name, value in headers if name.lower() == "bog-next-cursor"]


@lru_cache(maxsize=1024)
def instant(ts):
    match = RFC3339.fullmatch(ts)
    if match is None:
        raise ValueError("invalid RFC3339 timestamp")
    seconds, fraction, zone = match.groups()
    return datetime.fromisoformat(seconds + ("+00:00" if zone.upper() == "Z" else zone)), int(
        (fraction or "").ljust(9, "0"))


def compare_rows(actual, wanted, deadline, label):
    """Compare ordered timestamp instants and exact UTF-8 line bytes through EOF."""
    for index, (encoded, expected_row) in enumerate(zip_longest(actual, wanted), 1):
        expected = f"{label} to match timestamp and raw line at row {index}"
        time_left(deadline, float("inf"), expected)
        if expected_row is None:
            expect(False, f"{label} to reach EOF after row {index - 1}", f"extra row {index}: {encoded[:160]!r}")
        expect(encoded is not None, expected, "early EOF")
        try:
            record = json.loads(encoded.decode("utf-8"))
            same = (instant(record["ts"]) == instant(expected_row["ts"])
                    and record["line"].encode("utf-8") == expected_row["line"].encode("utf-8"))
        except (ValueError, KeyError, TypeError, AttributeError, OverflowError, RecursionError):
            same = False
        expect(same, expected, f"{encoded[:160]!r} instead of {expected_row!r}" if not same else "")
    time_left(deadline, float("inf"), f"{label} comparison to finish before the deadline")


def check_export(reference, wanted, deadline):
    with reference.open("rb") as stream:
        compare_rows(stream, wanted, deadline, "-export-stopped")


def ordinary_query(bog, deadline, start, end, limit, wanted, label):
    deadline = within(deadline, HTTP_SECONDS)
    status, _, body = query(bog, deadline, start, end, limit=limit)
    expect(status == 200, f"{label} GET /query to return 200", f"HTTP {status} with body {body[:120]!r}")
    compare_rows(io.BytesIO(body), wanted, deadline, label)


def walk(bog, deadline, end, wanted, label):
    deadline = within(deadline, 10)

    def pages():
        params = {"page": 1}
        page = 1
        limit = 1000
        while True:
            status, headers, body = query(bog, deadline, START, end, limit=limit, **params)
            expect(status == 200, f"{label} page {page} to return HTTP 200",
                   f"HTTP {status} with body {body[:120]!r}")
            for index, record in enumerate(io.BytesIO(body), 1):
                if index > limit:
                    expect(False, f"{label} page {page} to respect limit={limit}", f"at least {index} rows")
                yield record
            cursors = cursor_headers(headers)
            if not cursors:
                return
            expect(len(cursors) == 1 and cursors[0], f"{label} page {page} to supply a usable next cursor",
                   repr(cursors)[:160])
            params = {"cursor": cursors[0]}
            page += 1

    compare_rows(pages(), wanted, deadline, label)
