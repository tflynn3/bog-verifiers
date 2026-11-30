"""Public backup, restore, and raw-query checks for Bog 2.3."""

import json
import os
import re
import shutil
import signal
import subprocess
import time
from contextlib import contextmanager
from datetime import datetime, timezone

from lib import Bog, JourneyFailed, expect, free_port

START = "2026-01-01T00:00:00Z"
END = "2026-01-01T00:01:00Z"
JOURNEY_SECONDS = 115
HTTP_SECONDS = 2
KILL_SECONDS = 2
RECOVERY_POINT = re.compile(r"[0-9a-f]{64}")
TIMESTAMP = re.compile(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.([0-9]{1,9}))?(Z|[+-]\d\d:\d\d)")


def work_deadline(args):
    # At most two children can need SIGKILL and reaping at the work deadline.
    return args.deadline - 2 * KILL_SECONDS


def timeout(deadline, seconds):
    remaining = deadline - time.monotonic()
    expect(remaining > 0, "the journey to finish within 115s including cleanup", "work deadline expired")
    return min(seconds, remaining)


def row(second, line):
    return {"ts": f"2026-01-01T00:00:{second:02d}Z", "line": line}


def start(bog, deadline, *, restored=False):
    bog.start(timeout=timeout(deadline, 8), request_timeout=HTTP_SECONDS,
              create_data_dir=not restored, probe_path="/ready")


@contextmanager
def serving(bog, deadline, *, restored=False):
    try:
        start(bog, deadline, restored=restored)
        yield bog
        code = bog.stop(timeout=timeout(deadline, 4))
        expect(code == 0, "Bog to exit 0 and be reaped within 4s of SIGTERM",
               f"exit {code}" if code is not None else f"already exited with status {bog.proc.returncode}")
    except BaseException as failure:
        try:
            bog.kill(timeout=KILL_SECONDS)
        except JourneyFailed as cleanup:
            if isinstance(failure, JourneyFailed):
                raise JourneyFailed(f"{failure} (SIGKILL cleanup failed: {cleanup})") from None
            raise
        raise


def replacement(args, source):
    bog = Bog(args.bog, args.workdir, name="restored")
    while bog.port == source.port:
        bog.port = free_port()
    return bog


def ingest(bog, deadline, rows):
    status, _, body = bog.ingest_response(rows, timeout=timeout(deadline, HTTP_SECONDS))
    expect(status == 204, "POST /ingest to return HTTP 204", f"HTTP {status} with body {body[:100]!r}")


def json_object(body, expected):
    try:
        value = json.loads(body)
    except (ValueError, RecursionError) as exc:
        expect(False, expected, repr(exc))
    expect(isinstance(value, dict), expected, repr(value)[:180])
    return value


def report(label, body, *, rows=None, original=None):
    expected = f"{label} to report "
    if original is not None:
        expected += f"{original!r}"
    else:
        expected += (f"one JSON object with {'an integer' if rows is None else rows} rows "
                     "and a lowercase 64-hex recovery_point")
    value = json_object(body, expected)
    digest = value.get("recovery_point")
    expect(value.keys() == {"rows", "recovery_point"} and type(value["rows"]) is int
           and isinstance(digest, str) and RECOVERY_POINT.fullmatch(digest)
           and (rows is None or value["rows"] == rows)
           and (original is None or value == original), expected, repr(value)[:180])
    return value


def command(bog, deadline, subcommand, *flags, seconds=8, exit_code=0):
    label = f"bog {subcommand}"
    limit = timeout(deadline, seconds)
    proc = subprocess.Popen([bog.binary, subcommand, *map(str, flags)], stdin=subprocess.DEVNULL,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        try:
            stdout, stderr = proc.communicate(timeout=limit)
        except BaseException as exc:
            proc.kill()
            try:
                proc.wait(timeout=KILL_SECONDS)
            except subprocess.TimeoutExpired:
                expect(False, f"{label} to be reaped within 2s of SIGKILL", "process still running")
            if not isinstance(exc, subprocess.TimeoutExpired):
                raise
            expect(False, f"{label} to finish within {seconds}s", "command timed out")
    finally:
        proc.stdout.close()
        proc.stderr.close()
    expect(proc.returncode == exit_code, f"{label} to exit {exit_code}",
           f"exit {proc.returncode}, stderr {stderr[:160]!r}, stdout {stdout[:100]!r}")
    return stdout, stderr


def backup(source, deadline, parent, name, rows):
    stdout, _ = command(source, deadline, "backup", "-url", source.base, "-name", name)
    result = report("bog backup", stdout, rows=rows)
    bundle = parent / name
    expect(bundle.is_dir(), f"bog backup to publish bundle {name!r}", "bundle directory missing")
    return bundle, result


def copy_bundle(bundle, destination, deadline):
    def expired(signum, frame):
        expect(False, "the backup copy to finish within the journey deadline", "copy timed out")

    limit = timeout(deadline, JOURNEY_SECONDS)
    previous = signal.signal(signal.SIGALRM, expired)
    signal.setitimer(signal.ITIMER_REAL, limit)
    try:
        shutil.copytree(bundle, destination, symlinks=True)
    except OSError as exc:
        expect(False, "the published backup to be copyable", repr(exc)[:180])
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def absent(path, when):
    expect(not os.path.lexists(path), f"restore destination to be absent {when}", f"{path.name!r} exists")


def restore(source, deadline, bundle, dest, original, *, seconds=8):
    absent(dest, "before restore")
    stdout, _ = command(source, deadline, "restore-backup", "-backup", bundle, "-dest", dest, seconds=seconds)
    report("bog restore-backup", stdout, original=original)
    expect(dest.is_dir(), "bog restore-backup to publish the restored data directory", "directory missing")


def normalized_timestamp(value):
    parts = TIMESTAMP.fullmatch(value) if isinstance(value, str) else None
    if parts is not None:
        seconds, fraction, zone = parts.groups()
        try:
            return (datetime.fromisoformat(seconds + ("+00:00" if zone == "Z" else zone))
                    .astimezone(timezone.utc), (fraction or "").ljust(9, "0"))
        except (ValueError, OverflowError):
            pass
    return None


def expect_history(bog, deadline, rows, *, count, limit):
    wanted = iter(rows)
    seen = 0
    cursor = None
    while True:
        status, headers, body = bog.query_response(
            START, END, limit=limit, page=1 if cursor is None else None, cursor=cursor,
            timeout=timeout(deadline, HTTP_SECONDS), raw_headers=True,
        )
        expect(status == 200, "each GET /query page to return HTTP 200", f"HTTP {status}: {body[:100]!r}")
        for line in body.splitlines():
            seen += 1
            expected = next(wanted, None)
            expect(expected is not None, f"GET /query to return exactly {count} rows", f"at least {seen} rows")
            actual = json_object(line, f"GET /query row {seen} to be an NDJSON object")
            timestamp = actual.get("ts")
            expect(timestamp == expected["ts"] or normalized_timestamp(timestamp) == normalized_timestamp(expected["ts"]),
                   f"GET /query row {seen} timestamp to be {expected['ts']}", repr(timestamp)[:100])
            expect(actual.get("line") == expected["line"], f"GET /query row {seen} to preserve the exact raw line",
                   f"different line {repr(actual.get('line'))[:160]}")
        cursors = [value for name, value in headers if name.lower() == "bog-next-cursor"]
        if not cursors:
            break
        expect(len(cursors) == 1 and cursors[0], "Bog-Next-Cursor to contain one continuation token", repr(cursors)[:160])
        cursor = cursors[0]
    expect(seen == count, f"GET /query to return exactly {count} rows", f"{seen} rows")
