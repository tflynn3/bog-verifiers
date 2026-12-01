"""Public CLI and HTTP checks for scheduled shared backups."""

import json
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlencode

from lib import JourneyFailed, expect, free_port, query_difference

sys.path.append(str(Path(__file__).resolve().parents[1] / "5.0"))
from shared_backup import authorization, ndjson_row, private_dir, private_json, receipt

START = "2026-01-02T00:00:00Z"
END = "2026-01-03T00:00:00Z"
PASSWORD = "fixture"


def config(path, projects, *, search=False, backup=False):
    permissions = ["send", "search"] if search else ["send"]
    accounts = {
        "m": {"password": PASSWORD, "grants": {}, "monitor": True},
        "w": {"password": PASSWORD, "grants": {project: permissions for project in projects}},
    }
    if backup:
        accounts["b"] = {"password": PASSWORD, "grants": {}, "backup": True}
    return private_json(path, {"projects": projects, "accounts": accounts})


def remaining(deadline, limit, expected):
    left = deadline - time.monotonic()
    expect(left > 0, expected, "deadline expired")
    return min(left, limit)


@contextmanager
def serving(bog, deadline):
    bog.port = free_port()
    try:
        bog.start(timeout=remaining(deadline, 8, "Bog to start before the journey deadline"),
                  request_timeout=2, create_data_dir=False)
        yield
    finally:
        if bog.proc is not None:
            primary = sys.exc_info()[1]
            expected = "Bog to exit 0 and be reaped within 4s of SIGTERM"
            try:
                try:
                    code = bog.stop(timeout=4)
                except JourneyFailed:
                    bog.kill(timeout=1)
                    raise
                expect(code == 0, expected, f"exit {code}" if code is not None else
                       f"already exited with status {bog.proc.returncode}")
            except JourneyFailed as cleanup:
                if isinstance(primary, JourneyFailed):
                    raise JourneyFailed(f"{primary} (shutdown: {cleanup})") from None
                if primary is None:
                    raise
            finally:
                bog.proc = None


def request(bog, deadline, method, path, account, status=200, *, body=None, content_type=None):
    expected = f"{method} {path.partition('?')[0]} as {account or 'unauthenticated caller'} to return HTTP {status}"
    headers = authorization(account, PASSWORD) if account else {}
    if content_type:
        headers["Content-Type"] = content_type
    actual, fields, data = bog.request(method, path, body, headers, raw_headers=True,
                                       timeout=remaining(deadline, 2, expected))
    expect(actual == status, expected, f"HTTP {actual}, body {data[:120]!r}")
    return fields, data


def ingest(bog, deadline, project, body):
    request(bog, deadline, "POST", f"/projects/{project}/ingest", "w", 204, body=body,
            content_type="application/x-ndjson")


def query(bog, deadline, project, wanted, *, server):
    label = f"GET /projects/{project}/query on {server}"
    params = urlencode({"start": START, "end": END, "limit": 1000}, safe=":")
    _, body = request(bog, deadline, "GET", f"/projects/{project}/query?{params}", "w")
    try:
        actual = [json.loads(line) for line in body.decode("utf-8").splitlines()]
    except (ValueError, RecursionError) as exc:
        expect(False, f"{label} to return valid UTF-8 NDJSON", repr(exc))
    expect(len(actual) == len(wanted), f"{label} to return exactly {len(wanted)} rows",
           f"{len(actual)} rows")
    for index, (original, row) in enumerate(zip(wanted, actual), 1):
        if row != original:
            expect(False, f"{label} row {index} to match the exact timestamp and line",
                   query_difference(original, row))


def json_object(body, label):
    expected = f"{label} to return a JSON object"
    try:
        value = json.loads(body)
    except (ValueError, RecursionError) as exc:
        expect(False, expected, repr(exc))
    expect(isinstance(value, dict), expected, repr(value)[:140])
    return value


def schedule(bog, deadline):
    _, body = request(bog, deadline, "GET", "/statusz", "m")
    fields = json_object(body, "GET /statusz")
    expect("backup_schedule" in fields, "GET /statusz to include backup_schedule", "field missing")
    return fields["backup_schedule"]


def scheduled_status(bog, deadline):
    value = schedule(bog, deadline)
    expect(isinstance(value, dict), "GET /statusz to report an active backup_schedule", repr(value)[:140])
    return value


def backup_name(entry, label):
    name = entry.get("name")
    expect(isinstance(name, str) and bool(name) and name not in {".", ".."}
           and "/" not in name and "\x00" not in name and not name.startswith(".bog-backup-v1-"),
           f"{label}.name to be a backup basename", repr(name)[:100])
    return name


def command(bog, deadline, flags, *, seconds=8, status=0):
    label = f"bog {flags[0]}"
    expected = f"{label} to exit {status} within {seconds}s"
    end = min(deadline, time.monotonic() + seconds)
    remaining(end, seconds, expected)
    proc = subprocess.Popen([bog.binary, *map(str, flags)], stdin=subprocess.DEVNULL,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        try:
            stdout, stderr = proc.communicate(timeout=max(0, end - time.monotonic()))
        except subprocess.TimeoutExpired:
            proc.kill()
            try:
                proc.wait(timeout=1)
            except subprocess.TimeoutExpired:
                expect(False, f"{label} to be reaped within 1s of SIGKILL", "process still running")
            expect(False, expected, "command timed out")
    finally:
        proc.stdout.close()
        proc.stderr.close()
    expect(time.monotonic() <= end and proc.returncode == status, expected,
           f"exit {proc.returncode}, stderr {stderr[:200]!r}")
    return stdout, stderr


def check_receipt(bog, deadline, captured, subcommand, bundle, *flags):
    stdout, _ = command(bog, deadline, (subcommand, "-backup", bundle, *flags))
    actual = receipt(f"bog {subcommand}", stdout)
    expect(actual == captured, f"bog {subcommand} to match the captured rows and recovery_point",
           f"rows and recovery_point {actual!r} instead of {captured!r}")
