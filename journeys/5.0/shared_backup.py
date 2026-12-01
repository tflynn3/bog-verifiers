"""Public CLI and HTTP checks shared by the Bog 5.0 backup journeys."""

import base64
import json
import os
import stat
import subprocess
import time
from contextlib import contextmanager
from urllib.parse import urlencode

from lib import JourneyFailed, expect

WORK_SECONDS = 112
PROJECTS = ("a", "b")
START = "2026-01-01T00:00:00Z"
END = "2026-01-01T00:01:00Z"
BACKUP_BODY = b'{"name":"s"}'
BACKUP_HEADERS = {"Content-Type": "application/json"}


def remaining(deadline, maximum, expected="the journey to finish within 112s"):
    left = deadline - time.monotonic()
    expect(left > 0, expected, "deadline expired")
    return min(maximum, left)


def private_dir(path):
    path.mkdir(mode=0o700)
    path.chmod(0o700)
    return path


def private_json(path, value):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        os.fchmod(stream.fileno(), 0o600)
        json.dump(value, stream)
    return path


def authorization(user, password):
    token = base64.b64encode(f"{user}:{password}".encode("ascii")).decode("ascii")
    return {"Authorization": f"Basic {token}"}


@contextmanager
def serving(bog, deadline):
    try:
        bog.start(timeout=remaining(deadline, 8), request_timeout=3, create_data_dir=False)
        yield
        code = bog.stop(timeout=remaining(deadline, 4))
        expect(code == 0, "Bog to exit 0 and be reaped within 4s of SIGTERM",
               f"already exited with status {bog.proc.returncode}" if code is None else f"exit {code}")
    except BaseException as failure:
        try:
            bog.kill(timeout=2)
        except JourneyFailed as cleanup:
            if isinstance(failure, JourneyFailed):
                raise JourneyFailed(f"{failure} (SIGKILL cleanup failed: {cleanup})") from None
            raise
        raise
    finally:
        bog.proc = None


def request(bog, deadline, method, path, auth, status, *, body=None, headers=None, seconds=3):
    actual, fields, data = bog.request(method, path, body, {**auth, **(headers or {})},
                                       timeout=remaining(deadline, seconds))
    check_status(method, path, actual, status, data)
    return fields, data


def check_status(method, path, actual, expected, body):
    expect(actual == expected, f"{method} {path.partition('?')[0]} to return HTTP {expected}",
           f"HTTP {actual}, body {body[:120]!r}")


def ndjson_row(row):
    return (json.dumps(row, separators=(",", ":")) + "\n").encode("ascii")


def ingest(bog, deadline, project, auth, body):
    request(bog, deadline, "POST", f"/projects/{project}/ingest", auth, 204, body=body,
            headers={"Content-Type": "application/x-ndjson"})
    return time.monotonic()


def query_path(project, route, **params):
    query = urlencode({"start": START, "end": END, **params}, safe=":")
    return f"/projects/{project}/{route}?{query}"


def records(body, label):
    try:
        rows = [json.loads(line) for line in body.decode("utf-8").splitlines() if line.strip()]
    except (ValueError, RecursionError):
        expect(False, f"{label} to return valid UTF-8 NDJSON", repr(body[:120]))
    return rows


def check_row(actual, wanted, label):
    expect(isinstance(actual, dict) and actual.get("ts") == wanted["ts"],
           f"{label} to have timestamp {wanted['ts']}",
           repr(actual.get("ts") if isinstance(actual, dict) else actual)[:100])
    expect(actual.get("line") == wanted["line"], f"{label} to preserve the exact raw line",
           f"different line {repr(actual.get('line'))[:140]}")


def receipt(label, body):
    expected = f"{label} to report integer rows and a nonempty recovery_point"
    try:
        value = json.loads(body)
    except (ValueError, RecursionError):
        expect(False, expected, repr(body[:120]))
    expect(isinstance(value, dict) and type(value.get("rows")) is int
           and isinstance(value.get("recovery_point"), str) and value["recovery_point"],
           expected, repr(value)[:160])
    return value["rows"], value["recovery_point"]


def check_private_file(path):
    try:
        info = path.lstat()
    except OSError as exc:
        expect(False, f"restore to write a private {path.name}", repr(exc))
    expect(stat.S_ISREG(info.st_mode) and stat.S_IMODE(info.st_mode) in (0o600, 0o400)
           and info.st_uid == os.geteuid(),
           f"restore to write an owned 0600 or 0400 {path.name}",
           f"mode {info.st_mode:#o}, owner UID {info.st_uid}")


def verify_and_restore(bog, deadline, bundle, dest, captured, *extra_flags):
    try:
        info = bundle.lstat()
    except OSError as exc:
        expect(False, "POST /backups to publish the private bundle s", repr(exc))
    expect(stat.S_ISDIR(info.st_mode) and info.st_mode & 0o077 == 0 and info.st_uid == os.geteuid(),
           "POST /backups to publish s as an owned private directory",
           f"mode {info.st_mode:#o}, owner UID {info.st_uid}")
    for subcommand, flags in (("verify-backup", ()), ("restore-backup", ("-dest", dest, *extra_flags))):
        label = f"bog {subcommand}"
        expected = f"{label} to exit 0 and be reaped within 15s"
        command_deadline = min(deadline, time.monotonic() + 15)
        remaining(command_deadline, 15, expected)
        proc = subprocess.Popen([bog.binary, subcommand, "-backup", str(bundle), *map(str, flags)],
                                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        try:
            try:
                stdout, stderr = proc.communicate(timeout=max(0, command_deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                proc.kill()
                try:
                    proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    expect(False, f"{label} to be reaped within 2s of SIGKILL", "process still running")
                expect(False, expected, "command timed out")
        finally:
            proc.stdout.close()
            proc.stderr.close()
        expect(time.monotonic() <= command_deadline, expected, "command completed after the deadline")
        expect(proc.returncode == 0, expected, f"exit {proc.returncode}, stderr {stderr[:160]!r}")
        actual = receipt(label, stdout)
        expect(actual == captured, f"{label} to match the HTTP 201 rows and recovery_point",
               f"rows and recovery_point {repr(actual)[:120]} instead of {repr(captured)[:120]}")
    check_private_file(dest / "projects.json")
