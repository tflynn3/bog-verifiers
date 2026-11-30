"""Exercise the frozen Bog 3.3 backup and stopped recovery guards."""

import json
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path

JOURNEYS = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(JOURNEYS), str(JOURNEYS / "3.3")]
from checks import KILL_SECONDS, ingest, json_object, private_directory, request, row, serving, time_left
from lib import JourneyFailed, expect, free_port, run


X = row(1, "web[18] request=17 status=200")
Y = row(2, "worker[31] job=62 state=done")
JSON_HEADERS = {"Content-Type": "application/json"}
CLI_SECONDS = 8


def recovery_receipt(body, label):
    receipt = json_object(body, label)
    rows = receipt.get("rows")
    point = receipt.get("recovery_point")
    expect(type(rows) is int and rows == 1, f"{label} to report rows=1", repr(rows))
    expect(isinstance(point, str) and re.fullmatch(r"[0-9a-f]{64}", point),
           f"{label} to report a recovery_point", repr(point)[:160])
    return rows, point


def cli(bog, deadline, flags, *, exit_code, probe_health=False):
    label = f"bog {flags[0]}"
    expected = f"{label} to exit {exit_code} and be reaped within {CLI_SECONDS}s"
    end = time.monotonic() + time_left(deadline, CLI_SECONDS, expected)
    with tempfile.TemporaryFile() as stdout, tempfile.TemporaryFile() as stderr:
        proc = subprocess.Popen([bog.binary, *flags], stdin=subprocess.DEVNULL,
                                stdout=stdout, stderr=stderr)
        try:
            if probe_health:
                while True:
                    probe_timeout = time_left(end, 2, expected)
                    try:
                        status, _, _ = bog.request("GET", "/healthz", read_body=False,
                                                   timeout=probe_timeout)
                    except JourneyFailed:
                        pass
                    else:
                        expect(False, f"{label} to expose no HTTP response",
                               f"GET /healthz returned HTTP {status}")
                    if proc.poll() is not None:
                        break
                    time.sleep(time_left(end, 0.01, expected))
            try:
                code = proc.wait(timeout=time_left(end, CLI_SECONDS, expected))
            except subprocess.TimeoutExpired:
                expect(False, expected, "command timed out")
            time_left(end, CLI_SECONDS, expected)
            stderr.seek(0)
            errors = stderr.read()
            expect(code == exit_code, expected, f"exit {code}, stderr {errors[:160]!r}")
            stdout.seek(0)
            return stdout.read(), errors
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=KILL_SECONDS)


def journey(args, bog):
    bog.data_dir = private_directory(args.workdir, "A")
    extra = private_directory(args.workdir, "B")
    backups = private_directory(args.workdir, "P")
    bog.extra_args = ["-backup-dir", str(backups)]

    with serving(args, bog) as deadline:
        ingest(bog, deadline, X)
        _, body = request(bog, deadline, "POST", "/backups", 201,
                          body=b'{"name":"before"}', headers=JSON_HEADERS)
        receipt = recovery_receipt(body, "POST /backups receipt")
        stdout, _ = cli(bog, deadline, ["verify-backup", "-backup", str(backups / "before")], exit_code=0)
        verified = recovery_receipt(stdout, "bog verify-backup output")
        expect(verified == receipt, "bog verify-backup to report the receipt's rows and recovery_point",
               repr(verified))

    pair = ["-additional-data-dir", str(extra)]
    bog.extra_args += pair
    bog.port = free_port()
    with serving(args, bog) as deadline:
        ingest(bog, deadline, Y)
        headers, _ = request(bog, deadline, "GET", "/backups", 405)
        expect(headers.get("allow") == "POST", "GET /backups to return Allow: POST",
               repr(headers.get("allow")))
        for payload, status, error in (
            (b'{"name":"../bad"}', 400, b"invalid backup name\n"),
            (b"x" * 4097, 413, b"backup request too large\n"),
            (b'{"name":"expanded"}', 503, b"live backup unavailable for multi-volume database\n"),
        ):
            label = f"POST /backups for the HTTP {status} case"
            _, body = request(bog, deadline, "POST", "/backups", status, body=payload,
                              headers=JSON_HEADERS, label=label)
            expect(body == error, f"{label} to return {error!r}", repr(body[:160]))
        bundle = backups / "expanded"
        try:
            bundle.lstat()
        except FileNotFoundError:
            pass
        else:
            expect(False, "P/expanded to be absent after HTTP 503", "a directory entry exists")

    reference = Path(args.workdir) / "R.ndjson"
    reference.write_text("".join(json.dumps(record) + "\n" for record in (X, Y)), encoding="utf-8")
    for mode in (["-export-stopped"], ["-verify-upgrade-from", str(reference)]):
        bog.port = free_port()
        flags = [*mode, "-data-dir", str(bog.data_dir), *pair, "-addr", f"127.0.0.1:{bog.port}"]
        deadline = args.deadline - KILL_SECONDS
        stdout, stderr = cli(bog, deadline, flags, exit_code=1, probe_health=True)
        expect(stdout == b"", f"bog {mode[0]} to leave stdout empty", repr(stdout[:160]))
        expect(b"multi-volume database" in stderr,
               f"bog {mode[0]} to identify the multi-volume database on stderr", repr(stderr[:160]))


if __name__ == "__main__":
    run(journey, timeout=100, cleanup=False)
