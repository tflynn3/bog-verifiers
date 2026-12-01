"""Keep verified recovery points and full-disk failures visible across restart."""

import errno
import os
import re
import signal
import subprocess
import sys
import tempfile
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from scheduled_backup import (START, backup_name, config, ingest, ndjson_row, private_dir,
                              query, request, scheduled_status, serving)

sys.path.append(str(Path(__file__).resolve().parents[1] / "3.1"))
from checks import Page, decode

VERIFIED = "Latest verified recovery point"
FAILED = "Latest failed backup"
REASON = "Backup destination is full"
ROWS = [
    {"ts": START, "line": "before"},
    {"ts": "2026-01-02T00:00:01Z", "line": "during"},
]
RFC3339 = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2}"
                     r"(?:\.[0-9]+)?(?:[Zz]|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])")


def filesystem(path):
    return subprocess.run(["stat", "-f", "-c", "%T", "--", str(path)], check=True,
                          capture_output=True, text=True, timeout=2).stdout.strip()


def fill(filler):
    def expire(signum, frame):
        raise TimeoutError("backup destination did not reach ENOSPC within 4s")

    end = time.monotonic() + 4
    chunk = bytes(1024 * 1024)
    previous = signal.signal(signal.SIGALRM, expire)
    try:
        signal.setitimer(signal.ITIMER_REAL, max(0.000001, end - time.monotonic()))
        with filler.open("xb", buffering=0) as stream:
            while True:
                try:
                    stream.write(chunk)
                except OSError as exc:
                    if exc.errno != errno.ENOSPC:
                        raise
                    break
        if os.statvfs(filler.parent).f_bavail != 0:
            raise RuntimeError("the ENOSPC fixture still has available blocks")
        if time.monotonic() > end:
            expire(None, None)
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def timestamp(value, label):
    valid = isinstance(value, str) and RFC3339.fullmatch(value) is not None
    if valid:
        try:
            datetime.fromisoformat(value[:19].upper())
        except ValueError:
            valid = False
    expect(valid, f"{label} to be an RFC3339 timestamp", repr(value)[:120])


def verified(entry, count):
    label = "backup_schedule.latest_verified"
    expect(isinstance(entry, dict), f"{label} to be an object", repr(entry)[:120])
    backup_name(entry, label)
    rows, digest = entry.get("rows"), entry.get("recovery_point")
    expect(type(rows) is int and rows == count and isinstance(digest, str) and bool(digest),
           f"{label} to report rows={count} and a recovery_point", repr(entry)[:170])
    timestamp(entry.get("verified_at"), f"{label}.verified_at")


def failure(entry):
    label = "backup_schedule.latest_failure"
    expect(isinstance(entry, dict), f"{label} to be an object", repr(entry)[:120])
    backup_name(entry, label)
    timestamp(entry.get("failed_at"), f"{label}.failed_at")
    expect(entry.get("reason") == REASON, f"{label}.reason to be {REASON!r}", repr(entry.get("reason"))[:120])


def await_status(bog, deadline, ready, expected):
    end = min(deadline, time.monotonic() + 14)
    last = None
    while time.monotonic() < end:
        last = scheduled_status(bog, end)
        if time.monotonic() <= end and ready(last):
            return last
        time.sleep(min(0.2, max(0, end - time.monotonic())))
    expect(False, f"{expected} within 14s", f"last backup_schedule {last!r}"[:250])


def home(bog, deadline, account):
    fields, body = request(bog, deadline, "GET", "/", account)
    return " ".join(Page(decode((200, dict(fields), body))).root.text.split())


def monitor_home(bog, deadline, recovery, failed=None):
    page = home(bog, deadline, "m")
    wanted = [VERIFIED, recovery["name"], recovery["recovery_point"], recovery["verified_at"]]
    if failed is not None:
        wanted.extend((FAILED, failed["name"], failed["failed_at"], failed["reason"]))
    for value in wanted:
        expect(value in page, f"GET / as m to display {value!r}", "expected text missing from the visible page")


def exercise(bog, deadline, filler):
    with serving(bog, deadline):
        ingest(bog, deadline, "app", ndjson_row(ROWS[0]))
        state = await_status(bog, deadline, lambda value: value.get("latest_verified") is not None,
                             "GET /statusz to report a verified scheduled backup")
        first = state["latest_verified"]
        verified(first, 1)
        expect("latest_failure" in state and state["latest_failure"] is None,
               "backup_schedule.latest_failure to be null before disk exhaustion", repr(state)[:220])
        monitor_home(bog, deadline, first)

        try:
            fill(filler)
            state = await_status(bog, deadline, lambda value: value.get("latest_failure") is not None,
                                 "GET /statusz to report a failed scheduled backup")
            failed = state["latest_failure"]
            failure(failed)
            expect(state.get("latest_verified") == first,
                   "the full-disk failure to leave the previous latest_verified receipt visible",
                   repr(state.get("latest_verified"))[:180])
            monitor_home(bog, deadline, first, failed)
            ingest(bog, deadline, "app", ndjson_row(ROWS[1]))
            query(bog, deadline, "app", ROWS, server="source with a full backup destination")
        finally:
            filler.unlink(missing_ok=True)

        state = await_status(bog, deadline, lambda value: value.get("latest_verified") not in (None, first),
                             "GET /statusz to report a new verified backup after freeing space")
        recovered = state["latest_verified"]
        verified(recovered, 2)
        expect(recovered["name"] != first["name"], "the recovered backup to have a new name", repr(recovered["name"]))
        expect(state.get("latest_failure") == failed, "the recovered backup to leave the full-disk failure visible",
               repr(state.get("latest_failure"))[:180])

    bog.extra_args[-1] = "30s"
    with serving(bog, deadline):
        state = scheduled_status(bog, deadline)
        for key, saved in (("latest_verified", recovered), ("latest_failure", failed)):
            expect(state.get(key) == saved, f"the first healthy GET /statusz after restart to preserve {key}",
                   repr(state.get(key))[:180])
        monitor_home(bog, deadline, recovered, failed)
        for account, status in ((None, 401), ("b", 403), ("w", 403)):
            request(bog, deadline, "GET", "/statusz", account, status)
        page = home(bog, deadline, "w")
        for label in (VERIFIED, FAILED):
            expect(label not in page, f"GET / as w to omit {label!r}", "section label visible")


def journey(args, bog: Bog):
    deadline = args.deadline - 6
    root = Path(args.workdir).resolve()
    mount = Path(os.environ.get("SLIPWAY_PARAM_ENOSPC_MOUNT") or "/dev/shm").resolve()
    stats = os.statvfs(mount)
    if filesystem(root) == "tmpfs":
        raise RuntimeError("Bog data for this journey must be outside tmpfs")
    if filesystem(mount) != "tmpfs" or not 0 < stats.f_blocks * stats.f_frsize <= 128 * 1024**2:
        raise RuntimeError(f"ENOSPC fixture requires a bounded tmpfs of at most 128 MiB at {mount}")
    bog.data_dir = private_dir(root / "data")
    cfg = config(root / "CFG", ("app",), search=True, backup=True)
    with tempfile.TemporaryDirectory(dir=mount) as directory:
        backups = private_dir(Path(directory) / "B")
        bog.extra_args = ["-project-config", str(cfg), "-backup-dir", str(backups), "-backup-interval", "8s"]
        exercise(bog, deadline, backups.with_name("filler"))


if __name__ == "__main__":
    run(journey, timeout=110, cleanup=False)
