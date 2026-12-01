"""Carry the active project mapping through a two-volume shared backup and restore."""

import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from mappings import (JSON_HEADERS, KILL_SECONDS, LOGIN_PATTERN, TOTAL_SECONDS, account, apply,
                      check_deadline, check_search, configure, event_record, ingest, parse_json,
                      poll_state, private_dir, record, remaining, request, rules, serving,
                      timed_path)

OPERATOR = "operator"
ANA = record(0, "login ana")
JO = record(1, "login jo")
EVENTS = [event_record(ANA, "ana", 2), event_record(JO, "jo", 2)]


def receipt(body, label):
    data = parse_json(body, label)
    rows, point = data.get("rows"), data.get("recovery_point")
    expect(type(rows) is int and rows == 2 and isinstance(point, str) and point,
           f"{label} to report rows=2 and a recovery_point", repr(data)[:180])
    return point


def check_command(bog, deadline, subcommand, bundle, captured, *options):
    label = f"bog {subcommand}"
    expected = f"{label} to exit 0 within 10s"
    expires = min(deadline, time.monotonic() + 10)
    remaining(expires, expected)
    proc = subprocess.Popen([bog.binary, subcommand, "-backup", str(bundle), *map(str, options)],
                            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        try:
            stdout, stderr = proc.communicate(timeout=max(0, expires - time.monotonic()))
        except subprocess.TimeoutExpired:
            proc.kill()
            try:
                proc.wait(timeout=KILL_SECONDS)
            except subprocess.TimeoutExpired:
                expect(False, f"{label} to be reaped within 2s of SIGKILL", "process still running")
            expect(False, expected, "command timed out")
    finally:
        proc.stdout.close()
        proc.stderr.close()
    expect(time.monotonic() <= expires, expected, "command completed after the deadline")
    expect(proc.returncode == 0, expected, f"exit {proc.returncode}, stderr {stderr[:160]!r}")
    restored = receipt(stdout, label)
    expect(restored == captured, f"{label} to report the POST receipt's recovery_point {captured!r}",
           repr(restored)[:150])


def journey(args, bog: Bog):
    deadline = check_deadline(args)
    root = Path(args.workdir).resolve()
    configure(bog, root, {
        OPERATOR: account(OPERATOR, {"a": ["send", "search", "manage_mappings"]}, backup=True),
    }, ["a"])
    extra = private_dir(root / "E")
    backups = private_dir(root / "B")
    path = timed_path("a", "events", 0, 2, class_uid=3002, limit=10)

    with serving(bog, deadline, intermediate=True):
        ingest(bog, deadline, OPERATOR, "a", [ANA])

    bog.extra_args.extend(["-additional-data-dir", str(extra), "-backup-dir", str(backups)])
    with serving(bog, deadline, intermediate=True):
        ingest(bog, deadline, OPERATOR, "a", [JO])
        accepted = apply(bog, deadline, OPERATOR, "a", rules(LOGIN_PATTERN, 2))
        poll_state(bog, min(deadline, accepted + 10), OPERATOR, "a", "ready")
        check_search(bog, deadline, OPERATOR, path, EVENTS)
        body, _ = request(bog, deadline, OPERATOR, "POST", "/backups", 201,
                          body='{"name":"mapped"}', headers=JSON_HEADERS)
        captured = receipt(body, "POST /backups")

    bundle = backups / "mapped"
    dest, dest_extra = root / "R", root / "S"
    check_command(bog, deadline, "verify-backup", bundle, captured)
    check_command(bog, deadline, "restore-backup", bundle, captured,
                  "-dest", dest, "-additional-data-dir", dest_extra)

    bog.data_dir = dest
    bog.extra_args = ["-additional-data-dir", str(dest_extra), "-project-config", str(dest / "projects.json")]
    with serving(bog, deadline):
        check_search(bog, deadline, OPERATOR, path, EVENTS)


if __name__ == "__main__":
    run(journey, timeout=TOTAL_SECONDS)
