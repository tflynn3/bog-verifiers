"""Require invalid OCSF rules to fail at startup before Bog serves HTTP."""

import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, JourneyFailed, expect, run
from checks import KILL_SECONDS, mapping, serving, time_budget, write_rules

GATE_PATTERN = r"^gate (?P<u>[^ ]+)$"
EXIT_SECONDS = 4
POLL_SECONDS = 0.05
PROBE_SECONDS = 0.1


def rejected_start(args, bog, rules, diagnostic):
    expected = f"invalid {rules.name} ({diagnostic}) to exit 2 and be reaped within 4s"
    launch = time.monotonic()
    deadline = launch + time_budget(args.deadline - KILL_SECONDS, EXIT_SECONDS, expected)
    try:
        with bog.log_path.open("w+b") as stderr:
            bog.proc = subprocess.Popen(
                [bog.binary, "-data-dir", str(bog.data_dir), "-addr", f"127.0.0.1:{bog.port}", *bog.extra_args],
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=stderr,
            )
            while (probe_start := time.monotonic()) < deadline:
                try:
                    status, _, _ = bog.request("GET", "/healthz",
                                               timeout=min(PROBE_SECONDS, deadline - probe_start), read_body=False)
                except JourneyFailed:
                    pass
                else:
                    expect(False, f"no HTTP response from /healthz with invalid {rules.name} ({diagnostic})",
                           f"HTTP {status}")
                next_probe = min(probe_start + POLL_SECONDS, deadline)
                try:
                    code = bog.proc.wait(timeout=max(0, next_probe - time.monotonic()))
                except subprocess.TimeoutExpired:
                    continue
                expect(time.monotonic() <= deadline, expected, f"exit {code} reaped after the deadline")
                break
            else:
                expect(False, expected, "no exit reaped by the deadline")
            stderr.seek(0)
            message = stderr.read().decode("utf-8", errors="replace")
            expect(code == 2, expected, f"exit {code}, stderr {message[:160]!r}")
            expect(rules.name in message and diagnostic in message,
                   f"stderr to name {rules.name} and {diagnostic!r}", repr(message[:200]))
    finally:
        bog.kill(timeout=KILL_SECONDS)


def journey(args, bog: Bog):
    bog.data_dir.mkdir(mode=0o700)
    rules = Path(args.workdir) / "rules.json"
    bog.extra_args.extend(("-ocsf-mappings", str(rules)))
    for pattern, name, diagnostic in (
        (GATE_PATTERN, "${missing}", "missing"),
        ("(", "${u}", "pattern"),
    ):
        write_rules(rules, mapping(pattern, 3002, {"user.name": name, "status_id": 1}))
        rejected_start(args, bog, rules, diagnostic)
    write_rules(rules, mapping(GATE_PATTERN, 3002, {"user.name": "${u}", "status_id": 1}))
    with serving(args, bog, 8, 8):
        pass


if __name__ == "__main__":
    run(journey, timeout=45, cleanup=False)
