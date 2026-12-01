"""Apply rules asynchronously during write and raw-query traffic."""

import hashlib
import sys
import threading
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, JourneyFailed, expect, run
from mappings import (EPOCH, TOTAL_SECONDS, account, apply, check_deadline, check_search,
                      configure, event_record, ingest, mapping_status, poll_state,
                      record, remaining, rules, serving, timed_path)

ROW_COUNT = 96_000
BATCH_SIZE = 1_000
WINDOW_SIZE = 2_400
OPERATOR = "operator"
PROJECT = "a"
MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")


def fixture(i):
    digest = hashlib.sha256(str(i).encode("ascii")).hexdigest()
    ip = f"10.{i // 65536}.{(i // 256) % 256}.{i % 256}"
    user = f"u{digest[:12]}"
    if i % 3 == 0:
        line = f"sso sign-in user={user} ip={ip} trace={digest}"
    elif i % 3 == 1:
        instant = EPOCH + timedelta(seconds=i)
        clf = f"{instant.day:02d}/{MONTHS[instant.month - 1]}/{instant:%Y:%H:%M:%S} +0000"
        line = f'{ip} - - [{clf}] "GET /v2/tenant/{digest[:8]}/item/{digest[8:24]} HTTP/1.1" 200 4096'
    else:
        line = f"node-{digest[:8]} kernel: nvme timeout sector={i} device=nvme0n1"
    return record(i, line), user, ip


def check_peak(proc):
    path = Path(f"/proc/{proc.pid}/status")
    try:
        for line in path.read_text().splitlines():
            if line.startswith("VmHWM:"):
                amount, unit = line.split()[1:]
                if unit != "kB":
                    raise RuntimeError(f"unexpected VmHWM unit {unit!r}")
                expect(int(amount) <= 256 * 1024, "Bog VmHWM to stay at or below 256 MiB", f"{amount} KiB")
                return
    except FileNotFoundError:
        pass
    code = proc.poll()
    expect(code is None, "Bog to stay running while measuring VmHWM", f"process exited with status {code}")
    raise RuntimeError(f"missing VmHWM in {path}")


@contextmanager
def watch_peak(bog):
    done = threading.Event()
    failures = []

    def sample():
        try:
            while not done.is_set():
                check_peak(bog.proc)
                done.wait(0.02)
        except Exception as failure:
            failures.append(failure)
            # Stop a growing process even during a blocked HTTP exchange.
            try:
                bog.kill(timeout=2)
            except JourneyFailed as cleanup:
                if isinstance(failure, JourneyFailed):
                    failures[0] = JourneyFailed(f"{failure} (SIGKILL cleanup: {cleanup})")

    watcher = threading.Thread(target=sample)
    watcher.start()
    try:
        yield
    finally:
        done.set()
        watcher.join()
        if failures:
            raise failures[0]
        check_peak(bog.proc)


def journey(args, bog: Bog):
    if not Path("/proc/self/status").is_file():
        raise RuntimeError("Linux /proc is required to measure Bog VmHWM")
    deadline = check_deadline(args)
    seed_deadline = args.deadline - (TOTAL_SECONDS - 45)
    configure(bog, Path(args.workdir).resolve(),
              {OPERATOR: account(OPERATOR, {PROJECT: ["send", "search", "manage_mappings"]})}, [PROJECT])
    candidate = rules(r"^sso sign-in user=(?P<u>[^ ]+) ip=(?P<ip>[^ ]+) trace=[a-f0-9]+$", 1,
                      **{"src_endpoint.ip": "${ip}"})

    with serving(bog, deadline), watch_peak(bog):
        for start in range(0, ROW_COUNT, BATCH_SIZE):
            ingest(bog, seed_deadline, OPERATOR, PROJECT, (
                fixture(i)[0] for i in range(start, start + BATCH_SIZE)
            ))

        accepted = apply(bog, deadline, OPERATOR, PROJECT, candidate)
        building = poll_state(bog, min(deadline, accepted + 2), OPERATOR, PROJECT, "building",
                              interval=0.01)
        overlap = min(deadline, building + 2)
        incoming = fixture(ROW_COUNT)[0]
        ingest(bog, overlap, OPERATOR, PROJECT, [incoming])
        raw_path = timed_path(PROJECT, "query", ROW_COUNT - 1, ROW_COUNT + 1)
        check_search(bog, overlap, OPERATOR, raw_path, [fixture(ROW_COUNT - 1)[0], incoming])
        status, state, observed, _ = mapping_status(bog, overlap, OPERATOR, PROJECT)
        expect(status == 200 and state == "building",
               "GET /projects/a/ocsf-mappings/status to return HTTP 200 with state=building "
               "after ingest and raw search",
               observed)
        remaining(overlap, "ingest, raw search, and the second building check to finish within 2s")

        poll_state(bog, min(deadline, accepted + 30), OPERATOR, PROJECT, "ready")
        for start in range(0, ROW_COUNT + 1, WINDOW_SIZE):
            end = min(start + WINDOW_SIZE, ROW_COUNT + 1)
            wanted = []
            for i in range(start, end, 3):
                row, user, ip = fixture(i)
                wanted.append(event_record(row, user, 1, src_endpoint={"ip": ip}))
            path = timed_path(PROJECT, "events", start, end, class_uid=3002, limit=1_000)
            check_search(bog, deadline, OPERATOR, path, wanted)


if __name__ == "__main__":
    run(journey, timeout=TOTAL_SECONDS)
