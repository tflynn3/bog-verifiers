"""Search growing raw history before and after restarting under a 256 MiB cap."""

import multiprocessing
import os
import sys
import tempfile
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from functools import partial
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from support import budget, require_linux, serving

T = datetime(2025, 1, 1, tzinfo=timezone.utc)
PADDING = "x" * 10240
BATCH_SIZE = 256
BATCH_COUNT = 128
WINDOWS = (0, 16384, 32764)
MAX_RSS_BYTES = 268_435_456  # 256 MiB


def timestamp(i):
    return (T + timedelta(minutes=i)).isoformat().replace("+00:00", "Z")


def row(i):
    tag = "NEEDLE" if i % 4 == 1 else "needle"
    return {"ts": timestamp(i), "line": f"{tag}-{i}-{PADDING}"}


def query(bog, k, deadline):
    bog.expect_query(timestamp(k), timestamp(k + 3), [row(k), row(k + 2)], contains="needle", limit=10,
                     timeout=budget(deadline, 2, f"the query for row {k} to finish before teardown"))


def query_worker(bog, deadline, sender):
    try:
        query(bog, 0, deadline)
    except Exception as exc:
        sender.send(exc)
    else:
        sender.send(None)


@contextmanager
def live_query(bog, deadline):
    # A separate process gives the query its own connection and request alarm.
    context = multiprocessing.get_context("fork")
    receiver, sender = context.Pipe(duplex=False)
    with receiver, sender:
        worker = context.Process(target=query_worker, args=(bog, deadline, sender))
        worker.start()
        sender.close()
        try:
            yield
            expected = "the concurrent query to finish during ingest"
            expect(receiver.poll(0) or receiver.poll(budget(deadline, 2, expected)), expected,
                   "no query result before the deadline")
            error = receiver.recv()
            if error is not None:
                raise error
        finally:
            if worker.is_alive():
                worker.kill()
            worker.join(timeout=2)
            if worker.is_alive():
                raise RuntimeError("could not reap the query client")
            worker.close()


def proc_peak_rss_bytes(pid):
    status_path = Path(f"/proc/{pid}/status")
    for line in status_path.read_text().splitlines():
        if line.startswith("VmHWM:"):
            _, amount, unit = line.split()
            if unit == "kB":
                return int(amount) * 1024
    raise RuntimeError(f"missing readable VmHWM in {status_path}")


def check_memory_budget(bog, stage):
    if bog.proc is None:
        return
    if bog.proc.poll() is not None:
        expect(False, f"Bog to remain running within 256 MiB during {stage}",
               f"process exited with status {bog.proc.returncode} ({bog.log_tail()})")
    peak = proc_peak_rss_bytes(bog.proc.pid)
    expect(peak <= MAX_RSS_BYTES,
           "Bog peak resident memory (VmHWM) <= 268435456 bytes (256 MiB)",
           f"VmHWM={peak} bytes ({peak / (1024 * 1024):.1f} MiB) during {stage}")
    return peak


def ingest_batch(bog, batch, deadline):
    first = batch * BATCH_SIZE
    rows = [row(i) for i in range(first, first + BATCH_SIZE)]
    expected = f"batch {batch + 1} to return HTTP 204 within the 60s ingest window"
    status = bog.ingest(rows, timeout=budget(deadline, 2, expected))
    expect(status == 204 and time.monotonic() <= deadline, expected,
           f"HTTP {status}" if status != 204 else "HTTP 204 after the ingest deadline")
    # Enforce the 256 MiB cap continuously so an unbounded binary fails cleanly at 256 MiB
    # instead of growing to the verifier container's 1 GiB pod limit.
    check_memory_budget(bog, f"batch {batch + 1}")


def oom_counts(group):
    events = dict(line.split() for line in (group / "memory.events").read_text().splitlines())
    return {name: int(events[name]) for name in ("oom", "oom_kill")}


@contextmanager
def contained_start(parent, evidence):
    if parent is None:
        yield None
        return
    if "memory" not in (parent / "cgroup.subtree_control").read_text().split():
        raise RuntimeError(f"cgroup v2 parent {parent} has no delegated memory controller")
    group = Path(tempfile.mkdtemp(prefix="bog-journey-", dir=parent))
    try:
        for name, limit in (("memory.max", str(MAX_RSS_BYTES)), ("memory.swap.max", "0")):
            path = group / name
            path.write_text(f"{limit}\n")
            if path.read_text().strip() != limit:
                raise RuntimeError(f"{path} did not retain the configured limit {limit}")
        members = group / "cgroup.procs"
        if members.read_text().strip():
            raise RuntimeError(f"new cgroup {group} is populated")
        initial = oom_counts(group)

        def enter():
            members.write_text("0\n")
            if members.read_text().split() != [str(os.getpid())]:
                raise RuntimeError(f"Bog was not the sole process in {group} before exec")

        try:
            yield enter
        finally:
            peak = int((group / "memory.peak").read_text())
            final = oom_counts(group)
            deltas = {name: final[name] - initial[name] for name in initial}
            evidence.update(memory_peak=peak, initial=initial, final=final, deltas=deltas)
            expect(peak <= MAX_RSS_BYTES, "cgroup memory.peak <= 268435456 bytes", f"{peak} bytes")
            expect(not any(deltas.values()), "zero increases in cgroup oom and oom_kill counters", deltas)
    finally:
        group.rmdir()


def journey(args, bog: Bog, *, native=False):
    active_deadline = args.deadline - 10
    require_linux()
    supplied = os.environ.get("SLIPWAY_PARAM_JOURNEY_CGROUP_PARENT") if native else None
    if native and not supplied:
        raise RuntimeError("native O1/J1 requires a writable delegated cgroup v2 parent")
    parent = Path(supplied) if supplied else None
    ingest_memory, restart_memory = {}, {}
    with contained_start(parent, ingest_memory) as enter:
        with serving(bog, active_deadline, 15, preexec_fn=enter):
            ingest_deadline = min(active_deadline, time.monotonic() + 60)
            for batch in range(32):
                ingest_batch(bog, batch, ingest_deadline)
            with live_query(bog, ingest_deadline):
                for batch in range(32, BATCH_COUNT):
                    ingest_batch(bog, batch, ingest_deadline)
            for k in WINDOWS:
                query(bog, k, active_deadline)
            ingest_memory["VmHWM"] = check_memory_budget(bog, "post-ingest queries")
    with contained_start(parent, restart_memory) as enter:
        with serving(bog, active_deadline, 15, preexec_fn=enter):
            check_memory_budget(bog, "restart startup")
            for k in WINDOWS:
                query(bog, k, active_deadline)
            restart_memory["VmHWM"] = check_memory_budget(bog, "post-restart queries")
    scope = "native cgroup v2" if parent is not None else "RSS-only smoke"
    print(f"{scope} memory evidence in bytes: initial start {ingest_memory}, restart {restart_memory}")


if __name__ == "__main__":
    argv = sys.argv[1:]
    native = argv[:1] == ["--native"]
    run(partial(journey, native=native), argv=argv[1:] if native else argv, timeout=120, cleanup=False)
