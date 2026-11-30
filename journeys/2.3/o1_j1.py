"""Capture and restore a whole-batch prefix while the source accepts writes."""

import hashlib
import json
import multiprocessing
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, JourneyFailed, expect, run
from checks import (HTTP_SECONDS, JOURNEY_SECONDS, KILL_SECONDS, expect_history, ingest, json_object,
                    replacement, report, restore, serving, timeout, work_deadline)

SEED_ROWS = 16_384
BATCH_INTERVAL = 0.005


def generated_row(index):
    prefixes = (
        f"app worker job={index} done",
        f"192.0.2.{1 + index % 254} GET /orders/{index} 200",
        f"systemd service-{index} started",
    )
    prefix = prefixes[index % len(prefixes)] + " "
    blocks = (1024 - len(prefix) + 63) // 64
    padding = "".join(hashlib.sha256(f"{index}:{block}".encode("ascii")).hexdigest()
                      for block in range(blocks))
    second, ms = divmod(index, 1000)
    fraction = f".{ms:03d}".rstrip("0") if ms else ""
    return {"ts": f"2026-01-01T00:00:{second:02d}{fraction}Z", "line": (prefix + padding)[:1024]}


def generated_batch(start, size=2):
    return [generated_row(index) for index in range(start, start + size)]


def wait_for_checkpoint(source, deadline):
    expected = "GET /checkpointz to show rows > 0 within 15s after seeding"
    checkpoint_deadline = time.monotonic() + timeout(deadline, 15)
    observed = "no response"
    while (remaining := checkpoint_deadline - time.monotonic()) > 0:
        status, _, body = source.request("GET", "/checkpointz", timeout=min(HTTP_SECONDS, remaining))
        observed = f"HTTP {status} with body {body[:120]!r}"
        if status == 200:
            rows = json_object(body, expected).get("rows")
            if type(rows) is int and rows > 0 and time.monotonic() <= checkpoint_deadline:
                return
        time.sleep(max(0, min(0.05, checkpoint_deadline - time.monotonic())))
    expect(False, expected, observed)


def write_batches(source, deadline, state, ready, stop, result):
    # Bog's HTTP helper uses a process-local alarm for the whole exchange.
    index = SEED_ROWS
    next_start = time.monotonic()
    failure = None
    try:
        while not stop.is_set():
            rows = generated_batch(index)
            if stop.wait(max(0, next_start - time.monotonic())):
                break
            next_start = time.monotonic() + BATCH_INTERVAL
            ingest(source, deadline, rows)
            with state.get_lock():
                acknowledged = time.monotonic_ns()
                index += len(rows)
                state[0] = index
                if not state[1]:
                    state[1] = acknowledged
            ready.set()
    except JourneyFailed as exc:
        failure = (1, str(exc))
    except Exception as exc:
        failure = (2, repr(exc))
    finally:
        result.send(failure)
        result.close()
        ready.set()


def overlap_attempt(source, deadline, state, name):
    payload = json.dumps({"name": name})
    limit = timeout(deadline, 6)
    with state.get_lock():
        before = state[0]
        state[1] = 0
        began = time.monotonic_ns()
    status, _, body = source.request("POST", "/backups", payload,
                                     {"Content-Type": "application/json"}, timeout=limit)
    ended = time.monotonic_ns()
    expect(status == 201, f"POST /backups for {name} to return HTTP 201", f"HTTP {status}: {body[:120]!r}")
    result = report(f"POST /backups for {name}", body)
    with state.get_lock():
        overlaps = began < state[1] < ended
    return overlaps, before, result


def backup_under_ingest(source, deadline):
    deadline -= KILL_SECONDS  # Leave room for draining the writer before forced cleanup.
    context = multiprocessing.get_context("fork")
    # Number of acknowledged rows and the first acknowledgment since the last request started.
    state = context.Array("q", [SEED_ROWS, 0])
    ready, stop = context.Event(), context.Event()
    read_result, write_result = context.Pipe(duplex=False)
    writer = context.Process(target=write_batches, args=(source, deadline, state, ready, stop, write_result))
    writer.start()
    write_result.close()
    try:
        expect(ready.wait(timeout(deadline, JOURNEY_SECONDS)) and state[0] > SEED_ROWS,
               "the first concurrent ingest batch to return HTTP 204", "no acknowledged batch")
        attempts_deadline = time.monotonic() + timeout(deadline, 24)
        for number in range(1, 5):
            name = f"b{number}"
            overlaps, before, result = overlap_attempt(source, attempts_deadline, state, name)
            if overlaps:
                break
        expect(overlaps, "an ingest HTTP 204 while one of four backup requests is in flight", "no overlap")
    finally:
        stop.set()
        writer.join(KILL_SECONDS)
        if writer.is_alive():
            writer.kill()
            writer.join(KILL_SECONDS)
            expect(not writer.is_alive(), "the writer to be reaped within 2s of SIGKILL", "still running")
            expect(False, "the writer to stop and drain within 2s", "writer required SIGKILL")
        expect(writer.exitcode == 0, "the ingest writer to exit cleanly", f"exit {writer.exitcode}")
        failure = read_result.recv()
        read_result.close()
        writer.close()
        if failure is not None:
            code, message = failure
            if code == 1:
                raise JourneyFailed(message)
            raise RuntimeError(message)

    final = state[0]
    count = result["rows"]
    expect(count % 2 == 0 and before <= count <= final,
           f"backup rows to be even and between {before} and {final} inclusive", repr(count))
    return name, result, final


def journey(args, source: Bog):
    deadline = work_deadline(args)
    parent = Path(args.workdir) / "backups"
    parent.mkdir(mode=0o700)
    source.extra_args.extend(("-backup-dir", str(parent)))
    restored = replacement(args, source)
    with serving(source, deadline):
        for index in range(0, SEED_ROWS, 256):
            ingest(source, deadline, generated_batch(index, 256))
        wait_for_checkpoint(source, deadline)

        name, captured, final = backup_under_ingest(source, deadline)
        ingest(source, deadline, generated_batch(final))
        bundle = parent / name
        expect(bundle.is_dir(), f"POST /backups to publish bundle {name!r}", "bundle directory missing")
        restore(source, deadline, bundle, restored.data_dir, captured, seconds=12)
        with serving(restored, deadline, restored=True):
            count = captured["rows"]
            expect_history(restored, deadline, (generated_row(i) for i in range(count)), count=count, limit=1000)


if __name__ == "__main__":
    run(journey, timeout=JOURNEY_SECONDS, cleanup=False)
