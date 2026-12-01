"""Measure durable concurrent backfill against Bog v6.2.0 and SQLite WAL+FTS5."""

import select
import subprocess
import tempfile
import threading
import time
from contextlib import closing
from functools import partial
from itertools import islice, zip_longest
from pathlib import Path
from statistics import median

from shared import (FAMILIES, JOURNEYS, checked_post, connection, encode_rows, fanout,
                    prefix, reap_on_failure, remaining, require_disk, row, start, stop)
from lib import Bog, expect, run

BASELINE = JOURNEYS.parent / "bog-v6.2.0"
PREFIX_ROWS = (50_000, 50_000, 25_000, 75_000)
ROWS = sum(PREFIX_ROWS)
BATCH_ROWS = 250
BATCHES = ROWS // BATCH_ROWS
SENDERS = 8

SQLITE_SETUP = b"""PRAGMA synchronous=FULL;
.once /dev/null
PRAGMA journal_mode=WAL;
CREATE TABLE raw(ts TEXT, line TEXT);
CREATE VIRTUAL TABLE search USING fts5(line, content='raw', content_rowid='rowid');
SELECT sqlite_version(), journal_mode, synchronous FROM pragma_journal_mode, pragma_synchronous;
"""


def sql_text(value):
    return "'" + value.replace("'", "''") + "'"


def prepare(corpus, deadline):
    streams = [prefix(corpus, family, count) for family, count in zip(FAMILIES, PREFIX_ROWS)]
    lines = (line for cycle in zip_longest(*streams) for line in cycle if line is not None)
    rows = (row(ms, line) for ms, line in enumerate(lines))
    batches = []
    for index in range(BATCHES):
        remaining(deadline, "200,000 Loghub rows to be prepared within the journey deadline")
        batch = list(islice(rows, BATCH_ROWS))
        values = ",".join(f"({sql_text(item['ts'])},{sql_text(item['line'])})" for item in batch)
        sql = (f"BEGIN; INSERT INTO raw(ts,line) VALUES {values};\n"
               f"INSERT INTO search(rowid,line) SELECT rowid,line FROM raw "
               f"WHERE rowid > last_insert_rowid()-{BATCH_ROWS};\n"
               f"COMMIT;\n.print {index}\n").encode("utf-8")
        batches.append((index, encode_rows(batch), sql))
    # Exhaust the iterators so prefix length checks also cover the last batch.
    if next(rows, None) is not None or len(batch) != BATCH_ROWS:
        raise ValueError("unexpected Loghub fixture row count")
    return [batches[sender::SENDERS] for sender in range(SENDERS)]


def sample_peak(bog):
    try:
        with Path(f"/proc/{bog.proc.pid}/status").open() as status:
            for line in status:
                if line.startswith("VmHWM:"):
                    _, amount, unit = line.split()
                    if unit != "kB":
                        raise RuntimeError(f"unexpected VmHWM unit {unit!r}")
                    expect(int(amount) <= 256 * 1024, "RC VmHWM to be at most 256 MiB",
                           f"{amount} KiB")
                    return
    except FileNotFoundError:
        pass
    expect(False, "RC to stay running with a measurable VmHWM", f"process status {bog.proc.poll()}")


def bog_trial(binary, directory, queues, deadline, label, *, candidate=False):
    bog = Bog(binary, directory)

    def send(sender_queue, end):
        with closing(connection(bog)) as conn:
            for index, payload, _ in sender_queue:
                acknowledged = checked_post(conn, payload, end, f"{label} ingest batch {index}",
                                            204, wanted_body=b"")
        return acknowledged

    with reap_on_failure(bog):
        start(bog, deadline, 4, 4)
        workers = [partial(send, sender_queue) for sender_queue in queues]
        action = f"{label} to acknowledge all {BATCHES} batches within 10s"
        sampler = partial(sample_peak, bog) if candidate else None
        started, acks = fanout(workers, deadline, action, seconds=10, sample=sampler)
        if candidate:
            sample_peak(bog)
        stop(bog, deadline, require_zero=False)
    return max(acks) - started


def sqlite_reply(writer, command, deadline, expected, action):
    wait = remaining(deadline, action)
    try:
        writer.stdin.write(command)
        writer.stdin.flush()
        ready, _, _ = select.select([writer.stdout], [], [], min(wait, remaining(deadline, action)))
        response = writer.stdout.readline() if ready else b""
        acknowledged = time.monotonic()
        expect(response == expected and acknowledged <= deadline, action,
               f"reply {response[:100]!r}" if ready else "no reply before the deadline")
    except OSError as exc:
        expect(False, action, repr(exc))
    return acknowledged


def sqlite_trial(directory, queues, deadline):
    lock = threading.Lock()

    def send(sender_queue, end):
        for index, _, sql in sender_queue:
            with lock:
                acknowledged = sqlite_reply(writer, sql, end, f"{index}\n".encode(),
                                            f"SQLite batch {index} to confirm COMMIT")
        return acknowledged

    setup_end = min(deadline, time.monotonic() + 4)
    with (Path(directory) / "sqlite.log").open("wb") as log:
        writer = subprocess.Popen(
            ["stdbuf", "-oL", "sqlite3", "-batch", "-bail", "-init", "/dev/null",
             str(Path(directory) / "sqlite.db")],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log)
        try:
            sqlite_reply(writer, SQLITE_SETUP, setup_end, b"3.40.1|wal|2\n",
                         "SQLite 3.40.1 to initialize WAL, synchronous=FULL and FTS5 within 4s")
            workers = [partial(send, sender_queue) for sender_queue in queues]
            action = f"SQLite to acknowledge all {BATCHES} commits within 10s"
            started, acks = fanout(workers, deadline, action, seconds=10)
            sqlite_reply(writer, b"SELECT count(*) FROM raw;\n", deadline, f"{ROWS}\n".encode(),
                         f"SQLite to store {ROWS} rows")
            writer.stdin.close()
            action = "SQLite to exit 0 and be reaped within 2s of EOF"
            try:
                status = writer.wait(timeout=min(2, remaining(deadline, action)))
            except subprocess.TimeoutExpired:
                expect(False, action, "process still running")
            expect(status == 0, action, f"exit {status}")
        finally:
            if writer.poll() is None:
                writer.kill()
                try:
                    writer.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    expect(False, "SQLite to be reaped within 2s of SIGKILL", "process still running")
            try:
                writer.stdin.close()
            except BrokenPipeError:
                pass
            writer.stdout.close()
    return max(acks) - started


def journey(args, bog: Bog):
    if not Path("/proc/self/status").is_file():
        raise RuntimeError("Linux /proc is required to measure RC VmHWM")
    require_disk(args.workdir)
    deadline = args.deadline - 4
    queues = prepare(args.corpus, deadline)
    trials = {
        "v6.2": partial(bog_trial, BASELINE, label="Bog v6.2.0"),
        "SQLite": sqlite_trial,
        "RC": partial(bog_trial, bog.binary, label="RC", candidate=True),
    }
    rates = {label: [] for label in trials}
    order = tuple(trials)
    for label in (*order, *reversed(order)):
        with tempfile.TemporaryDirectory(dir=args.workdir) as directory:
            elapsed = trials[label](directory, queues, deadline)
            rates[label].append(ROWS / elapsed)
    baseline, sqlite, rc = (median(rates[label]) for label in order)
    expect(rc >= 2 * baseline and rc >= sqlite,
           "RC median rows/s to be at least 2x Bog v6.2.0 and at least SQLite's",
           f"RC {rc:.1f}, Bog v6.2.0 {baseline:.1f}, SQLite {sqlite:.1f} rows/s")


if __name__ == "__main__":
    run(journey, timeout=115, cleanup=False)
