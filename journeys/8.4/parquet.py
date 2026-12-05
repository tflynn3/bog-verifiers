"""Run the frozen DuckDB httpfs comparator against the local S3 fixture."""

import json
import select
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path

from archive import Tail, events_path, expect, records, same_rows, status_is
from bench import Client, Paced, http_send, p95, running
from search import bog_path, sql_string


def prepare(directory, source):
    script = Path(__file__).with_name("parquet_worker.py")
    subprocess.run([sys.executable, "-B", str(script), "prepare", str(source), str(directory)],
                   check=True, timeout=18)
    return sorted(directory.glob("*.parquet"))


class Duck:
    def __init__(self, store, work):
        self.store, self.work = store, Path(work)

    def __enter__(self):
        script = Path(__file__).with_name("parquet_worker.py")
        self.log = (self.work / "duckdb.log").open("ab")
        self.process = subprocess.Popen([sys.executable, "-B", str(script), "serve", str(self.store.server_port)],
                                        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self.log)
        try:
            self.read(5)
            return self
        except BaseException:
            self.__exit__()
            raise

    def __exit__(self, *_):
        self.process.stdin.close()
        try:
            self.process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=2)
        finally:
            self.process.stdout.close()
            self.log.close()

    def read(self, timeout):
        if not select.select([self.process.stdout], [], [], timeout)[0]:
            expect(False, f"DuckDB HTTPFS response within {timeout}s", "no response")
        line = self.process.stdout.readline()
        if not line:
            raise RuntimeError(f"DuckDB worker closed stdout: {(self.work / 'duckdb.log').read_text()[-500:]}")
        return json.loads(line)

    def search(self, files, probe, filters, timeout):
        q = sql_string
        days = [file for file in files if file.stem <= probe.end[:10] and file.stem >= probe.start[:10]]
        paths = ",".join(q(f"s3://logs/parquet/{file.name}") for file in days)
        conditions = [f"ts >= {q(probe.start)}::TIMESTAMPTZ", f"ts < {q(probe.end)}::TIMESTAMPTZ"]
        if probe.literal:
            conditions.append(f"contains(line,{q(probe.literal)})")
        fields = {"class_uid": "class_uid", "user.name": "user_name", "status_id": "status_id",
                  "process.cmd_line": "cmd", "actor.user.uid": "actor_uid",
                  "user.uid": "user_uid", "activity_id": "activity_id"}
        for key, value in filters.items():
            conditions.append(f"{fields[key]} = {value if isinstance(value, int) else q(value)}")
        statement = ("SELECT strftime(ts, '%Y-%m-%dT%H:%M:%S.%fZ'),line FROM read_parquet([" + paths +
                     "]) WHERE " + " AND ".join(conditions) + " ORDER BY ts,idx")
        start = time.monotonic()
        self.process.stdin.write(json.dumps(statement).encode() + b"\n")
        self.process.stdin.flush()
        found = self.read(timeout)
        expect(time.monotonic() - start <= timeout, f"DuckDB full response within {timeout}s", "response arrived late")
        return [{"ts": ts, "line": line} for ts, line in found]


def check_result(found, probe, projection):
    raw = []
    for item in found:
        if projection:
            event = item.get("event")
            expect(isinstance(event, dict), "OCSF result with event fields", repr(item)[:180])
            for path, value in projection.items():
                field = event
                for component in path.split("."):
                    field = field.get(component) if isinstance(field, dict) else None
                expect(field == value, f"event {path}={value!r}", repr(field))
        raw.append({key: value for key, value in item.items() if key != "event"})
    same_rows(raw, probe.expected, "archived query")


@contextmanager
def gate(store, writer):
    requested = []
    errors = []

    def hold():
        entered = time.monotonic()
        requested.append(entered)
        try:
            writer.after(entered, entered + .250)
        except Exception as exc:
            errors.append(exc)

    store.gate = hold
    try:
        yield requested
        if errors:
            raise errors[0]
    finally:
        store.gate = None


def tail_receipts(tail, writer, index):
    for ack, item in writer.acks[index:]:
        tail.expect_row(item, ack)
        index += 1
    return index


def archive_families(server, store, directory, files, families, *, startup=5, http=2, term=3, kill=2,
                     memory=None, require_zero=False, with_tail=False, hot_at=86400):
    from contextlib import nullcontext
    from lib import free_port

    measurements = {}
    for family, probes in families.items():
        server.port = free_port()
        old_bytes = len(store.transfers["bog"])
        peer_before = len(store.transfers["parquet"])
        with running(server, ready=startup, http=http, term=term, kill=kill, memory=memory):
            if require_zero:
                expect(len(store.transfers["bog"]) == old_bytes, "zero S3 startup body bytes",
                       f"{sum(x[2] for x in store.transfers['bog'][old_bytes:])} bytes")
            with (Tail(server) if with_tail else nullcontext()) as tail, Paced(http_send(server, "bog", http), hot_at) as writer:
                durations = []
                index = 0
                for probe, filters, projection in probes:
                    url = events_path(probe.start, probe.end, {"limit": 2, **filters}) if filters else bog_path(probe)
                    with gate(store, writer) as requests, Client(server, http) as client:
                        started = time.monotonic()
                        code, data, completed, elapsed = client.exchange("GET", url, started + http)
                        if requests:
                            expect(any(started <= ack < completed / 1e9 for ack, _ in writer.acks),
                                   "a complete hot 204 during the archive read", "no overlapping receipt")
                    found = records(status_is((code, {}, data), 200, url)[1], url)
                    check_result(found, probe, projection)
                    durations.append(elapsed / 1e9)
                    if tail:
                        index = tail_receipts(tail, writer, index)
                if tail:
                    writer.done.set()
                    writer.thread.join(timeout=http)
                    tail_receipts(tail, writer, index)
            bog_transfers = store.transfers["bog"][old_bytes:]
            with Duck(store, directory) as duck:
                for probe, filters, _ in probes:
                    same_rows(duck.search(files, probe, filters, http), probe.expected, f"DuckDB {family} probe")
            peer_bytes = sum(data[2] for data in store.transfers["parquet"][peer_before:])
            bog_bytes = sum(data[2] for data in bog_transfers)
            expect(bog_bytes > 0 and peer_bytes > 0, f"{family} to exercise both object-storage readers",
                   f"Bog {bog_bytes}, DuckDB {peer_bytes} bytes")
            if require_zero:
                expect(all(status == 206 and size <= 256 * 1024 or status == 200 and size <= 256 * 1024
                           for status, size, _ in bog_transfers),
                       "archive data range responses at most 256 KiB",
                       repr([(status, size) for status, size, _ in bog_transfers if size > 256 * 1024][:4]))
            measurements[family] = (p95(durations), bog_bytes, peer_bytes)
    return measurements
