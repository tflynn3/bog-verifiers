"""Shared public-client timing, fixtures and comparators for Bog 8.4."""

import json
import hashlib
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlencode

from archive import Bog, allocated, expect, row, stamp, status_is

sys.path.append(str(Path(__file__).resolve().parents[1] / "8.3"))
from contract import (Client, NS, VL_COUNT, VL_INGEST, accepted, bundled, http_intake, instant,
                      p95, remaining, run_writers, wait_count)
from fixture import DAY, JAN_2, stamp as microstamp
from sqlite_replay import exchange, sql_batch

ROWS = 1_000_000
FIXTURES = Path("/fixtures")
MIXED = {
    "default": "74506c99456e685f62381259f6e9b46638117b3bedb0368f1966084f752dee13",
    "dec03": "20e728654759b6067dda01ff9641f25c6669fc3fc5e1d27770f4d79fb1500a28",
    "dec04": "a1bfd517cfa404587c5298a0f19971dcb8506cf939ab872b8447396d6abd2d43",
}


def cpus():
    allowed = sorted(os.sched_getaffinity(0))
    if len(allowed) < 4:
        raise RuntimeError(f"qualification requires four CPUs, affinity exposes {len(allowed)}")
    quota = Path("/sys/fs/cgroup/cpu.max")
    if quota.exists():
        limit, period = quota.read_text().split()
        if limit != "max" and int(limit) < 4 * int(period):
            raise RuntimeError(f"qualification requires four CPUs, cgroup CPU quota is {limit}/{period}")
    os.sched_setaffinity(0, allowed[:4])
    os.environ["GOMAXPROCS"] = "4"


def payload(rows):
    return b"".join((json.dumps(item, ensure_ascii=False, separators=(",", ":")) + "\n").encode()
                    for item in rows)


def mixed(date="default"):
    path = FIXTURES / f"loghub-84-{date}.ndjson"
    return load_batches(path, ROWS, checksum=MIXED[date])


def load_batches(path, count, *, checksum=None, batch=1000):
    digest = hashlib.sha256()
    batches = []
    with path.open("rb") as source:
        for start in range(0, count, batch):
            lines = [source.readline() for _ in range(min(batch, count - start))]
            if not lines[-1].endswith(b"\n"):
                raise RuntimeError(f"{path} ended before row {count}")
            block = b"".join(lines)
            digest.update(block)
            batches.append(block)
        if source.read(1) or checksum is not None and digest.hexdigest() != checksum:
            raise RuntimeError(f"{path}: fixture size or SHA-256 mismatch ({digest.hexdigest()})")
    return batches


def partition(rows, size=256):
    return [payload(rows[i:i+size]) for i in range(0, len(rows), size)]


def tool(name, env=None):
    value = os.environ.get(env, "") if env else ""
    result = shutil.which(value or name)
    if result is None:
        raise RuntimeError(f"missing comparator {value or name}")
    return result


def victoria(work):
    return Bog(tool("victoria-logs-1.55.0"), work, name="victoria")


def shell(command, seconds, **kwargs):
    return subprocess.run(command, capture_output=True, timeout=seconds, check=True, **kwargs).stdout


@contextmanager
def running(server, *, kind="bog", ready=4, http=3, term=3, kill=2, memory=None):
    if memory and not Path("/proc/self/status").is_file():
        raise RuntimeError("memory qualification requires Linux /proc")
    server.pending = {}
    server.pending_lock = threading.Lock()
    finished = threading.Event()
    violation = []

    def monitor():
        import socket
        from contextlib import suppress

        while not finished.is_set():
            if memory and server.proc and server.proc.poll() is None:
                with suppress(FileNotFoundError, ProcessLookupError):
                    status = Path(f"/proc/{server.proc.pid}/status").read_text()
                    high = re.search(r"^VmHWM:\s+(\d+) kB", status, re.M)
                    if high and int(high[1]) > memory * 1024:
                        violation.append(int(high[1]))
                        with suppress(ProcessLookupError):
                            server.proc.kill()
            with server.pending_lock:
                for client, deadline in server.pending.items():
                    if time.monotonic() >= deadline and client.active_socket:
                        with suppress(OSError):
                            client.active_socket.shutdown(socket.SHUT_RDWR)
            finished.wait(0.003)

    watch = threading.Thread(target=monitor, daemon=True)
    watch.start()
    try:
        if kind == "bog":
            server.start(timeout=ready, request_timeout=http, probe_path="/ready")
        else:
            if kind == "vl":
                command = [server.binary, f"-storageDataPath={server.data_dir}",
                           f"-httpListenAddr=127.0.0.1:{server.port}", "-retentionPeriod=3650d"]
                probe = VL_COUNT
            else:
                command, probe = server.command, "/ping"
            before = time.monotonic() + ready
            with server.log_path.open("wb") as log:
                server.proc = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
            diagnostic = "no 200 response"
            status = None
            while time.monotonic() < before:
                if server.proc.poll() is not None:
                    diagnostic = f"exit {server.proc.returncode} ({server.log_tail()})"
                    break
                try:
                    with Client(server, http) as client:
                        status, _, _, _ = client.exchange("GET", probe, before)
                    if status == 200:
                        break
                except Exception as exc:
                    diagnostic = str(exc)
                time.sleep(0.02)
            else:
                status = None
            expect(server.proc.poll() is None and status == 200, f"{kind} startup within {ready}s", diagnostic)
        yield
    finally:
        try:
            server.stop(timeout=term)
        finally:
            try:
                server.kill(timeout=kill)
            finally:
                finished.set()
                watch.join()
                if violation:
                    expect(False, f"candidate VmHWM at most {memory} MiB", f"{violation[0]} KiB")


def intake(server, batches, writers, deadline, *, kind="bog", http=3, maximum=5, on_ack=None):
    if kind != "ch":
        return http_intake(server, batches, writers, deadline, http=http, intake=maximum,
                           peer=kind == "vl", on_ack=on_ack)

    def send(writer, start, cancelled):
        end = min(deadline, start / NS + maximum)
        with Client(server, http) as client:
            last = 0
            for b in range(writer, len(batches), writers):
                if cancelled.is_set():
                    break
                last = accepted(client, server.insert, batches[b], end, 200)
            return last

    return run_writers(writers, maximum, deadline, send)


def count(server, kind, expected, deadline, http=3):
    with Client(server, http) as client:
        if kind == "ch":
            status, body, _, _ = client.exchange("GET", ch_query("SELECT count() FROM logs"), deadline)
            expect((status, body) == (200, f"{expected}\n".encode()), f"ClickHouse count={expected}",
                   f"HTTP {status}, body {body[:120]!r}")
        else:
            wait_count(client, VL_COUNT if kind == "vl" else "/checkpointz", expected, deadline)


def stored_at(server, ack, seconds):
    time.sleep(max(0, ack / NS + seconds - time.monotonic()))
    return allocated(server.data_dir)


def stop_processes(processes):
    deadline = time.monotonic() + 3
    for process in processes:
        if process.poll() is None:
            process.terminate()
    for process in processes:
        try:
            process.wait(timeout=max(0, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            pass
    stuck = [process for process in processes if process.poll() is None]
    for process in stuck:
        process.kill()
    deadline = time.monotonic() + 2
    for process in stuck:
        try:
            process.wait(timeout=max(0, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            expect(False, "SQLite workers reaped within 2s of SIGKILL", f"PID {process.pid} still running")
    expect(not stuck, "SQLite workers stopped within 3s of SIGTERM", f"{len(stuck)} needed SIGKILL")


class SQLite:
    def __init__(self, work):
        self.directory = Path(work) / "sqlite"
        self.directory.mkdir()
        self.path = self.directory / "logs.sqlite"
        self.command = [tool("sqlite3"), "-batch", "-bail", str(self.path)]
        self.write = None

    def replay(self, batches, writers, deadline):
        if sqlite3.sqlite_version != "3.40.1":
            raise RuntimeError(f"SQLite Python library must be 3.40.1, found {sqlite3.sqlite_version}")
        statements = [sql_batch(batch, i) for i, batch in enumerate(batches)]
        ready = min(deadline, time.monotonic() + 4)
        init = shell(self.command, remaining(ready, "SQLite startup within 4s"),
                     input=b"SELECT sqlite_version();\nPRAGMA journal_mode=WAL;\n"
                           b"CREATE VIRTUAL TABLE logs USING fts5(ts UNINDEXED,line);\n")
        if init != b"3.40.1\nwal\n":
            raise RuntimeError(f"SQLite CLI 3.40.1 WAL/FTS5 unavailable: {init!r}")
        processes = []
        try:
            with (self.directory / "intake.log").open("wb") as log:
                for _ in range(writers):
                    proc = subprocess.Popen(self.command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log)
                    processes.append(proc)
                    os.set_blocking(proc.stdin.fileno(), False)
                    exchange(proc, b".timeout 5000\nPRAGMA synchronous=FULL;\nSELECT 1;\n", 1, ready)

                def send(w, start, cancelled):
                    end = min(deadline, start / NS + 28)
                    last = 0
                    for i in range(w, len(batches), writers):
                        if cancelled.is_set():
                            break
                        last = exchange(processes[w], statements[i], i, min(end, time.monotonic() + 3
                                                                          if len(batches) != 1000 else end))
                    return last

                start, last = run_writers(writers, 28, deadline, send)
                by = min(deadline, last / NS + 2)
                got = shell(self.command, remaining(by, "SQLite count within 2s of ACK"), input=b"SELECT count(*) FROM logs;\n")
                expect(got == f"{sum(block.count(bytes([10])) for block in batches)}\n".encode()
                       and time.monotonic() <= by, "SQLite final row count within 2s", repr(got))
                return start, last
        finally:
            try:
                stop_processes(processes)
            finally:
                for proc in processes:
                    proc.stdin.close()
                    proc.stdout.close()

    def connect(self):
        con = sqlite3.connect(self.path, timeout=3)
        con.execute("PRAGMA synchronous=FULL")
        return con


def ch_query(sql):
    return "/?" + urlencode({"query": sql})


def clickhouse(work):
    server = Bog(tool("clickhouse", "SLIPWAY_PARAM_BOG84_CLICKHOUSE"), work, name="clickhouse")
    version = shell([server.binary, "local", "--version"], 3).decode().strip()
    if not re.search(r"\b26\.12\.1\.1370\b", version):
        raise RuntimeError(f"ClickHouse 26.12.1.1370 required, got {version}")
    server.data_dir.mkdir()
    path = server.data_dir
    config = path / "config.xml"
    config.write_text(f"""<clickhouse><logger><level>error</level><console>true</console></logger>
<listen_host>127.0.0.1</listen_host><http_port>{server.port}</http_port>
<path>{path}/</path><tmp_path>{path}/tmp/</tmp_path>
<max_server_memory_usage>600000000</max_server_memory_usage><background_pool_size>4</background_pool_size>
<merge_tree><number_of_free_entries_in_pool_to_execute_mutation>2</number_of_free_entries_in_pool_to_execute_mutation>
<number_of_free_entries_in_pool_to_lower_max_size_of_merge>2</number_of_free_entries_in_pool_to_lower_max_size_of_merge>
<number_of_free_entries_in_pool_to_execute_optimize_entire_partition>2</number_of_free_entries_in_pool_to_execute_optimize_entire_partition></merge_tree>
<profiles><default><max_threads>4</max_threads><max_memory_usage>400000000</max_memory_usage></default></profiles>
<users><default><password></password><networks><ip>127.0.0.1</ip></networks><profile>default</profile><quota>default</quota></default></users>
<quotas><default/></quotas></clickhouse>""")
    server.command = [server.binary, "server", "--config-file", str(config)]
    server.insert = ch_query("INSERT INTO logs (ts,line) FORMAT JSONEachRow") + "&date_time_input_format=best_effort"
    return server


def ch_schema(server, indexed):
    index = ", INDEX ix line TYPE tokenbf_v1(32768,3,0) GRANULARITY 1" if indexed else ""
    sql = ("CREATE TABLE logs (ts DateTime64(6, 'UTC'), id UInt64 DEFAULT rowNumberInAllBlocks(), "
           f"line String CODEC(ZSTD(3)){index}) ENGINE=MergeTree ORDER BY (ts,id)")
    status_is(server.request("POST", ch_query(sql), timeout=3), 200, "ClickHouse create logs")


class Paced:
    """Keep one writer active at 5ms cadence and observe complete receipts."""

    def __init__(self, send, at=86400):
        self.send, self.at = send, at
        self.done = threading.Event()
        self.condition = threading.Condition()
        self.acks = []
        self.error = None

    def __enter__(self):
        self.thread = threading.Thread(target=self.write, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, error_type, *_):
        self.done.set()
        self.thread.join(timeout=4)
        if error_type is None:
            self.check()
            expect(not self.thread.is_alive(), "paced writer to stop", "thread still active")

    def check(self):
        if self.error is not None:
            raise self.error

    def write(self):
        try:
            n = 0
            while not self.done.is_set():
                started = time.monotonic()
                record = row(f"hot-{n}", self.at + n)
                self.send(record)
                with self.condition:
                    self.acks.append((time.monotonic(), record))
                    self.condition.notify_all()
                n += 1
                self.done.wait(max(0, started + 0.005 - time.monotonic()))
        except Exception as exc:
            with self.condition:
                self.error = exc
                self.condition.notify_all()

    def after(self, started, limit):
        with self.condition:
            while not self.acks or self.acks[-1][0] <= started:
                self.check()
                left = limit - time.monotonic()
                expect(left > 0, "hot write to receive an ACK during the held S3 GET", "no timely receipt")
                self.condition.wait(left)
            self.check()


def http_send(server, kind, seconds=3):
    path, status = {"bog": ("/ingest", 204), "vl": (VL_INGEST, 200),
                    "ch": (getattr(server, "insert", ""), 200)}[kind]

    def send(record):
        with Client(server, seconds) as client:
            accepted(client, path, payload([record]), time.monotonic() + seconds, status)

    return send
