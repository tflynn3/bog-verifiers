"""Drive independent SQLite CLI connections with one durable batch in flight each."""

import json
import os
import select
import subprocess
import time
from contextlib import ExitStack

from contract import NS, expect, remaining, run_writers


def literal(value):
    if "\0" in value:
        return "CAST(X'" + value.encode().hex() + "' AS TEXT)"
    return "'" + value.replace("'", "''") + "'"


def sql_batch(payload, b):
    rows = [json.loads(line) for line in payload.splitlines()]
    values = ",\n".join(f"({literal(row['ts'])},{literal(row['line'])})" for row in rows)
    return f"BEGIN IMMEDIATE;\nINSERT INTO logs(ts,line) VALUES {values};\nCOMMIT;\nSELECT {b};\n".encode()


def exchange(process, command, expected, deadline):
    action = f"SQLite to return receipt {expected} before the deadline"
    to_write = memoryview(command)
    output = b""
    try:
        while to_write:
            _, ready, _ = select.select([], [process.stdin], [], remaining(deadline, action))
            expect(ready, action, "stdin write timed out")
            to_write = to_write[os.write(process.stdin.fileno(), to_write):]
        while b"\n" not in output:
            ready, _, _ = select.select([process.stdout], [], [], remaining(deadline, action))
            expect(ready, action, "stdout read timed out")
            chunk = os.read(process.stdout.fileno(), 256)
            expect(chunk, action, f"stdout closed, process status {process.poll()}")
            output += chunk
    except OSError as exc:
        expect(False, action, repr(exc))
    receipt = time.monotonic_ns()
    expect(output == f"{expected}\n".encode() and receipt <= int(deadline * NS), action, repr(output[:120]))
    return receipt


def stop_all(processes):
    for process in processes:
        if process.poll() is None:
            process.terminate()
    by = time.monotonic() + 4
    for process in processes:
        try:
            process.wait(timeout=max(0, by - time.monotonic()))
        except subprocess.TimeoutExpired:
            break
    stuck = [process for process in processes if process.poll() is None]
    for process in stuck:
        process.kill()
    by = time.monotonic() + 2
    for process in stuck:
        try:
            process.wait(timeout=max(0, by - time.monotonic()))
        except subprocess.TimeoutExpired:
            expect(False, "SQLite workers to reap within 2s of SIGKILL", f"PID {process.pid} still running")
    expect(not stuck, "SQLite workers to reap within 4s of SIGTERM", f"{len(stuck)} needed SIGKILL")


def sqlite_intake(executable, work, payloads, writers, deadline):
    directory = work / "sqlite"
    directory.mkdir()
    command = [executable, "-batch", "-bail", str(directory / "logs.sqlite")]
    batches = [sql_batch(payload, b) for b, payload in enumerate(payloads)]
    ready_by = min(deadline, time.monotonic() + 5)
    try:
        init = subprocess.run(command, input=b"SELECT sqlite_version();\nPRAGMA journal_mode=WAL;\n"
                              b"CREATE VIRTUAL TABLE logs USING fts5(ts UNINDEXED,line);\n",
                              capture_output=True, timeout=remaining(ready_by, "SQLite to initialize within 5s"))
    except subprocess.TimeoutExpired:
        expect(False, "SQLite to initialize within 5s", "initialization timed out")
    expect(init.returncode == 0 and init.stdout == b"3.40.1\nwal\n", "SQLite 3.40.1 to create an FTS5 table in WAL mode",
           f"exit {init.returncode}, stdout {init.stdout[:100]!r}, stderr {init.stderr[:100]!r}")
    processes = []
    with ExitStack() as cleanup:
        try:
            for w in range(writers):
                log = cleanup.enter_context((directory / f"writer-{w}.log").open("wb"))
                proc = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log)
                processes.append(proc)
                cleanup.callback(proc.stdin.close)
                cleanup.callback(proc.stdout.close)
                os.set_blocking(proc.stdin.fileno(), False)
                exchange(proc, b".timeout 30000\nPRAGMA synchronous=FULL;\nSELECT 1;\n", 1, ready_by)

            def send(w, start, cancelled):
                end = min(deadline, start / NS + 30)
                last = 0
                for b in range(w, len(batches), writers):
                    if cancelled.is_set():
                        break
                    last = exchange(processes[w], batches[b], b, end)
                return last

            return run_writers(writers, 30, deadline, send)
        finally:
            stop_all(processes)
