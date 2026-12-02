"""Compare durable ingest with SQLite 3.40.1 and case-sensitive FTS5."""

import json
import os
import select
import subprocess
import time
from contextlib import ExitStack, closing
from pathlib import Path
from threading import Event

from contract import (SEED, WRITERS, Client, Threads, bundled, cadence, ingest, linux, managed,
                      probe_fixture, raw_probe, remaining, seed, wait_checkpoint, write_phase, writers)
from fixture import BATCH, Fixture, mixed_line
from lib import Bog, expect, run

END = 400_000
MARK = b"7.5-durable-ack"


class SQLite:
    def __init__(self, binary, db, stack, deadline):
        self.proc = subprocess.Popen(["stdbuf", "-oL", str(binary), "-batch", "-bail", str(db)],
                                     stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0,
                                     stderr=subprocess.DEVNULL)
        stack.callback(self.close)
        self.input = self.proc.stdin.fileno()
        self.output = self.proc.stdout.fileno()
        self.buffer = bytearray()
        os.set_blocking(self.input, False)
        os.set_blocking(self.output, False)
        settings, _ = self.exchange(
            b".bail on\n.timeout 30000\n.mode list\nPRAGMA journal_mode=WAL;\n"
            b"PRAGMA synchronous=FULL;\nPRAGMA synchronous;\n", deadline)
        expect(settings == [b"wal", b"2"], "each SQLite session to use WAL and synchronous=FULL",
               repr(settings))

    def close(self):
        try:
            if self.proc.stdin and not self.proc.stdin.closed:
                try:
                    os.write(self.input, b".quit\n")
                except OSError:
                    pass
                self.proc.stdin.close()
        except OSError:
            pass
        try:
            self.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass
        finally:
            if self.proc.poll() is None:
                self.proc.kill()
                self.proc.wait(timeout=2)
            try:
                self.proc.stdout.close()
            except OSError:
                pass

    def exchange(self, command, deadline):
        action = "SQLite to finish the batch and print its acknowledgment before the deadline"
        pending = memoryview(command + b".print " + MARK + b"\n")
        try:
            while pending:
                _, writable, _ = select.select([], [self.input], [], remaining(deadline, action))
                expect(writable, action, "SQLite stdin remained blocked")
                pending = pending[os.write(self.input, pending):]
            lines = []
            while True:
                while (newline := self.buffer.find(b"\n")) >= 0:
                    line = bytes(self.buffer[:newline])
                    del self.buffer[:newline + 1]
                    if line == MARK:
                        finished = time.monotonic()
                        expect(finished <= deadline, action, "late acknowledgment")
                        return lines, finished
                    lines.append(line)
                readable, _, _ = select.select([self.output], [], [], remaining(deadline, action))
                expect(readable, action, "no SQLite acknowledgment")
                data = os.read(self.output, 65536)
                expect(data, action, f"SQLite stdout closed with process status {self.proc.poll()}")
                self.buffer.extend(data)
        except OSError as exc:
            expect(False, action, repr(exc))


def sqlite_probe(client, fixture, n, deadline):
    i, literal = probe_fixture(n)
    sql = f"""SELECT ts, hex(line) FROM logs WHERE logs MATCH '"{literal}"'
              AND ts >= 0 AND ts < 1000 ORDER BY ts;\n"""
    observed, _ = client.exchange(sql.encode(), deadline)
    expected = [] if i is None else [f"{i}|{json.loads(fixture.row(i))['line'].encode().hex().upper()}".encode()]
    expect(observed == expected, "SQLite FTS5 literal probe to return exactly the expected hit or miss",
           f"literal {literal!r}, {len(observed)} rows, first row {observed[:1]!r}")


def timed(group, clients, send, probe, deadline):
    done = Event()
    started = time.monotonic() + 0.025
    stop = min(deadline, started + 25)
    lookup = group.start(cadence, group, done, started, lambda n: probe(n, stop))
    acks, traffic = write_phase(group, clients, send, SEED, END, started, stop, done=done)
    group.join(stop, "200000 timed rows to receive durable acknowledgments within 25s", traffic)
    finished = max(acks.values())
    group.join(stop, "concurrent literal search probes to finish within 25s", [lookup])
    return finished - started


def measure_bog(bog, fixture, deadline):
    with managed(bog), ExitStack() as stack:
        bog.start(timeout=min(5, remaining(deadline, "Bog to start")))
        clients = writers(bog, stack)
        lookup = stack.enter_context(closing(Client(bog.port)))
        group = Threads()
        stack.callback(group.cancel.set)
        seed_by = min(deadline, time.monotonic() + 12)
        send = ingest(fixture)
        seed(group, clients, send, seed_by)
        wait_checkpoint(lookup, seed_by, SEED)
        return timed(group, clients, send, lambda n, stop: raw_probe(lookup, fixture, n, stop), deadline)


def measure_sqlite(binary, workdir, fixture, deadline):
    with ExitStack() as stack:
        directory = Path(workdir) / "sqlite"
        directory.mkdir()
        db = directory / "logs.db"
        setup_by = min(deadline, time.monotonic() + 5)
        lookup = SQLite(binary, db, stack, setup_by)
        schema = b"CREATE VIRTUAL TABLE logs USING fts5(ts UNINDEXED,line,tokenize='trigram case_sensitive 1');\n"
        output, _ = lookup.exchange(schema + b"SELECT sqlite_version();\n", setup_by)
        if output != [b"3.40.1"]:
            raise RuntimeError(f"expected bundled SQLite 3.40.1, got {output!r}")
        clients = [SQLite(binary, db, stack, setup_by) for _ in range(WRITERS)]
        group = Threads()
        stack.callback(group.cancel.set)

        def send(client, first, stop):
            output, finished = client.exchange(fixture.sql[first // BATCH], stop)
            expect(not output, "SQLite to acknowledge a successful commit", repr(output[:1]))
            return finished

        seed(group, clients, send, min(deadline, time.monotonic() + 12))
        return timed(group, clients, send, lambda n, stop: sqlite_probe(lookup, fixture, n, stop), deadline)


def journey(args, bog: Bog):
    linux()
    binary = bundled("sqlite3-7.5")
    with ExitStack() as stack:
        fixture = Fixture(args.workdir, END, mixed_line, stack, sqlite=True)
        deadline = args.deadline - 6
        bog_seconds = measure_bog(bog, fixture, deadline)
        sqlite_seconds = measure_sqlite(binary, args.workdir, fixture, deadline)
        expect(bog_seconds < sqlite_seconds, "Bog to durably ingest the timed slice sooner than SQLite",
               f"Bog {bog_seconds:.3f}s, SQLite {sqlite_seconds:.3f}s")


if __name__ == "__main__":
    run(journey, timeout=110, cleanup=False)
