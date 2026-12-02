"""Compare broad and selective raw marker queries with VictoriaLogs and zstd/rg."""

import os
import shutil
import signal
import subprocess
import time
from contextlib import closing
from pathlib import Path

from contract import (TOOLS, boot, check_checkpoint, check_rows, connection, decode_rows,
                      exchange, managed, p95, post, raw_reply, remaining, url, wait_checkpoint)
from fixture import BATCH, COUNT, U, encode, line_at, row, seed_rows, timestamp, writer_batches
from lib import Bog, JourneyFailed, expect, run
from writers import Writers

VICTORIA = "victoria-logs-1.55.0"
INSERT = url("/insert/jsonline", _time_field="ts", _msg_field="line")
SELECT = "/select/logsql/query"
ENV = dict(os.environ, PATH=f"{TOOLS}:{os.environ.get('PATH', '')}")


def literal(k):
    return f"rid=W{k:04d}"


def cases(additions, markers):
    for k, live in enumerate(additions):
        s = 5000 * k
        first, second = [row(i, line_at(i) + markers[i]) for i in (s, s + 1000)]
        for window, low, high, hits in (
            ("broad", 0, U + 1000, [first, second, live]),
            ("window", s, s + 1000, [first]),
        ):
            for kind, marker, wanted in (("hit", literal(k), hits), ("miss", literal(k + 40), [])):
                yield (window, kind), timestamp(low), timestamp(high), marker, wanted


def start_victoria(server, deadline):
    end = min(deadline, time.monotonic() + 8)
    server.data_dir.mkdir(mode=0o700)
    with server.log_path.open("wb") as log:
        server.proc = subprocess.Popen(
            [server.binary, f"-storageDataPath={server.data_dir}",
             f"-httpListenAddr=127.0.0.1:{server.port}", "-retentionPeriod=3650d"],
            stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
    observed = "no healthy response"
    while time.monotonic() < end:
        if server.proc.poll() is not None:
            observed = f"exit {server.proc.returncode} ({server.log_tail()})"
            break
        try:
            with closing(connection(server.port)) as conn:
                exchange(conn, end, "GET", "/health")
            return
        except JourneyFailed as exc:
            observed = str(exc).partition("; observed ")[2]
        time.sleep(max(0, min(0.05, end - time.monotonic())))
    expect(False, "VictoriaLogs /health to return HTTP 200 within 8s", observed)


def wait_victoria(conn, deadline):
    end = min(deadline, time.monotonic() + 8)
    action = "VictoriaLogs count() to report 200040 rows within 8s"
    seen = []
    while time.monotonic() < end:
        _, body, _ = exchange(conn, end, "GET", url(SELECT, query="* | stats count() as rows"))
        seen = [item.get("rows") for item in decode_rows(body, action)]
        if len(seen) == 1 and str(seen[0]) == "200040":
            return
        time.sleep(max(0, min(0.05, end - time.monotonic())))
    expect(False, action, f"counts {seen[:4]!r}")


def command(argv, deadline, hard_deadline, action, codes):
    remaining(deadline, action)
    proc = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            env=ENV, start_new_session=True)
    with proc.stdout, proc.stderr:
        try:
            out, err = proc.communicate(timeout=remaining(deadline, action))
            remaining(deadline, action)
        except (subprocess.TimeoutExpired, JourneyFailed):
            for sig, seconds, reserve in ((signal.SIGTERM, 5, 2), (signal.SIGKILL, 2, 0)):
                try:
                    os.killpg(proc.pid, sig)
                except ProcessLookupError:
                    pass
                try:
                    proc.communicate(timeout=max(0, min(seconds, hard_deadline - time.monotonic() - reserve)))
                    break
                except subprocess.TimeoutExpired:
                    continue
            expect(False, action, "command exceeded its deadline")
    if proc.returncode not in codes:
        raise RuntimeError(f"{action}: exit {proc.returncode}, stderr {err[:180]!r}")
    return out


def archive(source, hard_deadline):
    end = min(hard_deadline - 7, time.monotonic() + 25)
    paths = []
    for level in (3, 19):
        destination = source.with_suffix(f".level{level}.zst")
        command([str(TOOLS / "zstd"), "-q", "-T1", f"-{level}", str(source), "-o", str(destination)],
                end, hard_deadline, "both zstd archives to finish within 25s", (0,))
        paths.append(destination)
    return paths


def measure(probes, call):
    for probe in probes:
        call(*probe[1:])
    samples = {}
    for group, *probe in probes:
        samples.setdefault(group, []).append(call(*probe))
    return {group: p95(series) for group, series in samples.items()}


def victoria_results(server, hard_deadline, source, additions, markers, probes):
    deadline = hard_deadline - 7
    with managed(server, hard_deadline):
        start_victoria(server, deadline)
        with source.open("wb") as stream, closing(connection(server.port)) as conn:
            def load(rows):
                post(conn, deadline, encode(rows), INSERT, 200)
                stream.writelines(f"{item['ts']}\t{item['line']}\n".encode() for item in rows)

            for first in range(0, COUNT, BATCH):
                load(list(seed_rows(first, first + BATCH, markers=markers)))
            load(additions)
            wait_victoria(conn, deadline)
        with closing(connection(server.port)) as conn:
            exchange(conn, deadline, "GET", "/health")

            def lookup(start, end, marker, wanted):
                action = f"VictoriaLogs query for {marker} [{start},{end})"
                query = f'_time:[{start},{end}) _msg:~"{marker}"'
                _, body, elapsed = exchange(conn, deadline, "GET", url(SELECT, query=query), reuse=True)
                rows = [{"ts": item.get("_time"), "line": item.get("_msg")} for item in decode_rows(body, action)]
                expect(all(isinstance(item["ts"], str) and isinstance(item["line"], str) for item in rows),
                       f"{action} to return _time and _msg strings", repr(rows[:2])[:180])
                rows.sort(key=lambda item: item["ts"])
                check_rows(rows, wanted, action)
                return elapsed

            return measure(probes, lookup)


def bog_results(bog, hard_deadline, source, bodies, probes):
    deadline = hard_deadline - 7
    with managed(bog, hard_deadline):
        boot(bog, deadline)
        with source.open("rb") as stream, closing(connection(bog.port)) as intake, \
                closing(connection(bog.port)) as reader:
            def read_rows(count):
                for _ in range(count):
                    ts, line = stream.readline().decode().removesuffix("\n").split("\t", 1)
                    yield {"ts": ts, "line": line}

            for _ in range(COUNT // BATCH):
                post(intake, deadline, encode(read_rows(BATCH)))
            wait_checkpoint(intake, deadline, COUNT)
            post(intake, deadline, encode(read_rows(40)))
            exchange(reader, deadline, "GET", "/healthz")
            with Writers(bog.port, bodies, 2, deadline) as writers:
                def lookup(start, end, marker, wanted):
                    path = url("/query", start=start, end=end, contains=marker, limit=4)
                    _, data, elapsed = exchange(reader, deadline, "GET", path, writers=writers, reuse=True)
                    raw_reply(data, wanted, f"RC query for {marker} [{start},{end})")
                    return elapsed

                results = measure(probes, lookup)
                check_checkpoint(intake, deadline, COUNT)
    return results


def rg_results(path, hard_deadline, probes):
    deadline = hard_deadline - 7

    def lookup(start, end, marker, wanted):
        action = f"{path.name} rg for {marker} [{start},{end})"
        end_by = min(deadline, time.monotonic() + 4)
        dispatch = time.perf_counter_ns()
        output = command([str(TOOLS / "rg"), "--no-config", "-z", "-F", "--no-filename",
                          "--color=never", "--", marker, str(path)],
                         end_by, hard_deadline, f"{action} to complete within 4s", (0, 1))
        # The archive and bounds both use fixed-width UTC milliseconds.
        matches = []
        for entry in output.decode().splitlines():
            ts, line = entry.split("\t", 1)
            if start <= ts < end:
                matches.append({"ts": ts, "line": line})
        matches.sort(key=lambda item: item["ts"])
        elapsed = time.perf_counter_ns() - dispatch
        remaining(end_by, f"{action} and timestamp filtering to finish within 4s")
        check_rows(matches, wanted, action)
        return elapsed

    return measure(probes, lookup)


def journey(args, bog: Bog):
    victoria = shutil.which(VICTORIA)
    if not victoria or any(not os.access(TOOLS / tool, os.X_OK) for tool in ("zstd", "rg")):
        raise RuntimeError("missing bundled VictoriaLogs 1.55.0, zstd 1.5.7 or rg 14.1.1")
    additions = [row(U + k, "dispatch " + literal(k)) for k in range(40)]
    markers = {5000 * k + delta: " " + literal(k) for k in range(40) for delta in (0, 1000)}
    probes = list(cases(additions, markers))
    source = Path(args.workdir) / "rows.log"
    server = Bog(victoria, args.workdir, name="victoria")
    vl = victoria_results(server, args.deadline, source, additions, markers, probes)
    paths = archive(source, args.deadline)
    rc = bog_results(bog, args.deadline, source, writer_batches(), probes)
    peers = {"VictoriaLogs": vl}
    for level, path in zip((3, 19), paths):
        peers[f"rg zstd -{level}"] = rg_results(path, args.deadline, probes)
    for group, elapsed in rc.items():
        window, kind = group
        cap = 1 if window == "broad" else 5
        times = {name: peer[group] for name, peer in peers.items()}
        observed = ", ".join(f"{name} {sample / 1e6:.3f}ms" for name, sample in times.items())
        expect(elapsed < cap * 1_000_000 and elapsed < min(times.values()),
               f"RC {window} {kind} p95 below {cap}ms and faster than each peer",
               f"RC {elapsed / 1e6:.3f}ms, {observed}")


if __name__ == "__main__":
    run(journey, timeout=115, cleanup=False)
