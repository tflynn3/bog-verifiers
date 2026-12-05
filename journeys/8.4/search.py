"""Matched raw-search workloads, including exact postfilters for each peer."""

import json
import re
import subprocess
import time
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlencode

from archive import records, same_rows, status_is
from bench import (Client, Paced, ROWS, SQLite, allocated, ch_query, ch_schema, clickhouse, count,
                   http_send, instant, intake, microstamp, p95, payload, running, shell, tool, victoria)


@dataclass
class Probe:
    start: str
    end: str
    expected: list
    literal: str = ""
    token: str = ""
    window_wire_ts: str = ""


def quoted(value):
    return json.dumps(value, ensure_ascii=False)


def regex_literal(value):
    return re.sub(r"([.\\+*?\[\]^$(){}|])", r"\\\1", value)


def sql_string(value):
    return "'" + value.replace("\\", "\\\\").replace("'", "''") + "'"


def logsql(probe):
    condition = f"_time:[{probe.start},{probe.end})"
    if probe.literal:
        condition += " _msg:~" + quoted(regex_literal(probe.literal))
    return "/select/logsql/query?" + urlencode({"query": condition + " | sort by (_time) | fields _time, _msg"})


def ch_path(probe, indexed):
    column = "logs.ts"
    predicates = [f"{column} >= parseDateTime64BestEffort({sql_string(probe.start)}, 6)",
                  f"{column} < parseDateTime64BestEffort({sql_string(probe.end)}, 6)"]
    if probe.literal:
        if indexed:
            predicates.append(f"hasToken(line, {sql_string(probe.token)})")
        predicates.append(f"position(line, {sql_string(probe.literal)}) > 0")
    return ch_query("SELECT formatDateTime(logs.ts, '%Y-%m-%dT%H:%i:%s.%fZ', 'UTC') AS ts, line "
                    "FROM logs WHERE " + " AND ".join(predicates) + " ORDER BY logs.ts,id FORMAT JSONEachRow")


def bog_path(probe):
    params = {"start": probe.start, "end": probe.end, "limit": 1000}
    if probe.literal:
        params["contains"] = probe.literal
    return "/query?" + urlencode(params)


def http_probe(server, kind, timeout=3, *, indexed=False):
    def search(probe):
        url = {"bog": lambda: bog_path(probe), "vl": lambda: logsql(probe),
               "ch": lambda: ch_path(probe, indexed)}[kind]()
        connector = Client(server, timeout)
        with connector as client:
            code, body, _, elapsed = client.exchange("GET", url, time.monotonic() + timeout)
        status_is((code, {}, body), 200, f"{kind} raw search")
        found = records(body, f"{kind} raw search")
        if kind == "vl":
            found = [{"ts": r.get("_time"), "line": r.get("_msg")} for r in found]
        return found, elapsed / 1e9

    return search


def sqlite_probe(con, timeout=3, *, primed=False):
    # All SQL fixtures use UTC. Padding their fractional seconds to six
    # digits yields comparable text bounds without per-row Python callbacks.
    timestamp = "(substr(ts,1,19) || substr(substr(ts,21,length(ts)-21) || '000000',1,6))"

    def bound(ts):
        return microstamp(instant(ts)).replace(".", "").removesuffix("Z")

    def search(probe):
        sql = "SELECT ts,line FROM logs WHERE "
        params = []
        if primed:
            sql += "logs MATCH ? AND "
            params.append('"' + probe.token.replace('"', '""') + '"')
        if probe.literal:
            sql += "instr(line,?)>0 AND "
            params.append(probe.literal)
        sql += f"{timestamp}>=? AND {timestamp}<?"
        params.extend(map(bound, (probe.start, probe.end)))
        started = time.monotonic()
        con.set_progress_handler(lambda: int(time.monotonic() >= started + timeout), 1000)
        try:
            found = con.execute(sql + f" ORDER BY {timestamp},rowid", params).fetchall()
        except Exception as exc:
            from archive import expect
            expect(False, f"SQLite full query within {timeout}s", repr(exc))
        return [{"ts": ts, "line": line} for ts, line in found], time.monotonic() - started

    return search


def zstd_path(directory, level, batches):
    target = Path(directory) / f"logs-{level}.zst"
    with target.open("wb") as dest:
        with subprocess.Popen([tool("zstd"), f"-{level}", "-q", "-T1", "-c"], stdin=subprocess.PIPE,
                              stdout=dest) as proc:
            for batch in batches:
                proc.stdin.write(batch)
            proc.stdin.close()
            proc.wait(timeout=3)
            if proc.returncode:
                raise RuntimeError(f"zstd-{level} setup exit {proc.returncode}")
    return target


def append_frame(path, level):
    def append(record):
        frame = shell([tool("zstd"), f"-{level}", "-q", "-T1", "-c"], 3, input=payload([record]))
        with path.open("ab") as output:
            output.write(frame)
            output.flush()

    return append


def compressed_probe(path, timeout=3):
    def search(probe):
        # JSON escaping gives rg a necessary byte substring even for multiline originals.
        needle = (json.dumps(probe.literal, ensure_ascii=False)[1:-1] if probe.literal
                  else '"ts":"' + probe.window_wire_ts if probe.window_wire_ts else '"ts":')
        started = time.monotonic()
        result = subprocess.run([tool("rg"), "-azF", "--no-config", "--color=never", "--", needle, str(path)],
                                capture_output=True, timeout=timeout)
        if result.returncode not in (0, 1):
            raise RuntimeError(f"rg failed: {result.stderr[:150]!r}")
        lo, hi = map(instant, (probe.start, probe.end))
        found = [r for r in records(result.stdout, "zstd search")
                 if lo <= instant(r["ts"]) < hi and probe.literal in r["line"]]
        found.sort(key=lambda r: instant(r["ts"]))
        return found, time.monotonic() - started

    return search


def measure(search, families, writer=None, *, minimum=0.025, prime=()):
    timings = {}
    for family, probes in families.items():
        if family in prime:
            for probe in probes:
                found, _ = search(probe)
                same_rows(found, probe.expected, f"{family} warm-up")
        samples = []
        started = time.monotonic()
        while True:
            for probe in probes:
                found, elapsed = search(probe)
                same_rows(found, probe.expected, family)
                samples.append(elapsed)
            if time.monotonic() >= started + minimum:
                break
        if writer is not None:
            from archive import expect
            finished = time.monotonic()
            writer.check()
            concurrent = any(started <= ack <= finished for ack, _ in writer.acks)
            expect(concurrent, f"{family} to overlap a complete write receipt", "no receipt during timing")
        timings[family] = p95(samples)
    return timings


def compare_raw(args, work, batches, families, *, writers=8, indexed=False, at=86400, term=3, kill=2, timeout=3):
    from archive import Bog
    from bench import NS, bundled

    all_counts = sum(block.count(b"\n") for block in batches)
    times, sizes, rates = {}, {}, {}
    for label, executable in (("rc", args.bog), ("baseline", bundled("bog-v8.3.0")), ("vl", None), ("ch", None)):
        kind = "bog" if executable else label
        server = (Bog(executable, work, name=label) if executable else
                  victoria(work) if kind == "vl" else clickhouse(work))
        with running(server, kind=kind, ready=4 if indexed else 3, http=timeout, term=term, kill=kill):
            if kind == "ch":
                ch_schema(server, indexed)
            first, last = intake(server, batches, writers, args.deadline - 5, kind=kind, http=timeout,
                                 maximum=15)
            rates[label] = all_counts * NS / (last - first)
            count(server, kind, all_counts, last / NS + (12 if indexed else 8), http=timeout)
            search = http_probe(server, kind, timeout, indexed=indexed)
            if indexed:
                for family in ("rare", "window"):
                    found, _ = search(families[family][0])
                    same_rows(found, families[family][0].expected, f"{kind} warm query")
                active = families if kind == "bog" else {key: families[key] for key in ("rare", "window", "miss")}
                with Paced(http_send(server, kind, timeout), at=at) as writer:
                    times[label] = measure(search, active, writer, prime=tuple(active))
            else:
                times[label] = measure(search, families, minimum=0, prime=tuple(families))
            sizes[label] = allocated(server.data_dir)

    database = SQLite(work)
    database.replay(batches, writers, args.deadline - 5)

    def sql_send(record):
        with closing(database.connect()) as con, con:
            con.execute("INSERT INTO logs(ts,line) VALUES (?,?)", (record["ts"], record["line"]))

    with closing(database.connect()) as con:
        plain = sqlite_probe(con, timeout)
        if indexed:
            fast = sqlite_probe(con, timeout, primed=True)
            with Paced(sql_send, at=at) as writer:
                times["sqlite"] = measure(plain, {key: families[key][:1] for key in ("rare", "window")}, writer)
                times["sqlite"].update(measure(fast, {key: families[key] for key in ("hit", "miss")},
                                               writer, prime=("hit", "miss")))
        else:
            times["sqlite"] = measure(plain, families, minimum=0, prime=tuple(families))
    sizes["sqlite"] = allocated(database.directory)
    for level in (3, 19):
        path = zstd_path(work, level, batches)
        search = compressed_probe(path, timeout)
        if indexed:
            active = {key: families[key] for key in ("rare", "window", "miss")}
            with Paced(append_frame(path, level), at=at) as writer:
                times[f"zstd{level}"] = measure(search, active, writer, prime=("rare",))
        else:
            times[f"zstd{level}"] = measure(search, families, minimum=0)
    return times, sizes, rates
