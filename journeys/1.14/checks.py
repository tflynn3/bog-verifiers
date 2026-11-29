"""Fixture, public API assertions, and process limits for the 1.14 journeys."""

import json
import re
import signal
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

from lib import JourneyFailed, expect, query_difference


TOTAL_SECONDS = 110
REQUEST_SECONDS = 2
PEAK_KIB = 262144
EPOCH = datetime(2025, 1, 1, tzinfo=timezone.utc)
HITS = (1024, 12000)
RFC3339 = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"(?:\.(?P<fraction>[0-9]{1,9}))?(?P<zone>Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])",
    re.IGNORECASE,
)


def timestamp(i):
    return (EPOCH + timedelta(milliseconds=i)).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def row(i, *, euro):
    prefixes = (
        f"app WARN checkout req={i}",
        f"access 192.0.2.{1 + i % 254} GET /orders/{i} 502",
        f"kernel INFO block={i} io_retry",
    )
    prefix = prefixes[i % 3]
    if i in HITS:
        prefix += " code=OOM cost=€" if euro else " code=OOM"
    elif i in (1025, 11999):
        prefix += " code=oom"
    line = bytearray(prefix.encode("utf-8"))
    j = 0
    while len(line) < 980:
        line.extend(f" hop={j} peer=10.0.{(i + j) % 31}.{1 + (i + 7 * j) % 254}".encode("ascii"))
        j += 1
    return {"ts": timestamp(i), "line": line[:980].decode("utf-8")}


def time_left(deadline, expected):
    remaining = deadline - time.monotonic()
    expect(remaining > 0, expected, "deadline expired")
    return remaining


def check_peak(proc):
    path = Path(f"/proc/{proc.pid}/status")
    try:
        for line in path.read_text().splitlines():
            if line.startswith("VmHWM:"):
                amount, unit = line.split()[1:]
                if unit != "kB":
                    raise RuntimeError(f"unexpected VmHWM unit {unit!r}")
                expect(int(amount) <= PEAK_KIB, f"Bog VmHWM <= {PEAK_KIB} KiB", f"{amount} KiB")
                return
    except FileNotFoundError:
        pass
    code = proc.poll()
    expect(code is None, "Bog to stay running while measuring VmHWM", f"exit {code}")
    raise RuntimeError(f"missing VmHWM in {path}")


@contextmanager
def watch_peak(bog):
    done = threading.Event()
    failures = []

    def monitor():
        try:
            while not done.is_set():
                check_peak(bog.proc)
                done.wait(0.02)
        except Exception as exc:
            failures.append(exc)
            try:
                bog.kill(timeout=2)
            except JourneyFailed as cleanup_error:
                failures[0] = JourneyFailed(f"{exc} ({cleanup_error})")

    watcher = threading.Thread(target=monitor)
    watcher.start()
    try:
        yield
    finally:
        done.set()
        watcher.join()
        if failures:
            raise failures[0]
    check_peak(bog.proc)


@contextmanager
def serving(args, bog, *, restart=False, crash=False):
    previous = bog.proc
    work_deadline = args.deadline - 6  # Reserve 4s for SIGTERM and 2s for failure cleanup.
    try:
        startup = time_left(work_deadline, "journey to have time for startup and cleanup")
        bog.start(timeout=min(12, startup), request_timeout=REQUEST_SECONDS, create_data_dir=not restart)
        with watch_peak(bog):
            yield work_deadline
        time_left(work_deadline, "journey to finish work within the 110s cap including cleanup")
        if crash:
            code = bog.kill(timeout=2)
            expect(code == -signal.SIGKILL, "Bog to be killed and reaped within 2s of SIGKILL",
                   f"exit {bog.proc.returncode}")
        else:
            code = bog.stop(timeout=4)
            expect(code == 0, "Bog to exit 0 and be reaped within 4s of SIGTERM", f"exit {bog.proc.returncode}")
    except BaseException:
        if bog.proc is not None and bog.proc is not previous:
            bog.kill(timeout=max(0, min(2, args.deadline - time.monotonic())))
        raise


def ingest(bog, count, batch_size, seconds, work_deadline, *, euro=False):
    deadline = min(work_deadline, time.monotonic() + seconds)
    for first in range(0, count, batch_size):
        stop = first + batch_size
        records = [
            (json.dumps(row(i, euro=euro), ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
            for i in range(first, stop)
        ]
        if any(len(record) != 1024 for record in records):
            raise RuntimeError(f"incorrect fixture record size in rows {first} through {stop - 1}")
        expected = f"POST /ingest for rows {first} through {stop - 1} to return HTTP 204 within the {seconds}s ingest window"
        status, _, body = bog.request(
            "POST", "/ingest", b"".join(records), {"Content-Type": "application/x-ndjson"},
            timeout=min(REQUEST_SECONDS, time_left(deadline, expected)),
        )
        expect(status == 204, expected, f"HTTP {status} with body {body[:120]!r}")
        time_left(deadline, expected)


def checkpoint(bog, work_deadline, *, minimum=None, poll_seconds=None):
    deadline = min(work_deadline, time.monotonic() + poll_seconds) if poll_seconds is not None else work_deadline
    rows_rule = "rows=0" if minimum is None else f"rows >= {minimum}"
    expected = f"GET /checkpointz to return HTTP 200 with {rows_rule}"
    if poll_seconds is not None:
        expected += f" within {poll_seconds}s after ingest"
    observed = "no response before the deadline"
    while (remaining := deadline - time.monotonic()) > 0:
        status, _, body = bog.request("GET", "/checkpointz", timeout=min(REQUEST_SECONDS, remaining))
        try:
            value = json.loads(body) if status == 200 else None
        except (ValueError, RecursionError):
            value = None
        count = value.get("rows") if isinstance(value, dict) else None
        if type(count) is int and (count == 0 if minimum is None else count >= minimum):
            time_left(deadline, expected)
            return
        observed = f"HTTP {status} with body {body[:120]!r}"
        if poll_seconds is None:
            break
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))
    expect(False, expected, observed)


def same_instant(actual, wanted):
    if not isinstance(actual, str) or (match := RFC3339.fullmatch(actual)) is None:
        return False
    fraction = match["fraction"] or ""
    # Fixture instants use milliseconds. Preserve precision beyond datetime's microseconds.
    if fraction[6:].strip("0"):
        return False
    zone = match["zone"].upper().replace("Z", "+00:00")
    normalized = f"{actual[:19].upper()}.{fraction[:6].ljust(6, '0')}{zone}"
    try:
        return datetime.fromisoformat(normalized) == datetime.fromisoformat(
            wanted.replace("Z", "+00:00"))
    except (ValueError, OverflowError):
        return False


def expect_query(result, phase, rows, *, has_cursor=False):
    status, headers, body = result
    expect(status == 200, f"{phase} to return HTTP 200", f"HTTP {status} with body {body[:120]!r}")
    cursors = [value for name, value in headers if name.lower() == "bog-next-cursor"]
    if has_cursor:
        expect(len(cursors) == 1 and cursors[0].strip(), f"{phase} to include one nonempty Bog-Next-Cursor",
               repr(cursors)[:120])
    else:
        expect(not cursors, f"{phase} to omit Bog-Next-Cursor", repr(cursors)[:120])
    if not rows:
        expect(body == b"", f"{phase} to return an empty body", f"{len(body)} bytes")
        return

    try:
        actual = [json.loads(line.decode("utf-8")) for line in body.splitlines()]
    except (ValueError, RecursionError) as exc:
        expect(False, f"{phase} to return UTF-8 NDJSON records", repr(exc))
    expect(len(actual) == len(rows), f"{phase} to return {len(rows)} rows", f"{len(actual)} rows")
    for index, (got, wanted) in enumerate(zip(actual, rows), 1):
        expected = f"{phase} row {index} to preserve its timestamp instant and raw line bytes"
        expect(isinstance(got, dict), expected, repr(got)[:120])
        expect(same_instant(got.get("ts"), wanted["ts"]), expected, f"timestamp {got.get('ts')!r}"[:120])
        line = got.get("line")
        if not isinstance(line, str) or line.encode("utf-8", errors="surrogatepass") != wanted["line"].encode("utf-8"):
            expect(False, expected, query_difference(wanted, {"ts": wanted["ts"], "line": line}))
    if has_cursor:
        return cursors[0].strip()


def queries(bog, end, work_deadline, phase, *, euro=False):
    hits = [row(i, euro=euro) for i in HITS]

    def search(label, literal, rows, limit=10, **params):
        label = f"{phase} {label} for {literal!r}"
        expected = f"{label} to finish within the journey deadline"
        result = bog.query_response(
            timestamp(0), timestamp(end), contains=literal, limit=limit,
            timeout=min(REQUEST_SECONDS, time_left(work_deadline, expected)), raw_headers=True, **params,
        )
        time_left(work_deadline, expected)
        return expect_query(result, label, rows, has_cursor="page" in params)

    search("ordinary query", "OOM", hits)
    if euro:
        search("ordinary query", "€", hits)
    search("ordinary query", "EIO", [])
    cursor = search("first page", "OOM", hits[:1], limit=1, page=1)
    search("continuation", "OOM", hits[1:], limit=1, cursor=cursor)
