"""Deterministic rows for the 8.0 search, tail and recovery journeys."""

import hashlib
import json
import re
from datetime import datetime, timedelta, timezone
from functools import lru_cache

from lib import expect

EPOCH = datetime(2026, 1, 2, tzinfo=timezone.utc)
EPOCH_SECONDS = int(EPOCH.timestamp())
DAY_MS = 86_400_000
DAY_START = "2026-01-02T00:00:00Z"
DAY_END = "2026-01-03T00:00:00Z"
PROBE = "archiveprobe"
MONTHS = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()
LEVELS = ("info", "warn", "error")
SERVICES = ("web", "auth", "queue")
CODES = (200, 404, 503)
UNITS = ("systemd", "kernel", "cron")
METHODS = ("password", "publickey")
# The traditional syslog day is space-padded, as counted in both O2 corpora.
SYSLOG_DAY = "Jan  2 00:00:00"
RFC3339 = re.compile(r"([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})"
                     r"(?:\.([0-9]{1,9}))?(Z|[+-][0-9]{2}:[0-9]{2})")


@lru_cache(maxsize=32)
def clocks(second):
    value = EPOCH + timedelta(seconds=second)
    month = MONTHS[value.month - 1]
    hms = value.strftime("%H:%M:%S")
    return (value.strftime("%Y-%m-%dT") + hms,
            f"{value.day:02d}/{month}/{value.year:04d}:{hms} +0000",
            f"{month} {value.day:2d} {hms}")


def timestamp(i):
    return f"{clocks(i // 1000)[0]}.{i % 1000:03d}Z"


def timestamp_index(value):
    """Decode an RFC3339 millisecond instant without losing sub-millisecond precision."""
    match = RFC3339.fullmatch(value)
    if match is None:
        raise ValueError("invalid RFC3339 timestamp")
    seconds, fraction, zone = match.groups()
    nanos = int((fraction or "").ljust(9, "0"))
    if nanos % 1_000_000:
        raise ValueError("timestamp has nonzero sub-millisecond precision")
    instant = datetime.fromisoformat(seconds + ("+00:00" if zone == "Z" else zone))
    return (instant - EPOCH) // timedelta(milliseconds=1) + nanos // 1_000_000


def digest(i):
    return hashlib.sha256(str(i).encode()).digest()


def address(a, b, c):
    return f"10.{a}.{b}.{c}"


def mixed_row(i, *, cloud=False):
    key = digest(i)
    a, b, c = key[:3]
    h = key[:8].hex()
    p = 1024 + 256 * b + c
    n = a % 64
    second, ms = divmod(i, 1000)
    clock, apache, syslog = clocks(second)
    ts = f"{clock}.{ms:03d}Z"
    kind = i % 5
    if kind == 0:
        svc = SERVICES[c % 3]
        line = f"{ts} level={LEVELS[b % 3]} svc={svc} trace={h} path=/{svc}/v{n}/{h} ms={p}"
    elif kind == 1:
        svc = SERVICES[c % 3]
        line = f'{address(a, b, c)} - - [{apache}] "GET /{svc}/v{n}/{h} HTTP/1.1" {CODES[a % 3]} {p}'
    elif kind == 2:
        line = f"{syslog} node{n} {UNITS[c % 3]}[{p}]: {LEVELS[b % 3]} unit={SERVICES[c % 3]} job={h}"
    elif kind == 3:
        user = PROBE if i == 3 or (i == 1_000_003 and not cloud) else f"u{h}"
        line = (f"{syslog} edge{n} sshd[{p}]: Accepted {METHODS[b % 2]} for {user} "
                f"from {address(a, b, c)} port 2222 ssh2")
    else:
        command_arg = PROBE if cloud and i == 4 else h
        line = (f'type=USER_CMD msg=audit({EPOCH_SECONDS + second}.{ms:03d}:{i}): uid=0 auid={p} '
                f"msg='cmd=\"stat /srv/{command_arg}\" addr={address(a, b, c)} res=success'")
    return {"ts": ts, "line": line}


def recovery_row(i):
    h = digest(i)[:12].hex()
    return {"ts": timestamp(i), "line": f"service=api request_id={h} worker={i % 101} code={200 + i % 5}"}


def ndjson(rows):
    return "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in rows).encode()


def row_index(row, source):
    try:
        return timestamp_index(row["ts"])
    except (KeyError, TypeError, ValueError) as exc:
        expect(False, f"{source} to return a millisecond RFC3339 timestamp", repr(exc))


def exact_row(got, wanted, source, *, index=None):
    if index is None:
        index = timestamp_index(wanted["ts"])
    expect(row_index(got, source) == index and got.get("line") == wanted["line"],
           f"{source} to return the exact timestamp and original line at {wanted['ts']}",
           repr(got)[:180])


def rollover_row(i):
    if i in (0, 240_000):
        line = f"{SYSLOG_DAY} edge sshd[42]: Accepted password for rollprobe from 192.0.2.8 port 2222 ssh2"
    else:
        key = digest(i)
        a, b, c = key[:3]
        h = key[:8].hex()
        n = c % 32
        kind = i % 4
        if kind == 0:
            line = f"level=warn service=api request_id={h} tenant={a} path=/v{n}/orders/{b} ms={c}"
        elif kind == 1:
            line = (f'{address(a, b, c)} - - [02/Jan/2026:00:00:00 +0000] '
                    f'"POST /devices/{n}/{h} HTTP/1.1" 503 {b}')
        elif kind == 2:
            line = f"{SYSLOG_DAY} host{n} kernel: device {h} rejected block {a} at sector {b}"
        else:
            line = f"level=info service=queue request_id={h} job=/jobs/{n}/{b} took={c}"
    return {"ts": timestamp(i), "line": line}


def audit_row(i):
    key = digest(i)
    a, b, c = key[:3]
    ip = address(a, b, c)
    h = key[:6].hex()
    if i % 2 == 0:
        user = "auditprobe" if i in (0, 164_000) else f"u{h}"
        line = f"{SYSLOG_DAY} host sshd[{a}]: Accepted publickey for {user} from {ip} port 2222 ssh2"
    else:
        arg = "auditprobe" if i in (1, 164_001) else h
        line = (f'type=USER_CMD msg=audit(1767312000.001:{i}): uid=0 auid={a} '
                f"msg='cmd=\"stat /var/lib/{arg}\" addr={ip} res=success'")
    return {"ts": timestamp(i), "line": line}
