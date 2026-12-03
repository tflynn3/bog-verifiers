"""Deterministic release fixtures, expressed as (milliseconds since T, line)."""

from datetime import datetime, timedelta, timezone
from functools import lru_cache
from hashlib import sha256

EPOCH = datetime(2026, 1, 2, tzinfo=timezone.utc)
COUNT = 160_000
BATCH = 500
LOG_MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun",
              "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")


@lru_cache(maxsize=256)
def second_at(second):
    return EPOCH + timedelta(seconds=second)


def stamp(ms):
    second, fraction = divmod(ms, 1000)
    return f"{second_at(second).isoformat(timespec='seconds')[:-6]}.{fraction:03d}Z"


@lru_cache(maxsize=256)
def clf(second):
    date = second_at(second)
    return f"{date.day:02d}/{LOG_MONTHS[date.month - 1]}/{date:%Y:%H:%M:%S} +0000"


def marker(j):
    return f"upstream timeout [{997 * j}]"


def raw_row(i):
    digest = sha256(str(i).encode()).digest()
    h = digest.hex()[:16]
    a, b, c, d = digest[:4]
    kind = i % 4
    if kind == 0:
        line = (f"level={('WARN', 'INFO')[a % 2]} service=api request_id={h} "
                f"job={i % 1024} elapsed_us={256 * a + b}")
    elif kind == 1:
        line = (f'{a}.{b}.{c}.{d} - - [{clf(i // 1000)}] "{("GET", "POST")[b % 2]} '
                f'/v1/{i % 97}/items/{256 * c + d} HTTP/1.1" {("200", "503")[d % 2]} {256 * a + b}')
    elif kind == 2:
        line = f"kernel: eth{a % 8} {('reset', 'timeout')[b % 2]} peer={b}.{c}.{d}.1 seq={i}"
    else:
        line = (f"dfs.DataNode: {('Receiving', 'Deleting')[a % 2]} block blk_{h} "
                f"from /10.{a}.{b}.{c}:{1024 + d}")
    if 997 <= i <= 997 * 128 and i % 997 == 0:
        line += " " + marker(i // 997)
    return i, line


def request_row(i):
    digest = sha256(str(i).encode()).digest()
    h = digest.hex()[:16]
    a, b, c = digest[:3]
    kind = i % 4
    if kind == 0:
        line = f"service=api request_id={h} action=fetch shard={a} cost_us={256 * b + c}"
    elif kind == 1:
        line = f"service=jobs request_id={h} action=retry queue={a % 64} delay_ms={b}"
    elif kind == 2:
        line = f"kernel: eth{a % 8} timeout peer=10.{a}.{b}.{c} seq={i}"
    else:
        line = f"dfs.DataNode: Received block blk_{i} peer=10.{a}.{b}.{c}"
    return i, line


def event_ip(i):
    a, b, c = sha256(str(i).encode()).digest()[:3]
    return f"10.{a}.{b}.{c}"


def event_row(i):
    a, b, c = sha256(str(i).encode()).digest()[:3]
    if i % 2 == 0:
        line = (f"Jan  2 00:00:00 edge{a} sshd[{i + 1}]: Accepted password for u{i} "
                f"from 10.{a}.{b}.{c} port {1024 + 16 * b + c} ssh2")
    else:
        line = f"service=jobs request_id={i} queue={a} duration_us={256 * b + c}"
    return i, line
