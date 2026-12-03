"""Frozen synthetic workloads for the 8.3 buffered-ingest journeys."""

import json
from datetime import date, timedelta
from hashlib import sha256

SECOND = 1_000_000
DAY = 86400 * SECOND
EPOCH = date(1970, 1, 1)
JAN_2 = (date(2026, 1, 2) - EPOCH).days * DAY
OPS = ("read", "write", "flush")
MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")


def midnight():
    from datetime import datetime, timezone

    return (datetime.now(timezone.utc).date() - EPOCH).days * DAY


def stamp(microseconds):
    days, subday = divmod(microseconds, DAY)
    seconds, fraction = divmod(subday, SECOND)
    hours, seconds = divmod(seconds, 3600)
    minutes, seconds = divmod(seconds, 60)
    return f"{EPOCH + timedelta(days=days)}T{hours:02}:{minutes:02}:{seconds:02}.{fraction:06}Z"


def row_bytes(ts, line):
    return (json.dumps({"ts": ts, "line": line}, ensure_ascii=False, separators=(",", ":")) + "\n").encode()


class Synthetic:
    def __init__(self, epoch, *, paced=False):
        self.epoch = epoch
        self.paced = paced
        self.days = [EPOCH + timedelta(days=epoch // DAY + offset) for offset in (-1, 0)]
        self.prefixes = [f"{day}T00:00:" for day in self.days]
        self.syslog_dates = [f"{MONTHS[day.month - 1]} {day.day:2}" for day in self.days]
        self.clf_dates = [f"{day.day:02}/{MONTHS[day.month - 1]}/{day.year}" for day in self.days]

    def day(self, i):
        if self.paced:
            return int(i >= 32_000 and (i - 32_000) // 256 % 32 == 31)
        return int(i // 1000 % 32 == 31)

    def instant(self, i):
        return self.epoch + i - (1 - self.day(i)) * DAY

    def row(self, i, day):
        digest = sha256(str(i).encode()).digest()
        h = digest.hex()
        second, fraction = divmod(i, SECOND)
        ts = f"{self.prefixes[day]}{second:02}.{fraction:06}Z"
        writer = i % 32 if self.paced else i // 1000 % 32
        kind = (0 if i % 2 == 0 else 3) if self.paced else i % 4
        if kind == 3:
            return ts, f"service=svc{writer} op={OPS[i % 3]} duration_us={i % 7139} request_id={h[:24]}"
        peer = "%d.%d.%d.%d" % tuple(digest[:4])
        if kind == 0:
            pid = 1000 + (i % 32768 if self.paced else writer)
            line = (f"{self.syslog_dates[day]} 00:00:{second:02} svc{writer} sshd[{pid}]: "
                    f"Accepted password for u{h[:12]} from {peer} port 2222 ssh2")
        elif kind == 1:
            line = (f'{peer} - - [{self.clf_dates[day]}:00:00:{second:02} +0000] '
                    f'"GET /api/v{i % 7}/orders/{h[:16]} HTTP/1.1" {200 + i % 5} {100 + i % 32768}')
        else:
            line = f"svc{writer} RX queue={i % 64} peer={peer} dropped={i % 513}"
        return ts, line

    def payload(self, first, count):
        day = self.day(first)
        return b"".join(row_bytes(*self.row(i, day)) for i in range(first, first + count))
