"""Frozen 7.5 row fixtures and preformatted batch bodies."""

import hashlib
import json
import mmap
import re
import struct
from array import array
from datetime import datetime, timezone
from tempfile import TemporaryFile

from lib import expect

BATCH = 1000
EPOCH = datetime(2026, 1, 2, tzinfo=timezone.utc)
TIMESTAMP = re.compile(r"(\d{4}-\d\d-\d\d[Tt]\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?([Zz]|[+-]\d\d:\d\d)", re.ASCII)
UNPACK = struct.Struct(">IIII").unpack_from


def clock(i):
    return f"00:{i // 60000:02d}:{i // 1000 % 60:02d}"


def timestamp(i):
    fraction = f"{i % 1000:03d}".rstrip("0")
    return f"2026-01-02T{clock(i)}{'.' + fraction if fraction else ''}Z"


def key(b, c):
    return f"{b:08x}{c:08x}"


def mixed_fields(i):
    return UNPACK(hashlib.sha256(f"7.5/{i}".encode()).digest())


def mixed_line(i):
    a, b, c, d = mixed_fields(i)
    ip = f"{a >> 24}.{a >> 16 & 255}.{a >> 8 & 255}.{a & 255}"
    k, u = key(b, c), b % 65536
    kind = i % 4
    if kind == 0:
        auth = "Failed" if d % 2 else "Accepted"
        return f"Jan 2 {clock(i)} edge sshd[{u}]: {auth} password for u{k} from {ip} port 2222 ssh2"
    if kind == 1:
        return f'{ip} - - [02/Jan/2026:{clock(i)} +0000] "GET /api/{u}/{k} HTTP/1.1" 200 {d}'
    if kind == 2:
        return f"systemd[{u}]: unit=svc-{k} state=ready elapsed_ms={d} peer={ip}"
    return f"dfs.DataNode: received blk_-{d} from /{ip}:50010 pool={k} seq={u}"


def digest(i):
    return hashlib.sha256(str(i).encode()).hexdigest()


def recovery_line(i):
    h = digest(i)
    if i % 2 == 0:
        return f"Jan 2 00:00:00 ssh sshd[244]: Accepted password for u{h[:16]} from 192.0.2.23 port 2222 ssh2"
    return f"systemd[244]: unit=svc-{h[:16]} trace={h[16:48]} elapsed_ms={i % 901}"


class Fixture:
    def __init__(self, workdir, count, line_for, stack, *, sqlite=False):
        self.offsets = array("I", [0])
        data = stack.enter_context(TemporaryFile(dir=workdir))
        self.sql = [] if sqlite else None
        for first in range(0, count, BATCH):
            batch = bytearray()
            sql = ["BEGIN IMMEDIATE;"] if sqlite else None
            position = self.offsets[-1]
            for i in range(first, first + BATCH):
                line = line_for(i)
                batch.extend(f'{{"ts":"{timestamp(i)}","line":{json.dumps(line)}}}\n'.encode())
                self.offsets.append(position + len(batch))
                if sqlite:
                    escaped = line.replace("'", "''")
                    sql.append(f"INSERT INTO logs VALUES({i},'{escaped}');")
            data.write(batch)
            if sqlite:
                self.sql.append(("\n".join(sql + ["COMMIT;", ""])).encode())
        data.flush()
        self.data = stack.enter_context(mmap.mmap(data.fileno(), 0, access=mmap.ACCESS_READ))

    def batch(self, first):
        return self.data[self.offsets[first]:self.offsets[first + BATCH]]

    def row(self, i):
        return self.data[self.offsets[i]:self.offsets[i + 1] - 1]

    def match(self, raw, start, end, route):
        # Most records have the same wire encoding as the fixture. Fall back
        # to value comparison for other valid JSON and RFC3339 encodings.
        if raw.startswith(b'{"ts":"2026-01-02T00:') and raw[23:24] == b":":
            try:
                i = (int(raw[21:23]) * 60 + int(raw[24:26])) * 1000
                if raw[26:27] == b".":
                    fraction = raw[27:raw.index(b"Z", 27, 37)]
                    i += int(fraction.ljust(3, b"0"))
                if start <= i < end and raw == self.row(i):
                    return i
            except ValueError:
                pass
        wanted = f"{route} to return exact fixture rows in [{start}, {end})"
        try:
            record = json.loads(raw)
            match = TIMESTAMP.fullmatch(record["ts"])
            if match is None:
                raise ValueError("invalid RFC3339 timestamp")
            seconds, fraction, zone = match.groups()
            whole = datetime.fromisoformat(seconds.upper() + ("+00:00" if zone.upper() == "Z" else zone))
            ns = int((fraction or "").ljust(9, "0"))
            i = (whole - EPOCH) // datetime.resolution // 1000 + ns // 1_000_000
        except (ValueError, KeyError, TypeError, RecursionError) as exc:
            expect(False, wanted, f"{raw[:160]!r} ({exc!r})")
        expect(start <= i < end and ns % 1_000_000 == 0, wanted, f"timestamp {record['ts']!r}")
        expect(record.get("line") == json.loads(self.row(i))["line"], wanted,
               f"row {i} with line {repr(record.get('line'))[:160]}")
        return i
