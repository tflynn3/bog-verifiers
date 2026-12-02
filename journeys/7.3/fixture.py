"""Raw lines from packed_checkpoint_linux_test.go:132–160 at 986001571e80."""

import hashlib
import json
from datetime import datetime, timedelta, timezone

T = datetime(2026, 1, 2, tzinfo=timezone.utc)
U = 300_000
COUNT = 200_000
BATCH = 1000


def timestamp(ms):
    return (T + timedelta(milliseconds=ms)).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def hash32(i):
    return int.from_bytes(hashlib.sha256(str(i).encode("ascii")).digest()[:4], "big")


def line_at(i, count=COUNT):
    a, b, c = hash32(i), hash32(i + count), hash32(i // 4)
    j, sec = 7919 * (i // 20) % 10000, i // 3000 % 60
    ip = f"10.{a % 16}.{(a >> 8) % 32}.{(a >> 16) % 256}"
    port = 1024 + b % 60000
    if j < 2500:
        action = ("Accepted", "Failed")[a % 2]
        method = ("password", "publickey")[b % 2]
        return (f"Jan  2 00:01:{sec:02d} edge{b % 128} sshd[{i % 32768}]: {action} {method} "
                f"for user{c % 512} from {ip} port {port} ssh2")
    if j < 5000:
        method = ("GET", "POST", "HEAD")[b % 3]
        directory = ("api", "assets", "admin")[c % 3]
        status = (200, 304, 404, 503)[a % 4]
        return (f'{ip} - - [02/Jan/2026:00:01:{sec:02d} +0000] "{method} '
                f'/{directory}/t{c % 256}/obj{c % 8192}?trace={c:08x} HTTP/1.1" {status} {b % 65536}')
    if j < 6250:
        service = ("systemd", "kernel", "cron")[c % 3]
        action = ("Scheduled", "Finished", "Retrying")[a % 3]
        directory = ("run", "cache")[b % 2]
        return (f"Jan  2 00:01:{sec:02d} host{b % 128} {service}: {action} job {c:08x} "
                f"for /var/{directory}/unit{c % 1024}; elapsed={b % 4096}ms")
    action = ("Receiving", "Received", "Deleting")[a % 3]
    return (f"260102 0001{sec:02d} {c % 4096} INFO dfs.DataNode: {action} block blk_-{c} "
            f"src: /{ip}:{port} dest: /10.0.{b % 32}.1:50010")


def row(ms, line):
    return {"ts": timestamp(ms), "line": line}


def seed_rows(start, stop, count=COUNT, markers=None):
    markers = markers or {}
    for i in range(start, stop):
        yield row(i, line_at(i, count) + markers.get(i, ""))


def encode(rows):
    return b"".join((json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n").encode()
                    for record in rows)


def seed_batches(start=0, stop=COUNT, count=COUNT, markers=None):
    for first in range(start, stop, BATCH):
        yield encode(seed_rows(first, min(first + BATCH, stop), count, markers))


def writer_batches():
    return [encode(row(U + 2000 + i, line_at(i)) for i in range(first, first + 100))
            for first in range(0, 100_000, 100)]
