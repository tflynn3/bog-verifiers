"""Generate the frozen 200,000-row image fixture."""

import hashlib
import sys

from common import encode_rows, timestamp

COUNT = 200_000
SIZE = 29_681_889
FILENAME = "bog-7.1-history.ndjson"


def h(n):
    return int.from_bytes(hashlib.sha256(str(n).encode("ascii")).digest()[:4], "big")


def fixture_row(i):
    a, b, c = h(i), h(i + COUNT), h(i // 4)
    j = 7919 * (i // 20) % 10000
    second = f"{i // 3000 % 60:02d}"
    ip = f"10.{a % 16}.{(a >> 8) % 32}.{(a >> 16) % 256}"
    trace = f"{c:08x}"
    port = 1024 + b % 60000
    if j < 2500:
        action = ("Accepted", "Failed")[a % 2]
        method = ("password", "publickey")[b % 2]
        line = (f"Jan 2 00:01:{second} edge{b % 128} sshd[{i % 32768}]: {action} {method} "
                f"for user{c % 512} from {ip} port {port} ssh2")
    elif j < 5000:
        method = ("GET", "POST", "HEAD")[b % 3]
        directory = ("api", "assets", "admin")[c % 3]
        status = (200, 304, 404, 503)[a % 4]
        line = (f'{ip} - - [02/Jan/2026:00:01:{second} +0000] "{method} '
                f'/{directory}/t{c % 256}/obj{c % 8192}?trace={trace} HTTP/1.1" {status} {b % 65536}')
    elif j < 6250:
        service = ("systemd", "kernel", "cron")[c % 3]
        action = ("Scheduled", "Finished", "Retrying")[a % 3]
        directory = ("run", "cache")[b % 2]
        line = (f"Jan 2 00:01:{second} host{b % 128} {service}: {action} job {trace} "
                f"for /var/{directory}/unit{c % 1024}; elapsed={b % 4096}ms")
    else:
        action = ("Receiving", "Received", "Deleting")[a % 3]
        # Include the space after 50010 in the HDFS template to match the frozen byte count.
        line = (f"260102 0001{second} {c % 4096} INFO dfs.DataNode: {action} block blk_-{c} "
                f"src: /{ip}:{port} dest: /10.0.{b % 32}.1:50010 ")
    return {"ts": timestamp(i // 3), "line": line}


def write_fixture(stream):
    size = 0
    for start in range(0, COUNT, 1000):
        size += stream.write(encode_rows(fixture_row(i) for i in range(start, start + 1000)))
    if size != SIZE:
        raise RuntimeError(f"frozen fixture should be {SIZE} bytes, generated {size}")


if __name__ == "__main__":
    write_fixture(sys.stdout.buffer)
