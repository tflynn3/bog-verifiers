"""Build the pinned, regular-file zstd comparators for 8.1 O1/J1."""

import hashlib
import subprocess
import sys
from pathlib import Path

SEED = 2_000_000
TOTAL = 2_010_000
PREFIXES = {
    2_002_000: 210_046_785,
    2_004_000: 210_256_268,
    2_006_000: 210_466_001,
    2_008_000: 210_675_362,
    2_010_000: 210_884_720,
}


def hash32(i):
    return int.from_bytes(hashlib.sha256(f"bog-8.1:{i}".encode()).digest()[:4], "big")


def lines():
    system = 0
    for i in range(TOTAL):
        a, b, c = hash32(i), hash32(i + TOTAL), hash32(i // 4)
        j, sec = 7919 * (i // 20) % 10000, i // 3000 % 60
        ip = f"10.{a % 16}.{(a >> 8) % 32}.{(a >> 16) % 256}"
        if j < 2500:
            action = ("Accepted", "Failed")[a % 2]
            method = ("password", "publickey")[b % 2]
            line = (f"Jan  2 00:01:{sec:02d} edge{b % 128} sshd[{i % 32768}]: {action} {method}"
                    f" for user{c % 512} from {ip} port {1024 + b % 60000} ssh2")
        elif j < 5000:
            method = ("GET", "POST", "HEAD")[b % 3]
            area = ("api", "assets", "admin")[c % 3]
            code = (200, 304, 404, 503)[a % 4]
            line = (f'{ip} - - [02/Jan/2026:00:01:{sec:02d} +0000] '
                    f'"{method} /{area}/t{c % 256}/obj{c % 8192}?trace={c:08x} HTTP/1.1" {code} {b % 65536}')
        elif j < 6250:
            service = ("systemd", "kernel", "cron")[c % 3]
            action = ("Scheduled", "Finished", "Retrying")[a % 3]
            area = ("run", "cache")[b % 2]
            line = (f"Jan  2 00:01:{sec:02d} host{b % 128} {service}: {action} job {c:08x}"
                    f" for /var/{area}/unit{c % 1024}; elapsed={b % 4096}ms")
            system += 1
            if system % 997 == 0:
                line += " odd=Å\t0X00ff "
        else:
            action = ("Receiving", "Received", "Deleting")[a % 3]
            line = (f"260102 0001{sec:02d} {c % 4096} INFO dfs.DataNode: {action} block blk_-{c}"
                    f" src: /{ip}:{1024 + b % 60000} dest: /10.0.{b % 32}.1:50010")
        yield (line + "\n").encode("utf-8")


def archive(directory, count):
    return directory / f"bog-8.1-{count}.zst"


def build(directory, zstd):
    directory.mkdir(parents=True, exist_ok=True)
    source = directory / "bog-8.1.log"
    try:
        with source.open("wb") as output:
            for count, line in enumerate(lines(), 1):
                output.write(line)
                if count in PREFIXES:
                    output.flush()
                    subprocess.run([zstd, "-q", "-19", "-T1", str(source),
                                    "-o", str(archive(directory, count))], check=True)
    finally:
        source.unlink()


if __name__ == "__main__":
    build(Path(sys.argv[1]), sys.argv[2])
