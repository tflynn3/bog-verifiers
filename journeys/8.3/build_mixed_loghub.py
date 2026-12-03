"""Build the read-only O1/J3 bundle from the specified Zenodo archives."""

import hashlib
import sys
import tarfile
from contextlib import ExitStack
from pathlib import Path

from fixture import DAY, JAN_2, row_bytes, stamp

SOURCES = (
    ("OpenSSH.tar.gz", "OpenSSH.log", 200),
    ("Apache.tar.gz", "Apache.log", 50),
    ("Linux.tar.gz", "Linux.log", 25),
    ("HDFS_1.tar.gz", "HDFS.log", 724),
)

INVALID_UTF8 = dict.fromkeys(range(0xDC80, 0xDD00), "\ufffd")


def original_line(source):
    raw = source.readline()
    if not raw:
        raise ValueError("Loghub member ended before its frozen prefix")
    raw = raw[:-2] if raw.endswith(b"\r\n") else raw.removesuffix(b"\n")
    return raw.decode("utf-8", "surrogateescape").translate(INVALID_UTF8)


def build(archives, output):
    digest = hashlib.sha256()
    with ExitStack() as inputs, output.open("wb") as target:
        sources = []
        for archive, name, count in SOURCES:
            source = inputs.enter_context(tarfile.open(archives / archive, mode="r:gz"))
            (member,) = [member for member in source if member.isfile() and Path(member.name).name == name]
            sources.append((inputs.enter_context(source.extractfile(member)), count))
        for b in range(1000):
            at = JAN_2 + 1000 * b - (DAY if b % 32 != 31 else 0)
            lines = [f"Jan 02 00:00:00 edge sshd[42]: Accepted password for witness{b} from 192.0.2.10 port 2222 ssh2"]
            for n, (source, count) in enumerate(sources):
                rows = [original_line(source) for _ in range(count)]
                if n == 1 and b % 25 == 0:
                    rows[0] += f" rarebog83{b}"
                lines.extend(rows)
            batch = b"".join(row_bytes(stamp(at + k), line) for k, line in enumerate(lines))
            target.write(batch)
            digest.update(batch)
        if target.tell() >= 250 * 1024**2:
            raise ValueError("mixed Loghub fixture must be under 250 MiB")
    checksum = output.with_suffix(output.suffix + ".sha256")
    checksum.write_text(f"{digest.hexdigest()}  {output.name}\n")
    output.chmod(0o444)
    checksum.chmod(0o444)


if __name__ == "__main__":
    build(Path(sys.argv[1]), Path(sys.argv[2]))
