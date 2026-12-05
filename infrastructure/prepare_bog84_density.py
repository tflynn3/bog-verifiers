"""Normalize Loghub record 8196385 archive and member names for frozen O2/J3."""

import hashlib
import sys
import tarfile
import tempfile
from itertools import islice
from pathlib import Path

from infrastructure.build_loghub_6_0 import open_log


# The frozen builder reads these exact byte prefixes before applying its own offsets.
SOURCES = (
    ("HDFS_v1.zip", "HDFS.log", "76a24b4d9a6164d543fb275f89773260", "HDFS_1", "HDFS.log", 1_474_000),
    ("BGL.zip", "BGL.log", "4452953c470f2d95fcb32d5f6e733f7a", "BGL", "BGL.log", 750_000),
    ("SSH.tar.gz", "SSH.log", "a44e40b4348697dabf2bba56885e0a38", "OpenSSH", "OpenSSH.log", 600_000),
    ("Mac.tar.gz", "Mac.log", "e5d0558b6ec661c739e77c7ff1b71498", "Mac", "Mac.log", 100_000),
)


def prepare(archives, output):
    if all((archives / f"{name}.tar.gz").is_file() for _, _, _, name, _, _ in SOURCES):
        return archives
    output.mkdir()
    for filename, member, checksum, name, target, rows in SOURCES:
        path = archives / filename
        digest = hashlib.md5(usedforsecurity=False)
        with path.open("rb") as stream:
            while chunk := stream.read(1024 * 1024):
                digest.update(chunk)
        if digest.hexdigest() != checksum:
            raise ValueError(f"{path}: unexpected Loghub archive checksum")
        with open_log(path, member) as source, tempfile.TemporaryFile(dir=output) as prefix:
            copied = 0
            for copied, line in enumerate(islice(source, rows), 1):
                prefix.write(line)
            if copied != rows:
                raise ValueError(f"{path}/{member}: expected {rows} lines, found {copied}")
            entry = tarfile.TarInfo(target)
            entry.size = prefix.tell()
            prefix.seek(0)
            with tarfile.open(output / f"{name}.tar.gz", "w:gz", compresslevel=1) as archive:
                archive.addfile(entry, prefix)
    return output


if __name__ == "__main__":
    print(prepare(Path(sys.argv[1]), Path(sys.argv[2])))
