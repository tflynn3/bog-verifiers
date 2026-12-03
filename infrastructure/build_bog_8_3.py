"""Acquire the checksum-pinned Loghub members used by the frozen 8.3 builder."""

import io
import sys
import tarfile
import tempfile
from pathlib import Path

from build_loghub_6_0 import download, open_log

# Record 8196385 publishes OpenSSH as SSH and the first HDFS dataset as HDFS_v1.
# Normalize only archive and member names for the frozen builder.
SOURCES = (
    ("SSH.tar.gz", "SSH.log", "a44e40b4348697dabf2bba56885e0a38",
     "OpenSSH.tar.gz", "OpenSSH.log", 200_000),
    ("Apache.tar.gz", "Apache.log", "de9a42d12f9b60612631c67a5a9f8628",
     "Apache.tar.gz", "Apache.log", 50_000),
    ("Linux.tar.gz", "Linux.log", "6d1802d7778126f21c001c6aa7b6b106",
     "Linux.tar.gz", "Linux.log", 25_000),
    ("HDFS_v1.zip", "HDFS.log", "76a24b4d9a6164d543fb275f89773260",
     "HDFS_1.tar.gz", "HDFS.log", 724_000),
)


def acquire(destination):
    with tempfile.TemporaryDirectory() as work:
        archive = Path(work)
        for filename, member, checksum, output, name, count in SOURCES:
            source = archive / filename
            download(source, checksum)
            with open_log(source, member) as stream:
                prefix = io.BytesIO()
                for row in range(count):
                    line = stream.readline()
                    if not line:
                        raise ValueError(f"{filename}/{member} ended at row {row}, expected {count}")
                    prefix.write(line)
            entry = tarfile.TarInfo(name)
            entry.size = prefix.tell()
            prefix.seek(0)
            with tarfile.open(destination / output, "w:gz", compresslevel=1) as target:
                target.addfile(entry, prefix)
            source.unlink()


if __name__ == "__main__":
    acquire(Path(sys.argv[1]))
