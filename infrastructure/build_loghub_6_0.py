"""Build the frozen 6.0 ingest corpus from the full Loghub archives."""

import hashlib
import json
import shutil
import subprocess
import sys
import tarfile
import tempfile
import zipfile
from pathlib import Path


DATASETS = (
    ("SSH.tar.gz", "SSH.log", 80_000, "a44e40b4348697dabf2bba56885e0a38"),
    ("Apache.tar.gz", "Apache.log", 50_000, "de9a42d12f9b60612631c67a5a9f8628"),
    ("Linux.tar.gz", "Linux.log", 20_000, "6d1802d7778126f21c001c6aa7b6b106"),
    ("HDFS_v1.zip", "HDFS.log", 50_000, "76a24b4d9a6164d543fb275f89773260"),
)


def write_prefix(archive, log_name, count, output, offset):
    is_zip = archive.suffix == ".zip"
    with (zipfile.ZipFile(archive) if is_zip else tarfile.open(archive)) as source:
        names = source.namelist() if is_zip else source.getnames()
        (member,) = [name for name in names if Path(name).name == log_name]
        with (source.open(member) if is_zip else source.extractfile(member)) as raw:
            i = offset
            for line in raw:
                # Strip the record delimiter while preserving every other character.
                content = line[:-2] if line.endswith(b"\r\n") else line.removesuffix(b"\n")
                try:
                    text = content.decode("utf-8")
                except UnicodeDecodeError:
                    continue
                timestamp = "2025-01-01T00:00:00"
                if i:
                    timestamp += f".{i:06d}".rstrip("0")
                row = {"ts": timestamp + "Z", "line": text}
                output.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n")
                i += 1
                if i == offset + count:
                    return
            raise ValueError(f"{log_name} ended before {count} UTF-8 lines")


def build(destination):
    with tempfile.TemporaryDirectory() as tmp, destination.open("wb") as output:
        offset = 0
        for filename, log_name, count, checksum in DATASETS:
            archive = Path(tmp) / filename
            url = f"https://zenodo.org/records/8196385/files/{filename}?download=1"
            subprocess.run(["curl", "-fsSL", "--retry", "3", "-o", str(archive), url], check=True)
            with archive.open("rb") as stream:
                digest = hashlib.md5(usedforsecurity=False)
                while chunk := stream.read(1024 * 1024):
                    digest.update(chunk)
            if digest.hexdigest() != checksum:
                raise ValueError(f"unexpected Loghub archive checksum for {filename}")
            write_prefix(archive, log_name, count, output, offset)
            offset += count
            archive.unlink()
        if output.tell() >= 100 * 1024 * 1024:
            raise ValueError("the encoded Loghub corpus must be under 100 MiB")


if __name__ == "__main__":
    build(Path(sys.argv[1]))
