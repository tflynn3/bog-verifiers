"""Build the frozen 6.0 ingest corpus from the full Loghub archives."""

import hashlib
import json
import shutil
import subprocess
import sys
import tarfile
import tempfile
import zipfile
from contextlib import contextmanager
from pathlib import Path


DATASETS = (
    ("SSH.tar.gz", "SSH.log", 80_000, "a44e40b4348697dabf2bba56885e0a38"),
    ("Apache.tar.gz", "Apache.log", 50_000, "de9a42d12f9b60612631c67a5a9f8628"),
    ("Linux.tar.gz", "Linux.log", 20_000, "6d1802d7778126f21c001c6aa7b6b106"),
    ("HDFS_v1.zip", "HDFS.log", 50_000, "76a24b4d9a6164d543fb275f89773260"),
)


@contextmanager
def open_log(archive, log_name):
    is_zip = archive.suffix == ".zip"
    with (zipfile.ZipFile(archive) if is_zip else tarfile.open(archive)) as source:
        names = source.namelist() if is_zip else source.getnames()
        (member,) = [name for name in names if Path(name).name == log_name]
        with (source.open(member) if is_zip else source.extractfile(member)) as raw:
            yield raw


def write_prefix(archive, log_name, count, output, offset):
    with open_log(archive, log_name) as raw:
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


def download(archive, checksum):
    # Both routes serve the same pinned archive. A successful transfer can
    # still contain a partial response or a gateway page.
    api = f"https://zenodo.org/api/records/8196385/files/{archive.name}/content"
    web = f"https://zenodo.org/records/8196385/files/{archive.name}?download=1"
    curl = ["curl", "-fsSL", "--retry", "3", "--connect-timeout", "10", "-o", str(archive)]
    errors = []
    for url in (api, web):
        archive.unlink(missing_ok=True)
        try:
            subprocess.run([*curl, url], check=True)
        except subprocess.CalledProcessError as exc:
            errors.append(f"{url}: curl exited {exc.returncode}")
            continue
        with archive.open("rb") as stream:
            md5 = hashlib.md5(usedforsecurity=False)
            sha256 = hashlib.sha256()
            while chunk := stream.read(1024 * 1024):
                md5.update(chunk)
                sha256.update(chunk)
        if md5.hexdigest() == checksum:
            return sha256.hexdigest()
        errors.append(f"{url}: unexpected Loghub archive checksum")
    archive.unlink(missing_ok=True)
    raise ValueError(f"cannot acquire pinned Loghub archive {archive.name}: " + "; ".join(errors))


def build(destination):
    with tempfile.TemporaryDirectory() as tmp, destination.open("wb") as output:
        offset = 0
        for filename, log_name, count, checksum in DATASETS:
            archive = Path(tmp) / filename
            download(archive, checksum)
            write_prefix(archive, log_name, count, output, offset)
            offset += count
            archive.unlink()
        if output.tell() >= 100 * 1024 * 1024:
            raise ValueError("the encoded Loghub corpus must be under 100 MiB")


if __name__ == "__main__":
    build(Path(sys.argv[1]))
