"""Build the frozen Loghub fixtures for the 6.0, 6.1 and 6.2 verifier journeys."""

import hashlib
import json
import subprocess
import sys
import tempfile
from pathlib import Path

from build_loghub_6_0 import DATASETS, download, open_log, write_prefix


GROUPS = 25_000
RATIO = (2, 2, 1, 3)


def prefix(archive, log_name, count):
    lines = []
    with open_log(archive, log_name) as stream:
        for raw in stream:
            line = raw.removesuffix(b"\n")
            try:
                line.decode("utf-8")
            except UnicodeDecodeError:
                continue
            lines.append(line)
            if len(lines) == count:
                return iter(lines)
    raise ValueError(f"{log_name} ended before {count} UTF-8 lines")


def write_mix(output, inputs):
    for _ in range(GROUPS):
        for lines, count in zip(inputs, RATIO):
            for _ in range(count):
                output.write(next(lines) + b"\n")


def write_raw_prefix(archive, log_name, count, output):
    with open_log(archive, log_name) as stream, output.open("wb") as prefix_file:
        for _ in range(count):
            raw = stream.readline()
            if not raw:
                raise ValueError(f"{log_name} ended before {count} lines")
            prefix_file.write(raw)


def build(destination):
    destination.mkdir(parents=True, exist_ok=True)
    raw_prefixes = destination / "loghub-6.2"
    raw_prefixes.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory() as directory:
        scratch = Path(directory)
        inputs = []
        sources = []
        offset = 0
        with (destination / "loghub-6.0.ndjson").open("wb") as legacy:
            for (name, log_name, count, md5), ratio in zip(DATASETS, RATIO):
                archive = scratch / name
                sha256 = download(archive, md5)
                write_prefix(archive, log_name, count, legacy, offset)
                offset += count
                rows = GROUPS * ratio
                inputs.append(prefix(archive, log_name, rows))
                write_raw_prefix(archive, log_name, rows, raw_prefixes / log_name)
                sources.append(dict(archive=name, log=log_name, md5=md5, sha256=sha256, rows=rows))
                archive.unlink()

        raw = scratch / "loghub-6.1.log"
        with raw.open("wb") as output:
            write_mix(output, inputs)
        digest = hashlib.sha256()
        with raw.open("rb") as stream:
            while chunk := stream.read(1024 * 1024):
                digest.update(chunk)
        for level in (19, 3):
            archive = destination / f"loghub-6.1-level{level}.zst"
            subprocess.run(["zstd", "-q", "-T1", f"-{level}", str(raw), "-o", str(archive)], check=True)
        manifest = {"loghub_record": 8196385, "sources": sources, "raw_sha256": digest.hexdigest()}
        (destination / "loghub-6.1-sources.json").write_text(json.dumps(manifest, indent=2) + "\n")


if __name__ == "__main__":
    build(Path(sys.argv[1]))
