"""Provision the frozen density input and its independent compression references."""

import itertools
import json
import re
import subprocess
import sys
import tarfile
from contextlib import ExitStack
from pathlib import Path

from bench import DAY, JAN_2, microstamp

SOURCES = (("HDFS_1", "HDFS", 724000, 750000), ("BGL", "BGL", 0, 750000),
           ("OpenSSH", "OpenSSH", 200000, 400000), ("Mac", "Mac", 0, 100000))
COLD = 1_997_952
SAMPLE = 1_999_744
TOTAL = 2_000_000
SSH_MATCH = re.compile(r"Accepted password for (\S+) from ((?:\d{1,3}\.){3}\d{1,3}) port \d+ ssh2$")
INVALID = dict.fromkeys(range(0xDC80, 0xDD00), "\ufffd")


def originals(archives):
    with ExitStack() as stack:
        sources = []
        for archive, basename, skip, take in SOURCES:
            tar = stack.enter_context(tarfile.open(archives / f"{archive}.tar.gz", "r:gz"))
            matches = [item for item in tar if Path(item.name).name == f"{basename}.log"]
            if len(matches) != 1 or not matches[0].isfile():
                raise ValueError(f"expected one regular {basename}.log in {archive}.tar.gz")
            source = stack.enter_context(tar.extractfile(matches[0]))
            sources.append(itertools.islice(source, skip, skip + take))
        for group in itertools.zip_longest(*sources):
            for i, wire in enumerate(group):
                if wire is not None:
                    if wire.endswith(b"\n"):
                        wire = wire[:-1].removesuffix(b"\r")
                    yield i, wire.decode("utf-8", "surrogateescape").translate(INVALID)


def build(archives, output, clp):
    output.mkdir()
    witnesses = []
    temp = output / "unpermuted.ndjson"
    swapped = None
    with temp.open("w", encoding="utf-8") as spool:
        for i, (source, line) in enumerate(originals(archives)):
            if source == 2 and len(witnesses) < 2 and SSH_MATCH.search(line):
                witnesses.append((i, line))
            if i == SAMPLE - 1:
                swapped = line
            spool.write(json.dumps(line, ensure_ascii=False) + "\n")
    if len(witnesses) != 2 or swapped is None:
        raise ValueError("density corpus is missing its OpenSSH witnesses or swap target")
    early, hot = witnesses
    if not early[0] < COLD or hot[0] >= SAMPLE - 1:
        raise ValueError("density corpus witnesses are outside their expected bands")
    reference = output / "prefix.log"
    with (output / "density.ndjson").open("w", encoding="utf-8") as ndjson, reference.open("wb") as raw, temp.open(encoding="utf-8") as spool:
        for i, text in enumerate(spool):
            line = hot[1] if i == SAMPLE - 1 else swapped if i == hot[0] else json.loads(text)
            ts = microstamp(JAN_2 + i + (DAY if i >= COLD else 0))
            ndjson.write(json.dumps({"ts": ts, "line": line}, ensure_ascii=False, separators=(",", ":")) + "\n")
            if i < SAMPLE:
                raw.write(line.encode() + b"\n")
    if i != TOTAL - 1:
        raise ValueError(f"expected {TOTAL} density records, got {i+1}")
    temp.unlink()
    for level in (3, 19):
        subprocess.run(["zstd", f"-{level}", "-T1", "-q", str(reference), "-o", str(output / f"prefix-{level}.zst")],
                       check=True)
    version = subprocess.check_output([clp, "--version"], text=True).strip()
    if not version:
        raise ValueError("missing CLP core version")
    subprocess.run([clp, "c", str(output / "clp"), str(reference)], check=True)
    reference.unlink()
    (output / "density.json").write_text(json.dumps({"cold": early[0], "hot": SAMPLE - 1, "clp_version": version}))
    with (output / "SHA256SUMS").open("wb") as sums:
        subprocess.run(["sha256sum", "density.ndjson", "density.json", "prefix-3.zst", "prefix-19.zst"],
                       cwd=output, stdout=sums, check=True)


if __name__ == "__main__":
    build(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3])
