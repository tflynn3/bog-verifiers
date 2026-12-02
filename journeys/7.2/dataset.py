"""Corpus from TestPackedCheckpointAllocatedBudget at faae5e97e772201f796fd4ba8b5ae11e33cda8fa."""

import re
import sys
from pathlib import Path

from contract import encode_rows, timestamp
from fixture import COUNT, fixture_row as release_71_row

BATCH = 1000
SLOTS = 40
BASE = "bog-7.2-base.ndjson"
WRITES = "bog-7.2-writes.ndjson"
ARCHIVE = "bog-7.2-comparators"
FIRST = timestamp(0)
START = timestamp(-1000)
END = timestamp(70_000)
FIELDS = re.compile(r"(?:^| )service=(\S+) request_id=(\S+)(?: |$)")


def raw_row(index):
    row = release_71_row(index)
    # The pinned Go generator uses two spaces before the day in both
    # syslog templates and has no trailing space on HDFS lines.
    line = row["line"]
    if line.startswith("Jan 2"):
        line = line.replace("Jan 2", "Jan  2", 1)
    row["line"] = line.removesuffix(" ") if "blk_" in line else line
    return row


def disk_row(n):
    return {"ts": timestamp(3000 * (n + 1)), "line": f"service=api request_id=h{n:02d} tier=disk"}


def live_row(n):
    return {"ts": timestamp(-1 if n % 2 == 0 else 69_000), "line": f"service=api request_id=h{n:02d} tier=live"}


def base_row(index, row):
    if 9000 <= index <= 180_000 and index % 9000 == 0:
        return disk_row(index // 9000 - 1)
    if index % 16 == 0 and "blk_" in row["line"]:
        return {**row, "line": row["line"] + f" service=aux request_id={index:x}"}
    return row


def mapped(row, ordinal):
    match = FIELDS.search(row["line"])
    service, request_id = match.groups() if match else ("", "")
    return {"_time": row["ts"], "service": service, "request_id": request_id,
            "_msg": row["line"], "append_order": f"{ordinal:06d}"}


def batches(path, count):
    with path.open("rb") as stream:
        for start in range(0, count, BATCH):
            lines = [stream.readline() for _ in range(BATCH)]
            if any(not line.endswith(b"\n") for line in lines):
                raise RuntimeError(f"truncated bundled fixture {path.name} at batch {start // BATCH}")
            yield b"".join(lines)
        if stream.read(1):
            raise RuntimeError(f"unexpected rows after row {count} in {path.name}")


def build(root):
    """Bundle base and replay bodies and stream the sorted comparator input."""
    even = (mapped(live_row(n), COUNT + n) for n in range(0, 20, 2))
    odd = (mapped(live_row(n), COUNT + n) for n in range(1, 20, 2))
    with (root / BASE).open("wb") as base_file, (root / WRITES).open("wb") as writes_file, \
            (root / f"{ARCHIVE}.ndjson").open("wb") as comparison:
        comparison.write(encode_rows(even))
        for start in range(0, COUNT, BATCH):
            indices = range(start, start + BATCH)
            raw = [raw_row(i) for i in indices]
            if start < SLOTS * BATCH:
                writes_file.write(encode_rows(raw))
            base = [base_row(i, row) for i, row in zip(indices, raw)]
            base_file.write(encode_rows(base))
            comparison.write(encode_rows(mapped(row, i) for i, row in zip(indices, base)))
        comparison.write(encode_rows(odd))


if __name__ == "__main__":
    build(Path(sys.argv[1]))
