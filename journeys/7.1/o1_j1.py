"""Compare complete allocated storage to v7.0.0 and walk the RC history after restart."""

import json
import subprocess
from itertools import islice
from pathlib import Path

from common import BASELINE, boot, check_walk, checkpoint, has_rows, phase, post_batch, remaining, stop, watch_peak
from fixture import COUNT, FILENAME, SIZE
from lib import Bog, expect, run


def seed(args, bog, fixture):
    deadline = phase(args, 15)
    with fixture.open("rb") as stream:
        for _ in range(0, COUNT, 1000):
            post_batch(bog, deadline, b"".join(islice(stream, 1000)))
    checkpoint(bog, phase(args, 14),
               lambda report: has_rows(report, COUNT) and report.get("ordinary_wal_retired") is True,
               "GET /checkpointz to show rows=200000 and ordinary_wal_retired=true within 14s")


def allocated(args, bog):
    action = "allocated database space to be measured within the journey cap"
    try:
        result = subprocess.run(["du", "-s", "-B1", str(bog.data_dir)], capture_output=True, check=True,
                                timeout=remaining(args.deadline, action))
    except subprocess.TimeoutExpired:
        expect(False, action, "du timed out")
    return int(result.stdout.split(maxsplit=1)[0])


def journey(args, bog: Bog):
    fixture = Path(args.corpus) / FILENAME
    size = fixture.stat().st_size
    if size != SIZE:
        raise RuntimeError(f"bundled fixture is {size} bytes, expected {SIZE}")

    baseline = Bog(BASELINE, args.workdir, name="baseline")
    try:
        boot(args, baseline, call_timeout=8)
        seed(args, baseline, fixture)
        stop(args, baseline)
    finally:
        baseline.kill()
    baseline_size = allocated(args, baseline)

    with watch_peak(bog):
        boot(args, bog, call_timeout=8)
        seed(args, bog, fixture)
    stop(args, bog)
    rc_size = allocated(args, bog)
    expect(rc_size <= 3_500_000 and 2 * rc_size < baseline_size,
           "RC database to allocate at most 3500000 bytes and strictly less than half of v7.0.0",
           f"RC {rc_size} bytes, v7.0.0 {baseline_size} bytes")

    with watch_peak(bog):
        boot(args, bog, fresh=False, call_timeout=8)
        with fixture.open("rb") as stream:
            originals = (json.loads(line.decode("utf-8")) for line in stream)
            check_walk(bog, phase(args, 20), 120_000, originals, COUNT)
    stop(args, bog)


if __name__ == "__main__":
    run(journey, timeout=120)
