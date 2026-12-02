"""Compare the stopped checkpoint allocation to the frozen v7.1.0 binary."""

import os
import subprocess
from contextlib import nullcontext
from pathlib import Path

from contract import JOURNEYS, boot, lookup, managed, phase, post, remaining, wait_checkpoint, watch_peak
from dataset import BASE, COUNT, END, FIRST, batches, disk_row
from lib import Bog, expect, run

BASELINE = JOURNEYS.parent / "bog-v7.1.0"


def seed(args, bog, corpus, *, candidate):
    with managed(bog, args.deadline, require_success=True):
        with watch_peak(bog) if candidate else nullcontext():
            boot(args, bog)
            deadline = min(args.deadline - 2, phase(args, 35))
            for batch in batches(corpus / BASE, COUNT):
                post(bog, deadline, batch)
            name = "candidate" if candidate else "v7.1.0"
            wait_checkpoint(bog, deadline, COUNT, retired=True,
                            description=f"{name} /checkpointz to report rows=200000 and "
                                        "ordinary_wal_retired=true within 35s of readiness")
            if candidate:
                lookup(bog, args.deadline - 2, "h19", FIRST, END, 1, [disk_row(19)])


def allocation(path, deadline):
    description = "du -s -B1 to finish within the journey cap"
    try:
        result = subprocess.run(["du", "-s", "-B1", str(path)], check=True, capture_output=True,
                                timeout=remaining(deadline, description))
    except subprocess.TimeoutExpired:
        expect(False, description, "du timed out")
    return int(result.stdout.split(maxsplit=1)[0])


def journey(args, bog: Bog):
    if not os.access(BASELINE, os.X_OK):
        raise RuntimeError(f"bundled v7.1.0 executable is missing or not executable: {BASELINE}")
    corpus = Path(args.corpus)
    baseline = Bog(BASELINE, args.workdir, name="baseline")
    seed(args, baseline, corpus, candidate=False)
    seed(args, bog, corpus, candidate=True)
    old = allocation(baseline.data_dir, args.deadline)
    candidate = allocation(bog.data_dir, args.deadline)
    expect(candidate <= 3_840_000 and candidate - old <= 340_000,
           "candidate allocation at most 3840000 bytes and at most 340000 bytes above v7.1.0",
           f"{candidate} bytes versus {old} bytes for v7.1.0 (delta {candidate - old:+d})")


if __name__ == "__main__":
    run(journey, timeout=110, cleanup=False)
