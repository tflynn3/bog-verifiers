"""Compare durable intake and settled allocation on each qualified host."""

import os
from pathlib import Path
import sys

from archive import Bog, expect, run
from bench import NS, ROWS, SQLite, bundled, count, cpus, intake, mixed, running, shell, stored_at, victoria


def journey(args, _bog: Bog):
    host = os.environ.get("SLIPWAY_PARAM_BOG84_HOST", "bog-linux-01")
    if host not in ("bog-linux-01", "gcp-us-central1"):
        raise RuntimeError(f"unknown qualification host {host!r}")
    work = Path(args.workdir)
    configured = os.environ.get("SLIPWAY_PARAM_BOG84_WORKDIR")
    if configured:
        work = Path(configured)
    filesystem = shell(["findmnt", "-n", "-o", "FSTYPE", "--target", str(work)], 3).decode().strip()
    local = host == "bog-linux-01"
    if local and filesystem != "ext4" or not local and not configured:
        raise RuntimeError(f"{host} requires {'ext4' if local else 'the provisioned Local SSD'} workspace")
    cpus()
    import tempfile
    with tempfile.TemporaryDirectory(prefix="intake-", dir=work) as directory:
        compare(args, Path(directory), host, 8 if local else 16, 2_200_000 if local else 0)


def compare(args, directory, host, writers, floor):
    batches = mixed("dec03")
    observations = {}
    for label, binary in (("candidate", args.bog), ("v8.3.0", bundled("bog-v8.3.0")), ("VictoriaLogs", None)):
        server = Bog(binary, directory, name=label, extra_args=("-ocsf=true",)) if binary else victoria(directory)
        kind = "bog" if binary else "vl"
        with running(server, kind=kind, http=5, memory=256 if label == "candidate" else None):
            first, last = intake(server, batches, writers, args.deadline - 5, kind=kind, http=5)
            count(server, kind, ROWS, last / NS + 12, http=5)
            observations[label] = (ROWS * NS / (last - first), stored_at(server, last, 12))
    first, last = SQLite(directory).replay(batches, writers, args.deadline - 5)
    sql = ROWS * NS / (last - first)
    rate, disk = observations["candidate"]
    previous, previous_disk = observations["v8.3.0"]
    vl, _ = observations["VictoriaLogs"]
    print(f"{host}: rates and allocated bytes {observations!r}, SQLite {sql:.0f} rows/s", file=sys.stderr)
    expect(rate >= max(previous, vl, floor) and rate > sql and disk <= previous_disk,
           f"{host} RC at least v8.3.0, VictoriaLogs and {floor} rows/s, faster than SQLite, with disk at most v8.3.0",
           f"RC {rate:.0f} rows/s/{disk} bytes, v8.3.0 {previous:.0f}/{previous_disk}, VL {vl:.0f}, SQLite {sql:.0f}")


if __name__ == "__main__":
    run(journey, timeout=120, cleanup=False)
