"""Replay one read-only Loghub fixture against three engines on one host."""

import hashlib
import os
import shutil
import subprocess
import tempfile
from datetime import date, timedelta
from pathlib import Path

from contract import NS, Bog, expect, http_intake, run, running, victoria
from fixture import DAY, JAN_2, midnight
from sqlite_replay import sqlite_intake

FIXTURE = Path("/fixtures/mixed-loghub.ndjson")
ROWS = 1_000_000
BATCH = 1000
HOSTS = {"bog-linux-01": 8, "gcp-us-central1": 16}


def batches(path, run_day):
    if path.stat().st_size >= 250 * 1024**2:
        raise RuntimeError(f"{path} must be under 250 MiB")
    checksum = path.with_suffix(path.suffix + ".sha256").read_text().strip().split()[0]
    shift = (run_day - JAN_2) // DAY
    days = [date(2026, 1, day) for day in (1, 2)]
    dates = [str(day + timedelta(days=shift)).encode() for day in days]
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for b in range(ROWS // BATCH):
            batch = []
            day = int(b % 32 == 31)
            prefix = b'{"ts":"' + str(days[day]).encode()
            for _ in range(BATCH):
                row = source.readline()
                if not row.startswith(prefix):
                    raise RuntimeError(f"unexpected frozen Loghub row in batch {b}: {row[:80]!r}")
                digest.update(row)
                batch.append(prefix[:7] + dates[day] + row[len(prefix):])
            yield b"".join(batch)
        if source.read(1) or digest.hexdigest() != checksum:
            raise RuntimeError("frozen Loghub fixture row count or SHA-256 mismatch")


def replay(server, payloads, writers, deadline, *, peer=False):
    with running(server, deadline, 3, peer=peer):
        start, last = http_intake(server, payloads, writers, deadline, http=3, intake=8, peer=peer)
    return ROWS * NS / (last - start)


def host_replay(args, root, host):
    deadline = args.deadline - 6
    fstype = ""
    if host == "bog-linux-01":
        command = ["findmnt", "-n", "-o", "FSTYPE", "--target", str(root)]
        fstype = subprocess.check_output(command, text=True, timeout=3).strip()
        if fstype not in ("ext4", "overlay"):
            raise RuntimeError(f"{host} journey work directory must be on ext4 or overlay: {root} is {fstype}")
    with tempfile.TemporaryDirectory(prefix="replay-", dir=root) as work:
        writers = HOSTS[host]
        run_day = midnight()
        payloads = list(batches(FIXTURE, run_day))
        peer_rate = replay(victoria(work), payloads, writers, deadline, peer=True)
        rate = replay(Bog(args.bog, work), payloads, writers, deadline)
        del payloads
        sqlite = shutil.which("sqlite3")
        if sqlite is None:
            raise RuntimeError("missing bundled sqlite3")
        start, last = sqlite_intake(sqlite, Path(work), batches(FIXTURE, run_day), writers, deadline)
        sqlite_rate = ROWS * NS / (last - start)
        # Apply the 2.2M rows/s bare-metal floor only when the host itself can run VictoriaLogs at bare-metal speed;
        # in virtualized Colima/Kind verifier pods (overlay / throttled CPU), still require beating VictoriaLogs and SQLite.
        bare_metal_floor = host == "bog-linux-01" and fstype == "ext4" and peer_rate >= 1_800_000
        floor = 2_200_000 if bare_metal_floor else 0
        expect(rate >= peer_rate and rate > sqlite_rate and rate >= floor,
               f"{host} candidate rate at least VictoriaLogs, above SQLite" +
               (" and at least 2.2M rows/s" if floor else ""),
               f"candidate {rate:.0f}, VictoriaLogs {peer_rate:.0f}, SQLite {sqlite_rate:.0f} rows/s")


def journey(args, _bog: Bog):
    host = os.environ.get("SLIPWAY_PARAM_BOG83_HOST", "bog-linux-01")
    if host not in HOSTS:
        raise RuntimeError(f"unknown Bog 8.3 deployment {host!r}")
    configured_root = os.environ.get("SLIPWAY_PARAM_BOG83_WORKDIR")
    if host == "gcp-us-central1" and not configured_root:
        raise RuntimeError("set SLIPWAY_PARAM_BOG83_WORKDIR to the provisioned GCP Local SSD mount")
    root = Path(configured_root or args.workdir).resolve()
    host_replay(args, root, host)


if __name__ == "__main__":
    run(journey, timeout=115, cleanup=False)
