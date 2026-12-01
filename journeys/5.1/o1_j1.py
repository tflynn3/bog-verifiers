"""Verify and restore two scheduled captures taken during shared ingest."""

import hashlib
import json
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from scheduled_backup import (backup_name, check_receipt, config, ingest, ndjson_row, private_dir,
                              query, receipt, scheduled_status, serving)

PROJECTS = ("a", "b")
START = datetime(2026, 1, 2, tzinfo=timezone.utc)
TOTAL = 704
STREAM_START = 384


def fixture(i):
    templates = (f"api INFO job={i} worker={i % 17}",
                 f"192.0.2.{1 + i % 254} GET /jobs/{i} 200",
                 f"edge sshd[{1000 + i}]: session opened for u{i % 29}")
    digest = hashlib.sha256(str(i).encode("ascii")).hexdigest()
    line = f"{templates[i % 3]} req={digest}".ljust(160)
    ts = (START + timedelta(seconds=i)).strftime("%Y-%m-%dT%H:%M:%SZ")
    return {"ts": ts, "line": line}


def seed(bog, deadline, payloads, start, end):
    for offset, project in enumerate(PROJECTS):
        ingest(bog, deadline, project, b"".join(payloads[start + offset:end:2]))


def stream_and_poll(bog, deadline, payloads):
    started = time.monotonic()
    stream_end = min(deadline, started + 32)
    poll_end = min(deadline, started + 22)
    next_write = next_poll = started
    i = STREAM_START
    captures = []
    last = None
    # Poll during the inter-row pauses so both operations use Bog's bounded HTTP calls.
    while i < TOTAL or len(captures) < 2:
        now = time.monotonic()
        if len(captures) < 2:
            expect(now < poll_end,
                   "two distinct scheduled captures with 384 < rows1 < rows2 < 704 within 22s of stream start",
                   f"{len(captures)} qualifying captures, last latest_verified {last!r}"[:250])
        if i < TOTAL:
            expect(now < stream_end, "all 320 streamed rows to return HTTP 204 within 32s",
                   f"{i - STREAM_START} acknowledged rows at the deadline")
        if i < TOTAL and now >= next_write:
            ingest(bog, stream_end, PROJECTS[i % 2], payloads[i])
            acknowledged = time.monotonic()
            expect(acknowledged <= stream_end, "all 320 streamed rows to return HTTP 204 within 32s",
                   f"row {i} acknowledged after the deadline")
            i += 1
            next_write = acknowledged + 0.050
        elif len(captures) < 2 and now >= next_poll:
            last = scheduled_status(bog, poll_end).get("latest_verified")
            observed = time.monotonic()
            if last is not None:
                label = "backup_schedule.latest_verified"
                expect(isinstance(last, dict), f"{label} to be an object", repr(last)[:120])
                name = backup_name(last, label)
                measured = receipt(label, json.dumps(last))
                rows, _ = measured
                if observed <= poll_end and STREAM_START < rows < TOTAL:
                    if not captures or (name != captures[0][0] and rows > captures[0][1][0]):
                        captures.append((name, measured))
            next_poll = observed + 0.2
        else:
            deadlines = []
            if i < TOTAL:
                deadlines.extend((next_write, stream_end))
            if len(captures) < 2:
                deadlines.extend((next_poll, poll_end))
            time.sleep(max(0, min(deadlines) - now))
    return captures


def journey(args, bog: Bog):
    deadline = args.deadline - 10
    root = Path(args.workdir).resolve()
    primary, extra, backups = (private_dir(root / name) for name in "PAB")
    cfg = config(root / "CFG", PROJECTS, search=True)
    rows = [fixture(i) for i in range(TOTAL)]
    payloads = [ndjson_row(row) for row in rows]
    if sum(map(len, payloads)) != 140800 or any(len(row["line"]) != 160 for row in rows):
        raise RuntimeError("scheduled backup fixture must contain 140800 bytes of NDJSON and 160-byte lines")

    bog.data_dir = primary
    bog.extra_args = ["-project-config", str(cfg)]
    with serving(bog, deadline):
        seed(bog, deadline, payloads, 0, 192)

    bog.extra_args.extend(("-additional-data-dir", str(extra), "-backup-dir", str(backups),
                           "-backup-interval", "5s"))
    with serving(bog, deadline):
        seed(bog, deadline, payloads, 192, STREAM_START)
        captures = stream_and_poll(bog, deadline, payloads)
        for name, captured in captures:
            check_receipt(bog, deadline, captured, "verify-backup", backups / name)
        name, captured = captures[1]
        dest, restored_extra = (private_dir(root / directory) for directory in "RS")
        check_receipt(bog, deadline, captured, "restore-backup", backups / name,
                      "-dest", dest, "-additional-data-dir", restored_extra)
        restored = Bog(args.bog, root, name="R", extra_args=(
            "-additional-data-dir", str(restored_extra), "-project-config", str(dest / "projects.json"),
        ))
        with serving(restored, deadline):
            for offset, project in enumerate(PROJECTS):
                query(bog, deadline, project, rows[offset::2], server="source")
                query(restored, deadline, project, rows[offset:captured[0]:2], server="restore")


if __name__ == "__main__":
    run(journey, timeout=115, cleanup=False)
