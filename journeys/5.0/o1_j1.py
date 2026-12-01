"""Restore every project's history at one recovery point across two volumes."""

import hashlib
import http.client
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
from contextlib import closing, suppress
from pathlib import Path
from threading import Timer

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from shared_backup import (BACKUP_BODY, BACKUP_HEADERS, PROJECTS, WORK_SECONDS, authorization,
                           check_row, check_status, ingest, ndjson_row, private_dir, private_json,
                           query_path, receipt, records, remaining, request, serving,
                           verify_and_restore)

SEED_ROWS = 4096
TOTAL_SEEDS = 4 * SEED_ROWS
SEED_BATCH = 512
LIVE_BATCHES = 64
ROW_BYTES = 1024
MIB = 1024 * 1024
AUTH = authorization("u", "p")


def fixture(index):
    second, millis = divmod(index, 1000)
    fraction = f".{millis:03d}".rstrip("0") if millis else ""
    ts = f"2026-01-01T00:00:{second:02d}{fraction}Z"
    templates = (f"api INFO deployed job={index}",
                 f"192.0.2.{1 + index % 254} GET /jobs/{index} 200",
                 f"edge sshd[{index}]: session opened")
    row = {"ts": ts, "line": templates[index % 3] + " req="}
    padding = ROW_BYTES - len(ndjson_row(row))
    hashes = "".join(hashlib.sha256(f"{index}:{j}".encode("ascii")).hexdigest()
                     for j in range((padding + 63) // 64))
    row["line"] += hashes[:padding]
    return row


def batch(start, count):
    return b"".join(ndjson_row(fixture(index)) for index in range(start, start + count))


def seed(bog, deadline, start):
    for offset, project in enumerate(PROJECTS):
        first = start + offset * SEED_ROWS
        for index in range(first, first + SEED_ROWS, SEED_BATCH):
            acknowledged = ingest(bog, deadline, project, AUTH, batch(index, SEED_BATCH))
    return acknowledged


def disk_bytes(path, deadline, expected):
    try:
        result = subprocess.run(["du", "-s", "-B1", str(path)], check=True, capture_output=True,
                                timeout=remaining(deadline, 3, expected))
    except subprocess.TimeoutExpired:
        expect(False, expected, f"du on {path.name} timed out")
    return int(result.stdout.split(maxsplit=1)[0])


def await_expansion(path, initial, deadline):
    expected = "X to grow by at least 1 MiB within 3s of the last seed HTTP 204"
    growth = 0
    while (left := deadline - time.monotonic()) > 0:
        growth = disk_bytes(path, deadline, expected) - initial
        if growth >= MIB and time.monotonic() <= deadline:
            return
        time.sleep(min(0.05, max(0, deadline - time.monotonic())))
    expect(False, expected, f"growth of {growth} bytes at the last sample")


def read_backup(connection):
    with connection.getresponse() as response:
        body = response.read()
        return time.monotonic(), response.status, body


def interrupt(sock):
    with suppress(OSError):
        sock.shutdown(socket.SHUT_RDWR)


def live_backup(bog, deadline):
    bodies = [batch(TOTAL_SEEDS + 2 * n, 2) for n in range(LIVE_BATCHES)]
    acknowledgments = [ingest(bog, deadline, "a", AUTH, bodies[0])]
    m = len(acknowledgments)
    backup_deadline = min(deadline, time.monotonic() + 25)
    expected = "POST /backups to complete within 25s"
    # Send the POST before continuing intake, then read its receipt on a separate thread.
    connection = http.client.HTTPConnection("127.0.0.1", bog.port,
                                            timeout=remaining(backup_deadline, 25, expected))
    with closing(connection) as conn:
        try:
            conn.connect()
            sock = conn.sock
            watchdog = Timer(remaining(backup_deadline, 25, expected), interrupt, args=(sock,))
            watchdog.start()
            with ThreadPoolExecutor(max_workers=1) as reader:
                try:
                    conn.request("POST", "/backups", BACKUP_BODY, {**AUTH, **BACKUP_HEADERS})
                    pending = reader.submit(read_backup, conn)
                    for n in range(m, LIVE_BATCHES):
                        if pending.done():
                            received, status, body = pending.result()
                            check_status("POST", "/backups", status, 201, body)
                        else:
                            remaining(backup_deadline, 25, expected)
                        acknowledgments.append(ingest(bog, deadline, PROJECTS[n % 2], AUTH, bodies[n]))
                    received, status, body = pending.result(timeout=max(0, backup_deadline - time.monotonic()))
                finally:
                    watchdog.cancel()
                    interrupt(sock)
        except (OSError, http.client.HTTPException, FutureTimeout) as exc:
            expect(False, expected, repr(exc))
    expect(received <= backup_deadline, expected, "the receipt arrived after the deadline")
    check_status("POST", "/backups", status, 201, body)
    expect(acknowledgments[m] < received, "a further live HTTP 204 before the HTTP 201 receipt",
           "the receipt arrived before any further acknowledgment")
    captured = receipt("POST /backups", body)
    k, remainder = divmod(captured[0] - TOTAL_SEEDS, 2)
    expect(remainder == 0 and 1 <= m <= k <= LIVE_BATCHES,
           f"backup rows to equal {TOTAL_SEEDS} + 2*k for {m} <= k <= {LIVE_BATCHES}",
           f"rows={captured[0]}")
    return captured, k


def check_history(bog, deadline, project, batches):
    offset = PROJECTS.index(project)
    indices = list(range(offset * SEED_ROWS, (offset + 1) * SEED_ROWS))
    indices.extend(range((2 + offset) * SEED_ROWS, (3 + offset) * SEED_ROWS))
    for n in range(offset, batches, 2):
        indices.extend(range(TOTAL_SEEDS + 2 * n, TOTAL_SEEDS + 2 * n + 2))

    label = f"GET /projects/{project}/query"
    paging = {"page": 1}
    cursors = set()
    seen = 0
    while True:
        path = query_path(project, "query", **paging)
        headers, body = request(bog, deadline, "GET", path, AUTH, 200)
        for row in records(body, label):
            expect(seen < len(indices), f"{label} to return exactly {len(indices)} rows",
                   f"at least {seen + 1} rows")
            check_row(row, fixture(indices[seen]), f"{label} row {seen + 1}")
            seen += 1
        cursor = next((value for name, value in headers.items() if name.lower() == "bog-next-cursor"), None)
        if cursor is None:
            break
        expect(cursor and cursor not in cursors, f"{label} to advance to the next page",
               "an empty or repeated Bog-Next-Cursor")
        cursors.add(cursor)
        paging = {"cursor": cursor}
    expect(seen == len(indices), f"{label} to return exactly {len(indices)} rows", f"{seen} rows")


def journey(args, bog: Bog):
    root = Path(args.workdir).resolve()
    primary, extra, dest, restored_extra, backups = (private_dir(root / name) for name in "PXDYB")
    config = private_json(root / "C", {"projects": PROJECTS, "accounts": {
        "u": {"password": "p", "grants": {project: ["send", "search"] for project in PROJECTS}, "backup": True},
    }})
    bog.data_dir = primary
    bog.extra_args = ["-project-config", str(config), "-backup-dir", str(backups)]
    with serving(bog, args.deadline):
        seed(bog, args.deadline, 0)

    bog.extra_args.extend(("-additional-data-dir", str(extra)))
    with serving(bog, args.deadline):
        initial = disk_bytes(extra, args.deadline, "du to measure X before the second seed")
        last_seed = seed(bog, args.deadline, 2 * SEED_ROWS)
        await_expansion(extra, initial, min(args.deadline, last_seed + 3))
        captured, batches = live_backup(bog, args.deadline)
        ingest(bog, args.deadline, "a", AUTH, batch(TOTAL_SEEDS + 2 * LIVE_BATCHES, 2))

    expected = "Y to grow by at least 1 MiB by the end of restore"
    initial = disk_bytes(restored_extra, args.deadline, "du to measure empty Y before restore")
    verify_and_restore(bog, args.deadline, backups / "s", dest, captured, "-additional-data-dir", restored_extra)
    growth = disk_bytes(restored_extra, args.deadline, expected) - initial
    expect(growth >= MIB, expected, f"growth of {growth} bytes")
    restored = Bog(args.bog, root, name="D", extra_args=(
        "-additional-data-dir", str(restored_extra), "-project-config", str(dest / "projects.json"),
    ))
    with serving(restored, args.deadline):
        for project in PROJECTS:
            check_history(restored, args.deadline, project, batches)


if __name__ == "__main__":
    run(journey, timeout=WORK_SECONDS, cleanup=False)
