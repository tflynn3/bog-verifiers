"""Verify concurrent confirmed disk-full refusals, retry, and restart."""

import errno
import os
import tempfile
import time
from contextlib import closing
from functools import partial
from pathlib import Path

from shared import (END, FAMILIES, START, check_response, check_rows, checked_post,
                    checkpoint, connection, encode_rows, fanout, filesystem, prefix,
                    reap_on_failure, records, remaining, row, start, stop, walk)
from lib import Bog, expect, run

HTTP_LIMIT = 5
SEED = [row(0, "before fill")]


def fill(path, deadline):
    deadline = min(deadline, time.monotonic() + 10)
    action = "tmpfs filler writes to reach ENOSPC with zero available blocks within 10s"
    block = os.statvfs(path.parent).f_frsize
    chunk = b"X" * (1024 * 1024)
    with path.open("xb", buffering=0) as filler:
        while True:
            remaining(deadline, action)
            try:
                filler.write(chunk)
            except OSError as exc:
                if exc.errno != errno.ENOSPC:
                    raise
                if len(chunk) == block:
                    break
                chunk = chunk[:block]
    available = os.statvfs(path.parent).f_bavail
    expect(available == 0 and time.monotonic() <= deadline, action,
           f"{available} blocks available after ENOSPC")


def send_together(bog, payloads, deadline, wanted, body):
    def send(index, end):
        with closing(connection(bog)) as conn:
            checked_post(conn, payloads[index], end, f"family {FAMILIES[index]} POST /ingest",
                         wanted, wanted_body=body)
    workers = [partial(send, index) for index in range(len(payloads))]
    fanout(workers, deadline, "all four concurrent POST /ingest calls to finish within 5s",
           seconds=HTTP_LIMIT)


def journey(args, bog: Bog):
    deadline = args.deadline - 3
    mount = Path(os.environ.get("SLIPWAY_PARAM_ENOSPC_MOUNT") or "/dev/shm")
    if filesystem(mount) != "tmpfs":
        raise RuntimeError(f"ENOSPC fixture requires a pre-mounted tmpfs at {mount}")
    batches = [[row(60_000 + 1000 * sender + index, line)
                for index, line in enumerate(prefix(args.corpus, family, 1000))]
               for sender, family in enumerate(FAMILIES)]
    payloads = [encode_rows(batch) for batch in batches]

    with tempfile.TemporaryDirectory(dir=mount) as root:
        bog.data_dir = Path(root) / "data"
        filler = Path(root) / "filler"
        try:
            with reap_on_failure(bog):
                start(bog, deadline, 8, HTTP_LIMIT)
                action = "seed POST /ingest"
                status, _, body = bog.ingest_response(
                    SEED, timeout=min(HTTP_LIMIT, remaining(deadline, action)))
                check_response(status, body, 204, action)
                checkpoint(bog, deadline, 1, HTTP_LIMIT)
                fill(filler, deadline)

                send_together(bog, payloads, deadline, 503, b"disk full\n")
                action = "GET /healthz on full storage"
                status, _, body = bog.request("GET", "/healthz",
                                              timeout=min(HTTP_LIMIT, remaining(deadline, action)))
                check_response(status, body, 200, action)
                action = "GET /query on full storage"
                status, _, body = bog.query_response(
                    START, END, timeout=min(HTTP_LIMIT, remaining(deadline, action)))
                check_response(status, body, 200, action)
                check_rows(list(records(body, action)), SEED, action)

                filler.unlink()
                send_together(bog, payloads, deadline, 204, b"")
                stop(bog, deadline)
                start(bog, deadline, 8, HTTP_LIMIT)
                expected = SEED + [item for batch in batches for item in batch]
                check_rows(walk(bog, deadline, HTTP_LIMIT, len(expected)), expected, "query after restart")
                stop(bog, deadline, require_zero=False)
        finally:
            filler.unlink(missing_ok=True)


if __name__ == "__main__":
    run(journey, timeout=70, cleanup=False)
