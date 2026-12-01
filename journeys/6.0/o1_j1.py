"""Rehearse a 200,000-row shared upgrade while the original host serves traffic."""

import json
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, JourneyFailed, expect, run
from upgrade import (account, backup, configure, encode_row, ingest, json_object, prepare, private_dir, receipt,
                     records, remaining, request, row, server_cleanup, stage_deadline, start, stop,
                     timed_path, walk)


ROW_COUNT = 200_000
BATCH_BYTES = 4 * 1024 * 1024
PROJECT = "p"


def batches(corpus):
    batch = bytearray()
    count = 0
    with corpus.open("rb") as stream:
        for line in stream:
            if len(line) > BATCH_BYTES:
                raise ValueError("a Loghub row exceeds the ingest byte limit")
            if count == 1000 or len(batch) + len(line) > BATCH_BYTES:
                yield bytes(batch), count
                batch.clear()
                count = 0
            batch.extend(line)
            count += 1
    if batch:
        yield bytes(batch), count


def seed(bog, deadline, corpus, ledger):
    if corpus.stat().st_size >= 100 * 1024 * 1024:
        raise ValueError("bundled Loghub NDJSON must be under 100 MiB")
    finish = stage_deadline(deadline, 30)
    acknowledged = 0
    for batch, count in batches(corpus):
        ingest(bog, finish, "sender", PROJECT, batch)
        ledger.write(batch)
        acknowledged += count
    remaining(finish, "Loghub seeding to finish within 30s")
    if acknowledged != ROW_COUNT:
        raise ValueError(f"bundled Loghub corpus has {acknowledged} rows instead of {ROW_COUNT}")


def query_probe(bog, deadline, probe):
    path = timed_path(PROJECT, "query", contains=probe["line"])
    _, body = request(bog, deadline, "reader", "GET", path, 200)
    return body


def journey(args, bog: Bog):
    accounts = {
        "sender": account("sender", {PROJECT: ["send"]}),
        "reader": account("reader", {PROJECT: ["search"]}),
        "backup": account("backup", {}, backup=True),
    }
    root, deadline = configure(args, bog, [PROJECT], accounts)
    backups = private_dir(root / "backups")
    config_args = bog.extra_args.copy()
    bog.extra_args += ["-backup-dir", str(backups)]
    corpus = Path(args.corpus) / "loghub-6.0.ndjson"
    prefix = f"upgrade-probe-{uuid.uuid4().hex}"

    with (root / "acknowledged.ndjson").open("w+b") as ledger, server_cleanup(bog):
        start(bog, deadline)
        seed(bog, deadline, corpus, ledger)
        payload = backup(bog, deadline, 12)
        captured = receipt(json_object(payload, "HTTP 201 backup receipt"), "HTTP 201 backup receipt")
        expect(captured[0] == ROW_COUNT, f"HTTP 201 backup receipt to report rows={ROW_COUNT}", f"rows={captured[0]}")
        saved = None
        acknowledged = ROW_COUNT
        observed = "preparation ended before a probe completed"

        def probe_source(proc, finish):
            nonlocal saved, acknowledged, observed
            serial = 0
            while proc.poll() is None and time.monotonic() < finish:
                serial += 1
                probe = row(1, f"{prefix}-{serial:06d}", micros=serial)
                payload = encode_row(probe)
                try:
                    ingest(bog, finish, "sender", PROJECT, payload)
                    ledger.write(payload)
                    acknowledged += 1
                    body = query_probe(bog, finish, probe)
                    running = proc.poll() is None
                    hits = records(body, "probe search")
                    if hits == [probe] and running:
                        saved = probe
                    elif hits == [probe]:
                        observed = "the exact probe hit arrived after preparation ended"
                    else:
                        observed = f"{len(hits)} probe hits, first row {hits[:1]!r}"[:160]
                except JourneyFailed as exc:
                    observed = str(exc).partition("; observed ")[2]
                time.sleep(max(0, min(0.05, finish - time.monotonic())))

        receipt_path, verified = prepare(args, root, backups / "base", deadline, 22, probe_source)
        actual = receipt(verified, "prepare-upgrade receipt")
        expect(actual == captured, f"prepare-upgrade rows and recovery_point to match {captured!r}", repr(actual))
        expect(saved is not None, "a probe to receive HTTP 204 and return its exact row during preparation", observed)

        cutover = min(deadline, stop(bog) + 15)
        bog.binary = args.bog
        bog.extra_args = [*config_args, "-upgrade-receipt", str(receipt_path)]
        start(bog, cutover, maximum=15)
        hits = records(query_probe(bog, cutover, saved), "post-upgrade probe search")
        expect(hits == [saved], "the saved probe's exact timestamp and raw line after cutover",
               f"{len(hits)} probe hits, first row {hits[:1]!r}"[:160])
        fresh = encode_row(row(2, f"{prefix}-after-cutover"))
        ingest(bog, cutover, "sender", PROJECT, fresh)
        walk_deadline = stage_deadline(deadline, 22)
        ledger.write(fresh)
        acknowledged += 1
        ledger.seek(0)
        walk(bog, walk_deadline, "reader", PROJECT, 1000,
             (json.loads(line.decode("utf-8")) for line in ledger), acknowledged)


if __name__ == "__main__":
    run(journey, timeout=115, cleanup=False)
