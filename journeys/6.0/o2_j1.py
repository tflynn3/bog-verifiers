"""Recover a paired shared history, live mappings and grants after a crash."""

import signal
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from upgrade import (account, apply_mapping, backup, check_events, configure, encode_row, ingest,
                     json_object, prepare, private_dir, request, row, server_cleanup, start, stop,
                     timed_path, walk)


LINES = {"a": "local ana", "b": "literal café"}


def journey(args, bog: Bog):
    accounts = {
        "sender": account("sender", {project: ["send"] for project in LINES}),
        "reader-a": account("reader-a", {"a": ["search", "export"]}),
        "reader-b": account("reader-b", {"b": ["search", "export"]}),
        "manager": account("manager", {"a": ["search", "manage_mappings"]}),
        "backup": account("backup", {}, backup=True),
    }
    root, deadline = configure(args, bog, list(LINES), accounts)
    ledger = {project: [] for project in LINES}

    def append(seconds, finish):
        for project, line in LINES.items():
            record = row(seconds, line)
            ingest(bog, finish, "sender", project, encode_row(record))
            ledger[project].append(record)

    with server_cleanup(bog):
        start(bog, deadline)
        append(2, deadline)
        stop(bog)
        additional = private_dir(root / "additional")
        backups = private_dir(root / "backups")
        paired_args = [*bog.extra_args, "-additional-data-dir", str(additional)]
        bog.extra_args = [*paired_args, "-backup-dir", str(backups)]
        start(bog, deadline)
        append(3, deadline)
        apply_mapping(bog, deadline, "manager", "a", 12)
        captured = json_object(backup(bog, deadline, 12), "HTTP 201 backup receipt")
        rows = captured.get("rows")
        expect(type(rows) is int and rows == 4, "HTTP 201 backup receipt to report rows=4", f"rows={rows!r}")
        receipt_path, _ = prepare(args, root, backups / "base", deadline, 12)
        append(1, deadline)
        append(1, deadline)
        cutover = min(deadline, stop(bog, signal.SIGKILL) + 15)

        bog.binary = args.bog
        bog.extra_args = [*paired_args, "-upgrade-receipt", str(receipt_path)]
        start(bog, cutover, maximum=15)
        append(4, cutover)
        for project, rows in ledger.items():
            rows.sort(key=lambda record: record["ts"])
            walk(bog, deadline, f"reader-{project}", project, 2, rows, 5)
        check_events(bog, deadline, "reader-a", "a", ledger["a"])
        for route in ("query", "export"):
            request(bog, deadline, "reader-a", "GET", timed_path("b", route), 403)
        request(bog, deadline, "sender", "GET", timed_path("a", "query"), 403)


if __name__ == "__main__":
    run(journey, timeout=115, cleanup=False)
