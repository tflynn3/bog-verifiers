"""Fence startup with a stale receipt and preserve the newer mapping for rollback."""

import socket
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from upgrade import (account, apply_mapping, backup, check_events, command, configure, encode_row, ingest,
                     output, prepare, private_dir, remaining, row, server_cleanup, stage_deadline, start, stop)


def reject_startup(args, bog, root, config_args, receipt_path, deadline):
    address = ("127.0.0.1", bog.port)
    argv = [args.bog, "-data-dir", str(bog.data_dir), "-addr", f"{address[0]}:{address[1]}",
            *config_args, "-upgrade-receipt", str(receipt_path)]
    finish = stage_deadline(deadline, 5)
    label = "candidate with changed settings to exit 1 without listening within 5s"
    with command(argv, root) as (proc, _, stderr):
        while True:
            code = proc.poll()
            with socket.socket() as probe:
                probe.settimeout(min(0.02, remaining(finish, label)))
                expect(probe.connect_ex(address) != 0, label, "a loopback listener accepted a connection")
            if code is not None:
                break
            time.sleep(min(0.01, remaining(finish, label)))
        remaining(finish, label)
        diagnostic = output(stderr)
        expect(code == 1 and b"upgrade settings changed" in diagnostic,
               "candidate to exit 1 with 'upgrade settings changed' in stderr",
               f"exit {code}, stderr {diagnostic[:180]!r}")


def journey(args, bog: Bog):
    accounts = {
        "operator": account("operator", {"p": ["send", "search", "manage_mappings"]}),
        "backup": account("backup", {}, backup=True),
    }
    root, deadline = configure(args, bog, ["p"], accounts)
    config_args = bog.extra_args.copy()
    backups = private_dir(root / "backups")
    bog.extra_args += ["-backup-dir", str(backups)]
    retained = row(0, "local ana")

    with server_cleanup(bog):
        start(bog, deadline)
        ingest(bog, deadline, "operator", "p", encode_row(retained))
        backup(bog, deadline, 10)
        receipt_path, _ = prepare(args, root, backups / "base", deadline, 10)
        apply_mapping(bog, deadline, "operator", "p", 10)
        stop(bog)
        reject_startup(args, bog, root, config_args, receipt_path, deadline)
        start(bog, deadline)
        check_events(bog, deadline, "operator", "p", [retained])


if __name__ == "__main__":
    run(journey, timeout=90, cleanup=False)
