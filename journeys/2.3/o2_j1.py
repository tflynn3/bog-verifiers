"""Verify a copied bundle and recover exact rows and new writes on a replacement."""

import signal
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from checks import (JOURNEY_SECONDS, KILL_SECONDS, backup, command, copy_bundle, expect_history,
                    ingest, replacement, report, restore, row, serving, start, work_deadline)


def journey(args, source: Bog):
    deadline = work_deadline(args)
    parent = Path(args.workdir) / "backups"
    parent.mkdir(mode=0o700)
    source.extra_args.extend(("-backup-dir", str(parent)))
    batch = [row(2, "job β ok "), row(1, "ssh opened"), row(2, "sent /orders/7"), row(2, "job β ok ")]
    history = [batch[1], batch[0], batch[2], batch[3]]
    with serving(source, deadline):
        ingest(source, deadline, batch)
        bundle, captured = backup(source, deadline, parent, "host", 4)

    host = Path(args.workdir) / "host"
    host.mkdir(mode=0o700)
    copied = host / "bundle"
    copy_bundle(bundle, copied, deadline)
    stdout, _ = command(source, deadline, "verify-backup", "-backup", copied)
    report("bog verify-backup", stdout, original=captured)

    restored = replacement(args, source)
    restore(source, deadline, copied, restored.data_dir, captured)
    added = row(3, "replacement started")
    with serving(restored, deadline, restored=True):
        expect_history(restored, deadline, history, count=4, limit=2)
        ingest(restored, deadline, [added])
        code = restored.kill(timeout=KILL_SECONDS)
        expect(code == -signal.SIGKILL, "the replacement to be killed and reaped immediately after HTTP 204",
               f"exit {restored.proc.returncode}")
        start(restored, deadline, restored=True)
        expect_history(restored, deadline, history + [added], count=5, limit=2)

    stdout, _ = command(source, deadline, "verify-backup", "-backup", copied)
    report("bog verify-backup after replacement writes", stdout, original=captured)


if __name__ == "__main__":
    run(journey, timeout=JOURNEY_SECONDS, cleanup=False)
