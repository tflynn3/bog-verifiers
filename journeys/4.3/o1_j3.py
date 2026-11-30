"""Import and follow the isolated default local native journal in alpha."""

import os
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from common import configure, query_until, serving
from journal import MACHINE_ID, journal_rows, write_journal


def journey(args, bog: Bog):
    work = Path(args.workdir).resolve()
    fixture = Path("/var/log/journal") / MACHINE_ID / "system.journal"
    if Path("/etc/machine-id").read_text().strip() != MACHINE_ID:
        raise RuntimeError("bundled default journal machine ID is missing")
    if not fixture.is_file() or not os.access(fixture, os.R_OK | os.W_OK):
        raise RuntimeError("bundled default system.journal is not readable and writable")
    if not os.access(fixture.parent, os.R_OK | os.W_OK | os.X_OK):
        raise RuntimeError("bundled default journal directory is not accessible and writable")
    seed = work / "default-journal-seed"
    shutil.copyfile(fixture, seed)
    configure(bog, {"alpha": {"follow_journal": True}})

    try:
        with serving(bog):
            query_until(bog, {"alpha": journal_rows("default", (1,)), "beta": []})
            write_journal(work, fixture, "default", (2, 3))
            query_until(bog, {"alpha": journal_rows("default", (1, 2, 3)), "beta": []})
    finally:
        shutil.copyfile(seed, fixture)


if __name__ == "__main__":
    run(journey, timeout=60, cleanup=False)
