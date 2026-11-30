"""Import an explicit native journal into beta and resume after restart."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from common import configure, query_until, serving
from journal import journal_rows, write_journal


def journey(args, bog: Bog):
    work = Path(args.workdir).resolve()
    fixture = work / "fixture.journal"
    write_journal(work, fixture, "explicit", (1,))
    configure(bog, {"beta": {"follow_journals": [str(fixture)]}})

    with serving(bog):
        query_until(bog, {"alpha": [], "beta": journal_rows("explicit", (1,))})

    write_journal(work, fixture, "explicit", (2,))
    with serving(bog):
        query_until(bog, {"alpha": [], "beta": journal_rows("explicit", (1, 2))})


if __name__ == "__main__":
    run(journey, timeout=75, cleanup=False)
