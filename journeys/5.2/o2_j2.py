"""Restore a missing standalone follower's original file and clear its status error."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from file_follow import A, follow_errors, missing_file, poll, query, serving, write_line

B = "2026-01-02T03:04:02Z WARN queued job=17"
C = "2026-01-02T03:04:03Z INFO GET /jobs status=200"


def journey(args, bog: Bog):
    deadline = args.deadline - 2
    root = Path(args.workdir).resolve()
    source_dir, holding_dir = root / "source", root / "holding"
    source_dir.mkdir(mode=0o700)
    holding_dir.mkdir(mode=0o700)
    source, held = source_dir / "app.log", holding_dir / "app.log"
    write_line(source, A)
    bog.extra_args = ["-follow-file", str(source)]

    with serving(bog, deadline):
        poll(query, bog, deadline, [A])

    write_line(source, B, append=True)
    source.rename(held)
    with serving(bog, deadline):
        poll(follow_errors, bog, deadline, [missing_file(source)])
        poll(query, bog, deadline, [A])

    held.rename(source_dir / "app.log.1")
    write_line(source, C)
    with serving(bog, deadline):
        poll(query, bog, deadline, [A, B, C])
        poll(follow_errors, bog, deadline, [])


if __name__ == "__main__":
    run(journey, timeout=110, cleanup=False)
