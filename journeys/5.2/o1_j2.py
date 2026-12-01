"""Resume shared-mode rotation in order across clean restarts."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from file_follow import A, configure_shared, poll, query, serving, write_line

B = "2026-01-02T03:04:02Z WARN pool wait=42ms"
C = "2026-01-02T03:04:02Z INFO GET /jobs status=201"
D = "2026-01-02T03:04:03Z INFO job=17 finished"


def journey(args, bog: Bog):
    deadline = args.deadline - 2
    source = Path(args.workdir).resolve() / "app.log"
    rotated = source.with_name("app.log.1")
    configure_shared(bog, source, ["api", "ops"])
    write_line(source, A)

    with serving(bog, deadline):
        poll(query, bog, deadline, [A], project="api")

    write_line(source, B, append=True)
    source.rename(rotated)
    write_line(source, C)
    with serving(bog, deadline):
        poll(query, bog, deadline, [A, B, C], project="api")
        poll(query, bog, deadline, [], project="ops")

    rotated.unlink()
    write_line(source, D, append=True)
    with serving(bog, deadline):
        poll(query, bog, deadline, [A, B, C, D], project="api")
        poll(query, bog, deadline, [], project="ops")


if __name__ == "__main__":
    run(journey, timeout=110, cleanup=False)
