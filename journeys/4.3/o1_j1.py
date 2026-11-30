"""Follow two application logs live and resume them in their assigned projects."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from common import PROJECTS, RAW_QUERY, configure, project_request, query_until, serving, stamp


def journey(args, bog: Bog):
    work = Path(args.workdir).resolve()
    logs = {"alpha": work / "a.log", "beta": work / "b.log"}
    rows = {
        p: [{"ts": stamp(n), "line": f"{stamp(n)} {p} app step={n}"} for n in (1, 2, 3)]
        for p in PROJECTS
    }

    def append(n):
        for project, path in logs.items():
            with path.open("a", encoding="utf-8", newline="\n") as stream:
                stream.write(rows[project][n - 1]["line"] + "\n")

    def check(n):
        query_until(bog, {p: rows[p][:n] for p in PROJECTS})

    append(1)
    configure(bog, {p: {"follow_files": [str(path)]} for p, path in logs.items()}, alpha_only=True)
    with serving(bog):
        check(1)
        append(2)
        check(2)
        status, _, _ = project_request(bog, "beta", RAW_QUERY, account="a")
        expect(status == 403, "GET /projects/beta/query as a to return HTTP 403", f"HTTP {status}")

    append(3)
    with serving(bog):
        check(3)


if __name__ == "__main__":
    run(journey, timeout=75, cleanup=False)
