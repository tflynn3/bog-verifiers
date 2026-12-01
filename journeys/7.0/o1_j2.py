"""Find changes after restart despite stable high-cardinality background shapes."""

from shared import changes, configure, ingest, row, serving
from findings import Finding, check_findings
from lib import Bog, run


def background():
    for w in (0, 1):
        for j in range(1, 501):
            ip = f"10.{w}.{j // 250}.{1 + j % 250}"
            clock = f"00:{w:02d}:{j // 10:02d}"
            x = f"{2654435761 * (500 * w + j):016x}"
            lines = (
                f'{ip} - - [02/Jan/2026:{clock} +0000] "GET /assets/{x} HTTP/1.1" 200 {j}',
                f"Jan 2 {clock} lab sshd[{j}]: Accepted password for batch from {ip} port {j} ssh2",
                f"INFO dfs.DataNode: Served block blk_{j} to /{ip}",
                f"cache object stored id={x} size={j}",
            )
            for line in lines:
                yield row(60 * w + j / 10, line)


def journey(args, bog: Bog):
    configure(args, bog, ["svc"], {"op": {"svc": ["send", "search"]}})
    abandoned = [row(s, f"WARN dfs.FSNamesystem: Abandoned block blk_{s}") for s in (51, 65, 66, 67, 68, 69)]
    election = [row(s, f"db primary election failed term={s}") for s in range(70, 75)]
    with serving(args, bog):
        ingest(args, bog, "svc", "op", [*background(), *abandoned, *election])

    with serving(args, bog, restart=True):
        check_findings(changes(args, bog, "op"), {"svc"}, (
            Finding("Abandoned block", "Rising", (1, 5), (("svc", 1, 5, 65),)),
            Finding("primary election failed", "New", (0, 5), (("svc", 0, 5, 70),)),
        ))


if __name__ == "__main__":
    run(journey, timeout=90, cleanup=False)
