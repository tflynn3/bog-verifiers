"""Search recovered history and walk a stable browser result set."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from support import CLEANUP_LIMIT, Browser, ingest, serving, start_bog, stop_bog, timestamp


def journey(args, bog: Bog):
    edge = 'ERR <b>edge</b> "é"'
    first_page = [(0, "ERR start"), (2, edge)]
    original = (2, "ERR app req=7")
    appended = (2, "ERR app req=8")
    bog.extra_args.extend(["-query-max-response-bytes", "140"])
    with serving(args, bog):
        ingest(args, bog, [
            (2, edge), (0, "ERR start"), original, (3, "err lower"),
            (4, "INFO /health"), (5, "ERR end"), (1, "WARN boot"),
        ], 361)
        stop_bog(args, bog)
        start_bog(args, bog)
        with Browser(args, bog) as page:
            page.open()
            page.fill("Start (UTC)", timestamp(0))
            page.fill("End (UTC)", timestamp(5))
            page.fill("Contains", "ERR")
            page.click("Search")
            page.results("first search page", first_page, next_enabled=True)

            ingest(args, bog, [appended], 53)
            page.click("Next")
            page.results("original search continuation", [original], next_enabled=False)

            page.click("Search")
            page.results("fresh search first page", first_page, next_enabled=True)
            page.click("Next")
            page.results("fresh search continuation", [original, appended])

            page.fill("Contains", "absent")
            page.click("Search")
            page.results("search for absent", [], status="No results")


if __name__ == "__main__":
    run(journey, timeout=CLEANUP_LIMIT, cleanup=False)
