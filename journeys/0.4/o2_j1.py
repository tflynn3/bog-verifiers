"""Observe accepted rows and server shutdown in one live browser tab."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from support import CLEANUP_LIMIT, Browser, ingest, serving, stop_bog


def journey(args, bog: Bog):
    deployed = [(8, "INFO deploy id=42")] * 2
    ready = (7, "GET /ready from 192.0.2.9")
    with serving(args, bog):
        ingest(args, bog, [(9, "INFO already stored")], 59)
        with Browser(args, bog) as page:
            page.open()
            page.click("Live tail")
            page.results("new live tail", [], status="Live")

            ingest(args, bog, deployed, 114)
            page.results("live tail after duplicate ingest", deployed)

            ingest(args, bog, [(8, "ERR rejected")], 55, status=400, suffix=b"{}\n")
            ingest(args, bog, [ready], 65)
            page.results("live tail after older timestamp arrives", [*deployed, ready], status="Live")

            stop_bog(args, bog)
            page.status("Disconnected")


if __name__ == "__main__":
    run(journey, timeout=CLEANUP_LIMIT, cleanup=False)
