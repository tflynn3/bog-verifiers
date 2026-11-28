"""Read an empty database's visible health, disk, and memory status."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from checks import (ALLOCATED, AVAILABLE, HEALTH, MEMORY_BYTES, RATIO, RSS, RSS_BUDGET, WRITE,
                    StatusBrowser, allocated_bytes, byte_count, deadline, memory, remaining,
                    serving, status_fields)


def journey(args, bog: Bog):
    with serving(args, bog):
        until = deadline(args, 8)
        with StatusBrowser(args, bog, until) as browser:
            snapshot = browser.load(until)
            rss = memory(bog.proc, "VmRSS") * 1024
            fields = status_fields(snapshot)
            for label, wanted in ((HEALTH, "Online"), (WRITE, "Ready"), (RATIO, "No checkpoint yet")):
                actual = fields.get(label)
                expect(actual == wanted, f"{label} to read {wanted!r}", repr(actual))
            budget = fields.get(RSS_BUDGET)
            expect(byte_count(budget) == MEMORY_BYTES, f"{RSS_BUDGET} to read {MEMORY_BYTES}", repr(budget))
            shown = byte_count(fields.get(RSS))
            expect(shown is not None and 0 < shown <= MEMORY_BYTES,
                   f"{RSS} to be positive and at most {MEMORY_BYTES}", repr(fields.get(RSS)))
            expect(abs(shown - rss) <= 8 * 1024**2,
                   f"{RSS} to be within 8 MiB of VmRSS ({rss} bytes)", f"{shown} bytes")
            allocated = allocated_bytes(bog, until)
            expect(byte_count(fields.get(ALLOCATED)) == allocated,
                   f"{ALLOCATED} to equal du ({allocated} bytes)", repr(fields.get(ALLOCATED)))
            expect((byte_count(fields.get(AVAILABLE)) or 0) > 0,
                   f"{AVAILABLE} to be positive", repr(fields.get(AVAILABLE)))
            remaining(until, "the Database status and du checks to finish within 8s")


if __name__ == "__main__":
    run(journey, timeout=30, cleanup=False)
