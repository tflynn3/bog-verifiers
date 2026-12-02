"""Monitor the RC's high-water resident memory from Linux /proc."""

import threading
from contextlib import contextmanager
from pathlib import Path

from lib import expect


@contextmanager
def watch_peak(bog, limit_mib):
    if not Path("/proc/self/status").is_file():
        raise RuntimeError("Linux /proc is required for the RC memory check")
    done = threading.Event()
    failures = []

    def sample():
        if bog.proc is None:
            return False
        try:
            status = Path(f"/proc/{bog.proc.pid}/status").read_text()
        except FileNotFoundError:
            return False
        for line in status.splitlines():
            if line.startswith("VmHWM:"):
                _, amount, unit = line.split()
                if unit != "kB":
                    raise RuntimeError(f"unexpected VmHWM unit {unit!r}")
                expect(int(amount) <= limit_mib * 1024, f"RC VmHWM at most {limit_mib} MiB", f"{amount} KiB")
                return True
        return False

    def monitor():
        while not done.is_set():
            try:
                sample()
            except Exception as exc:
                failures.append(exc)
                try:
                    bog.proc.kill()
                except ProcessLookupError:
                    pass
                return
            done.wait(0.02)

    watcher = threading.Thread(target=monitor, daemon=True)
    watcher.start()
    try:
        yield
        expect(sample(), "RC to expose VmHWM in /proc/PID/status", "no VmHWM sample")
    finally:
        done.set()
        watcher.join()
        if failures:
            raise failures[0]
