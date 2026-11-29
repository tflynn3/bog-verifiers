"""Storage fixtures and CLI assertions shared by the 1.6 journeys."""

import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

from lib import expect

PASS_PREFIX = "storage check passed:"


@contextmanager
def storage_parent(workdir, bog):
    with tempfile.TemporaryDirectory(dir=workdir) as directory:
        parent = Path(directory).resolve()
        parent.chmod(0o700)
        try:
            yield parent
        finally:
            bog.kill(timeout=5)


def check_storage(bog, data_dir, *, address=None, errors=(), exact_stdout=None):
    if address is None:
        command = [bog.binary, "-data-dir", str(data_dir), "-check-storage"]
    else:
        command = [bog.binary, "-check-storage", "-data-dir", str(data_dir), "-addr", address]
    expected_code = 1 if errors else 0
    expected = f"-check-storage on {str(data_dir)!r} to exit {expected_code} within 5s"
    with tempfile.TemporaryFile() as stdout, tempfile.TemporaryFile() as stderr:
        started = time.monotonic()
        deadline = started + 5
        process = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr)
        try:
            code = process.wait(timeout=max(0, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            process.kill()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                expect(False, expected, "command timed out and was not reaped within 5s of SIGKILL")
            expect(False, expected, "command timed out and was reaped after SIGKILL")
        finished = time.monotonic()
        stdout.seek(0)
        stderr.seek(0)
        out = stdout.read().decode("utf-8", errors="replace")
        err = stderr.read().decode("utf-8", errors="replace")

    expect(code == expected_code and finished <= deadline, expected,
           f"exit {code} after {finished - started:.3f}s, stderr {err[:200]!r}")
    if errors:
        for phrase in (str(data_dir), *errors):
            expect(phrase in err, f"-check-storage stderr to contain {phrase!r}", f"stderr {err[:200]!r}")
    elif exact_stdout is not None:
        expect(out.removesuffix("\n") == exact_stdout, f"-check-storage stdout to be one line {exact_stdout!r}",
               f"stdout {out[:200]!r}")
    else:
        expect(out.startswith(PASS_PREFIX), f"-check-storage stdout to begin {PASS_PREFIX!r}",
               f"stdout {out[:200]!r}")


def stop(bog):
    code = bog.stop(timeout=5)
    observed = f"exit {code}" if code is not None else f"already exited with status {bog.proc.returncode}"
    expect(code == 0, "Bog to exit 0 and be reaped within 5s of SIGTERM", observed)
