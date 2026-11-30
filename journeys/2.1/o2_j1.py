"""Import a local journal and app log, follow the journal, and resume after restart."""

import shutil
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from follow import append, file_row, kill_remaining, live_tail, next_row, query_until, start, stop

APP = "2026-01-02T00:00:01Z api deploy=d42 ready"
MESSAGES = ["Started café.service" + "  ", "Lost carrier on eth0", "Lease restored on eth0"]


def send_record(writer, index):
    record = (
        f"_BOOT_ID={'1' * 32}\n"
        f"_MACHINE_ID={'2' * 32}\n"
        f"__REALTIME_TIMESTAMP={1767312000123456 + 2000000 * index}\n"
        f"__MONOTONIC_TIMESTAMP={1000000 + 2000000 * index}\n"
        f"MESSAGE={MESSAGES[index]}\n\n"
    ).encode("utf-8")
    if writer.stdin.write(record) != len(record):
        raise RuntimeError(f"short write for journal export record {index}")


def wait_for_journal(path, writer, deadline):
    while (remaining := deadline - time.monotonic()) > 0:
        if writer.poll() is not None:
            raise RuntimeError(f"journal writer exited with status {writer.returncode} before creating {path.name}")
        if path.is_file():
            return
        time.sleep(min(0.05, remaining))
    raise RuntimeError(f"journal writer did not create {path.name} within 5s")


def journey(args, bog: Bog):
    for tool in ("journalctl", "systemd-journal-remote"):
        if not shutil.which(tool):
            raise RuntimeError(f"bundled {tool} is missing from PATH")
    work = Path(args.workdir).resolve()
    journal = work / "source.journal"
    app_log = work / "app.log"
    bog.extra_args = ["-follow-journal", "-journal-file", str(journal), "-follow-file", str(app_log)]
    journal_rows = [(f"2026-01-02T00:00:{2 * i:02d}.123456Z", line) for i, line in enumerate(MESSAGES)]
    initial = [journal_rows[0], file_row(APP)]
    updated = initial + [journal_rows[1]]

    with (work / "journal-writer.log").open("wb") as log:
        writer = subprocess.Popen(
            ["systemd-journal-remote", "--split-mode=none", f"--output={journal}", "-"],
            stdin=subprocess.PIPE, stdout=log, stderr=subprocess.STDOUT, bufsize=0, start_new_session=True,
        )
    try:
        send_record(writer, 0)
        wait_for_journal(journal, writer, time.monotonic() + 5)
        append(app_log, APP + "\n")
        start(bog, first=True)
        query_until(bog, initial, time.monotonic() + 10)
        with live_tail(bog) as tail:
            send_record(writer, 1)
            deadline = time.monotonic() + 10
            next_row(tail, journal_rows[1], deadline)
            query_until(bog, updated, deadline)
        stop(bog)

        send_record(writer, 2)
        start(bog)
        query_until(bog, updated + [journal_rows[2]], time.monotonic() + 10)
        stop(bog)

        writer.stdin.close()
        writer.wait(timeout=5)
    finally:
        try:
            kill_remaining(bog.proc, writer if writer.returncode is None else None)
        finally:
            writer.stdin.close()


if __name__ == "__main__":
    run(journey, timeout=100, cleanup=False)
