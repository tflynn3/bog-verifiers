"""Write native journal fixtures with the real systemd tool."""

import shutil
import subprocess
import time

from common import kill_group, stamp

BOOT_ID = "1" * 32
MACHINE_ID = "2" * 32
REALTIME = 1767312000000000


def journal_rows(kind, numbers):
    return [{"ts": stamp(n), "line": f"{kind} journal record {n}"} for n in numbers]


def write_journal(work, path, kind, numbers):
    for tool in ("journalctl", "systemd-journal-remote"):
        if shutil.which(tool) is None:
            raise RuntimeError(f"bundled {tool} is missing from PATH")
    export = "".join(
        f"__REALTIME_TIMESTAMP={REALTIME + n * 1000000}\n"
        f"__MONOTONIC_TIMESTAMP={n * 1000000}\n"
        f"_BOOT_ID={BOOT_ID}\n"
        f"MESSAGE={kind} journal record {n}\n\n"
        for n in numbers
    ).encode("utf-8")
    previous = path.stat() if path.exists() else None
    deadline = time.monotonic() + 4
    log_path = work / "journal-writer.log"
    with log_path.open("wb") as log:
        proc = subprocess.Popen(
            ["systemd-journal-remote", "--split-mode=none", f"--output={path}", "-"],
            stdin=subprocess.PIPE, stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
        )
        try:
            proc.communicate(export, timeout=max(0, deadline - time.monotonic()))
        except subprocess.TimeoutExpired as exc:
            raise RuntimeError("journal writer did not exit and reap within 4s") from exc
        finally:
            proc.stdin.close()
            if proc.returncode is None:
                kill_group(proc)
    if proc.returncode != 0 or not path.is_file():
        diagnostic = " ".join(log_path.read_text(errors="replace").split())[-240:]
        raise RuntimeError(f"journal writer exited {proc.returncode} for {path.name}: {diagnostic}")
    if time.monotonic() > deadline:
        raise RuntimeError("journal writer did not exit and reap within 4s")
    if previous is not None and not path.stat().samestat(previous):
        raise RuntimeError(f"journal writer replaced {path.name} instead of appending in place")
