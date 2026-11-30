"""Reject an extra bundle file and an opaque, same-size WAL tail mutation."""

import json
import stat
import sys
from contextlib import contextmanager
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from checks import (JOURNEY_SECONDS, absent, backup, command, copy_bundle, ingest, report, row,
                    serving, work_deadline)


@contextmanager
def writable_copy(path, mode):
    permissions = stat.S_IMODE(mode)
    if permissions & stat.S_IWUSR:
        yield
    else:
        path.chmod(permissions | stat.S_IWUSR)
        try:
            yield
        finally:
            path.chmod(permissions)


def flip_tail_byte(bundle):
    tail = bundle / "bog.wal.tail"
    expected = "the copied bog.wal.tail to be a nonempty regular file"
    try:
        info = tail.lstat()
        expect(stat.S_ISREG(info.st_mode) and info.st_size > 0, expected,
               f"mode {info.st_mode:#o}, size {info.st_size}")
        with writable_copy(tail, info.st_mode), tail.open("r+b") as contents:
            offset = info.st_size // 2
            contents.seek(offset)
            byte = contents.read(1)
            expect(len(byte) == 1, expected, "no byte at the midpoint")
            contents.seek(offset)
            contents.write(bytes([byte[0] ^ 1]))
    except OSError as exc:
        expect(False, expected, repr(exc)[:160])


def reject_bundle(source, deadline, bundle, dest):
    absent(dest, "before verification")
    for name, flags in (("verify-backup", ()), ("restore-backup", ("-dest", dest))):
        stdout, stderr = command(source, deadline, name, "-backup", bundle, *flags, exit_code=1)
        label = f"bog {name} on {bundle.name}"
        expect(stderr.strip(), f"{label} to emit a stderr diagnostic", f"stderr {stderr[:100]!r}")
        for payload in (stdout, *stdout.splitlines(), stderr, *stderr.splitlines()):
            try:
                value = json.loads(payload)
            except (ValueError, RecursionError):
                continue
            expect(not isinstance(value, dict) or not {"rows", "recovery_point"} <= value.keys(),
                   f"{label} to emit no success JSON", repr(value)[:160])
        absent(dest, f"after {name} fails")


def journey(args, source: Bog):
    deadline = work_deadline(args)
    work = Path(args.workdir)
    parent = work / "backups"
    parent.mkdir(mode=0o700)
    source.extra_args.extend(("-backup-dir", str(parent)))
    with serving(source, deadline):
        ingest(source, deadline, [row(0, "app checkout req=72 detail=" + "a" * 512),
                                  row(1, "systemd ssh service started")])
        bundle, captured = backup(source, deadline, parent, "good", 2)

    extra, changed = work / "extra-file", work / "changed-tail"
    copy_bundle(bundle, extra, deadline)
    copy_bundle(bundle, changed, deadline)
    unexpected = extra / "unexpected"
    expect(not unexpected.exists() and not unexpected.is_symlink(),
           "the clean backup to have no file named unexpected", "file already present")
    with writable_copy(extra, extra.stat().st_mode), unexpected.open("xb") as contents:
        contents.write(b"x")
    flip_tail_byte(changed)

    reject_bundle(source, deadline, extra, work / "restore-extra")
    reject_bundle(source, deadline, changed, work / "restore-changed")
    stdout, _ = command(source, deadline, "verify-backup", "-backup", bundle)
    report("bog verify-backup on the original bundle", stdout, original=captured)


if __name__ == "__main__":
    run(journey, timeout=JOURNEY_SECONDS, cleanup=False)
