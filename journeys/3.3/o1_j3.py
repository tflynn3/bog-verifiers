"""A registered volume pair refuses to serve with a missing or replaced directory."""

import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, free_port, run
from checks import expect_query, failed_start, ingest, private_directory, row, serving


X = row(1, "api[21] request=41 route=/health status=200")
Y = row(2, "worker[32] queue=mail job=71 delivered")


def journey(args, bog: Bog):
    primary = bog.data_dir = private_directory(args.workdir, "A")
    extra = private_directory(args.workdir, "B")
    pair = ["-additional-data-dir", str(extra)]

    with serving(args, bog) as deadline:
        ingest(bog, deadline, X)

    bog.port = free_port()
    bog.extra_args = pair
    with serving(args, bog) as deadline:
        ingest(bog, deadline, Y)

    for directory in (primary, extra):
        label = f"startup with only -data-dir {directory}"
        stderr = failed_start(args, bog, directory, [], label)
        expect("multi-volume" in stderr and str(directory) in stderr,
               f"{label} to report 'multi-volume' and the specified path on stderr", repr(stderr)[:220])

    saved = extra.with_name("B-original")
    extra.rename(saved)
    try:
        stderr = failed_start(args, bog, primary, pair, "startup with B absent")
        expect(str(extra) in stderr, f"startup with B absent to identify {extra} on stderr", repr(stderr)[:220])
        if extra.exists() or extra.is_symlink():
            extra.rename(extra.with_name("B-created"))

        extra.mkdir(mode=0o700)
        stderr = failed_start(args, bog, primary, pair, "startup with an empty replacement B")
        expect(str(extra) in stderr, f"startup with replacement B to identify {extra} on stderr", repr(stderr)[:220])
        shutil.rmtree(extra)
    finally:
        # Preserve a rejection if a bad launch wrote files into the replacement.
        if extra.exists() or extra.is_symlink():
            extra.rename(extra.with_name("B-replacement"))
        saved.rename(extra)

    bog.port = free_port()
    with serving(args, bog) as deadline:
        expect_query(bog, deadline, [X, Y])


if __name__ == "__main__":
    run(journey, timeout=100, cleanup=False)
