"""Check OCSF-enabled disk allocation and compare raw search with zstd/ripgrep."""

import os
import subprocess
import time
from contextlib import closing
from pathlib import Path

from contract import (Bog, PairedQueries, allocated_bytes, bundled, check_rows, connection, encode, exchange, expect,
                      p95, raw_query, remaining, run, running, seed, wait_count)
from fixture import COUNT, marker, raw_row


def cases():
    for j in range(1, 17):
        yield "hit", marker(j), [raw_row(997 * j)]
        yield "miss", marker(j + 128), []


def load(server, deadline, *, replay=False):
    samples = {"hit": [], "miss": []}
    with running(server, deadline), closing(connection(server)) as intake:
        seed(intake, deadline)
        wait_count(intake, deadline, "/checkpointz", COUNT)
        expect(remaining(deadline, "2s idle before measuring allocation") > 2,
               "2s idle before measuring allocation", "insufficient time")
        time.sleep(2)
        allocated = allocated_bytes(server, deadline)
        if replay:
            with closing(connection(server)) as reader:
                exchange(reader, deadline, "GET", "/ready")
                pairs = PairedQueries(intake, reader, deadline)
                for index, (kind, text, wanted) in enumerate(cases()):
                    first = COUNT + index * 100
                    batch = encode(raw_row(i) for i in range(first, first + 100))
                    _, body, elapsed = pairs.query(raw_query(0, COUNT, contains=text), batch)
                    check_rows(body, wanted, f"candidate /query {kind} {text!r}")
                    samples[kind].append(elapsed)
    return allocated, samples


def compress(zstd, workdir, deadline):
    source = workdir / "originals.log"
    archive = workdir / "originals.log.zst"
    with source.open("wb") as stream:
        for i in range(COUNT):
            if i % 500 == 0:
                remaining(deadline, "originals to be generated within the journey deadline")
            stream.write(raw_row(i)[1].encode() + b"\n")
    try:
        subprocess.run([zstd, "-q", "-19", str(source), "-o", str(archive)], check=True,
                       timeout=remaining(deadline, "zstd -19 to finish within the journey deadline"))
    except subprocess.TimeoutExpired:
        expect(False, "zstd -19 to finish within the journey deadline", "compression timed out")
    return archive


def replay_rg(rg, archive, deadline):
    env = dict(os.environ, PATH=f"{rg.parent}:{os.environ.get('PATH', '')}")
    env.pop("RIPGREP_CONFIG_PATH", None)
    samples = {"hit": [], "miss": []}
    for kind, text, wanted in cases():
        timeout = min(2, remaining(deadline, "ripgrep replay to finish within the journey deadline"))
        start = time.perf_counter_ns()
        try:
            result = subprocess.run([rg, "-zF", "--", text, str(archive)], capture_output=True,
                                    stdin=subprocess.DEVNULL, env=env, timeout=timeout)
        except subprocess.TimeoutExpired:
            expect(False, f"ripgrep {kind} {text!r} to complete within 2s", "command timed out")
        elapsed = time.perf_counter_ns() - start
        expect(elapsed <= timeout * 1e9, f"ripgrep {kind} {text!r} to complete within 2s",
               f"{elapsed / 1e9:.3f}s elapsed")
        rc, stdout = (0, wanted[0][1].encode() + b"\n") if wanted else (1, b"")
        expect((result.returncode, result.stdout) == (rc, stdout),
               f"ripgrep {kind} {text!r} to exit {rc} with stdout {stdout!r}",
               f"exit {result.returncode}, stdout {result.stdout[:150]!r}, stderr {result.stderr[:150]!r}")
        samples[kind].append(elapsed)
    return samples


def journey(args, bog: Bog):
    zstd, rg = bundled("7.3-bin/zstd"), bundled("7.3-bin/rg")
    archive = compress(zstd, Path(args.workdir), args.deadline - 6)
    baseline = Bog(bundled("bog-v8.1.0"), args.workdir, name="v8.1", extra_args=["-ocsf=true"])
    bog.extra_args.append("-ocsf=true")
    deadline = args.deadline - 6
    prior, _ = load(baseline, deadline)
    candidate, samples = load(bog, deadline, replay=True)
    expect(candidate * 100 <= prior * 105, "candidate allocation at most 105% of Bog v8.1.0",
           f"candidate {candidate} bytes, v8.1.0 {prior} bytes")
    comparators = replay_rg(rg, archive, args.deadline)
    for kind, series in samples.items():
        elapsed, peer = p95(series), p95(comparators[kind])
        expect(elapsed < peer, f"candidate {kind} p95 faster than ripgrep",
               f"candidate {elapsed / 1e6:.3f} ms, ripgrep {peer / 1e6:.3f} ms")


if __name__ == "__main__":
    run(journey, timeout=115, cleanup=False)
