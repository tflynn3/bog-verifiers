"""Check allocated disk and raw-query latency while writes continue."""

import re
import subprocess
import threading
import time
from contextlib import contextmanager
from itertools import islice
from pathlib import Path

from contract import (Client, bundled, check_row, checkpoint, encode, expect, launch, p95, records,
                      remaining, route, run, running)
from fixture import PREFIXES, SEED, TOTAL, archive

BATCH = 1000
PEAK_KIB = 96 * 1024


def check_peak(pid, *, required=True):
    try:
        with Path(f"/proc/{pid}/status").open() as status:
            for line in status:
                if line.startswith("VmHWM:"):
                    _, value, units = line.split()
                    if units != "kB":
                        raise RuntimeError(f"unexpected VmHWM units {units!r}")
                    expect(0 < int(value) <= PEAK_KIB if required else int(value) <= PEAK_KIB,
                           "Bog VmHWM at most 96 MiB", f"{value} KiB")
                    return
    except (ProcessLookupError, FileNotFoundError):
        pass
    expect(not required, "Bog to report VmHWM while running", "VmHWM unavailable")


@contextmanager
def watch_memory(bog):
    if not Path("/proc/self/status").is_file():
        raise RuntimeError("Linux /proc is required for the VmHWM check")
    done = threading.Event()

    def watch():
        while not done.is_set():
            proc = bog.proc
            if proc is not None and proc.poll() is None:
                try:
                    check_peak(proc.pid, required=False)
                except Exception:
                    try:
                        proc.kill()
                    except ProcessLookupError:
                        pass
                    raise
            done.wait(0.02)

    watcher = launch(watch)
    try:
        yield
    finally:
        done.set()
        watcher.result()


def fixture_rows(stream):
    for i, line in enumerate(stream):
        if not line.endswith(b"\n"):
            raise RuntimeError(f"fixture row {i} missing LF")
        yield i // 3, line[:-1].decode()


def batch(rows):
    result = list(islice(rows, BATCH))
    if len(result) != BATCH:
        raise RuntimeError("bundled fixture ended within a batch")
    return result


def probe(client, wanted, deadline, *, reuse=False):
    ms = wanted[0][0]
    path = route("/query", ms, ms + 1, limit=1000)
    data, _, sent, received = client.exchange("GET", path, deadline, reuse=reuse)
    for record, row in zip(records(data, len(wanted), path), wanted):
        check_row(record, row, path)
    return sent, received


def pause_after(sent, deadline):
    delay = sent + 0.250 - time.monotonic()
    if delay > 0:
        expect(delay < remaining(deadline, "live POST spacing within the 110s workload"),
               "live POST spacing within the 110s workload", "fewer than 250ms available")
        time.sleep(delay)


def live_pair(reader, writer, rows, windows, previous_post, deadline):
    body = encode(rows)
    pause_after(previous_post, deadline)
    gate = threading.Barrier(2)

    def synchronize():
        action = "even POST and first timed GET to start together"
        try:
            gate.wait(timeout=min(3, remaining(deadline, action)))
        except threading.BrokenBarrierError:
            expect(False, action, "client synchronization timed out")

    def post_even():
        synchronize()
        return writer.post(body, deadline)

    future = launch(post_even)
    exchanges = [[], []]

    def read_pair():
        for window, timings in zip(windows, exchanges):
            timings.append(probe(reader, window, deadline, reuse=True))

    synchronize()
    for _ in range(19):
        read_pair()
    while not future.done():
        read_pair()
    post_start, ack = future.result()
    read_pair()

    expect(any(start < ack and post_start < end for timings in exchanges for start, end in timings),
           "timed GET and even POST to overlap", "disjoint request intervals")
    expect(ack < exchanges[-1][-1][0], "even POST 204 before the final timed GET", "late ACK")
    for window, timings in zip(windows, exchanges):
        latency = p95([end - start for start, end in timings])
        expect(latency <= 0.001, f"/query p95 at fixture millisecond {window[0][0]} at most 1ms",
               f"{latency * 1000:.3f}ms")
    return post_start


def comparators(zstd, corpus):
    sizes = {}
    for count, expected in PREFIXES.items():
        path = str(archive(corpus, count))
        metadata = subprocess.check_output([str(zstd), "--list", "-v", path], timeout=3)
        size = re.search(rb"^Decompressed Size: .* \((\d+) B\)$", metadata, re.MULTILINE)
        if size is None or int(size[1]) != expected:
            observed = int(size[1]) if size else "unknown"
            raise RuntimeError(f"{count}-row fixture expected {expected} raw bytes; observed {observed}")
        sizes[count] = int(subprocess.check_output(["stat", "-c", "%s", path], timeout=3))
    return sizes


def journey(args, bog):
    zstd = bundled("7.3-bin/zstd")
    corpus = Path(args.corpus)
    sizes = comparators(zstd, corpus)
    bog.extra_args = ["-ocsf=true"]
    with subprocess.Popen([str(zstd), "-dc", str(archive(corpus, TOTAL))],
                          stdout=subprocess.PIPE) as fixture:
        try:
            rows = fixture_rows(fixture.stdout)
            first = batch(rows)
            oldest = first[:3]
            started = time.monotonic()
            deadline = started + 110
            with watch_memory(bog), running(bog, deadline), Client(bog, 3) as writer, Client(bog, 3) as reader:
                writer.post(encode(first), started + 95)
                for _ in range(BATCH, SEED, BATCH):
                    writer.post(encode(batch(rows)), started + 95)
                checkpoint(reader, started + 95, SEED, archived=True)

                last_post = float("-inf")
                for count, compressed in sizes.items():
                    odd = batch(rows)
                    pause_after(last_post, deadline)
                    odd_post, _ = writer.post(encode(odd), deadline)
                    penultimate = odd[-1][0] - 1
                    recent = [row for row in odd if row[0] == penultimate]
                    windows = (oldest, recent)
                    for window in windows:
                        probe(reader, window, deadline)
                    last_post = live_pair(reader, writer, batch(rows), windows, odd_post, deadline)
                    try:
                        result = subprocess.run(["du", "-s", "-B1", str(bog.data_dir)], capture_output=True,
                                                timeout=min(3, remaining(deadline, "disk allocation check")))
                    except subprocess.TimeoutExpired:
                        expect(False, "du to measure allocated bytes within 3s", "timed out")
                    expect(result.returncode == 0 and result.stdout,
                           "du to report database allocated bytes", repr(result.stderr[:150]))
                    allocated = int(result.stdout.split()[0])
                    expect(allocated * 10 <= compressed * 9,
                           f"allocated bytes at {count} rows at most 90% of the {compressed}-byte zstd archive",
                           f"{allocated} bytes")
                    check_peak(bog.proc.pid)
                if next(rows, None) is not None or fixture.wait(timeout=1) != 0:
                    raise RuntimeError("bundled fixture did not end cleanly after 2010000 rows")
                remaining(deadline, "disk and latency checks to finish within 110s of launch")
        finally:
            if fixture.poll() is None:
                fixture.kill()


if __name__ == "__main__":
    run(journey, cleanup=False)
