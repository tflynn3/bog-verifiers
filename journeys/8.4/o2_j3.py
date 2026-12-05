"""Measure archive density while verifying cold and local SSH witnesses."""

import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from archive import Bog, allocated, checkpoint, cutoff_path, events_path, expect, installation, receipt, records, run, same_rows, stamp, status_is
from bench import Client, accepted, count, intake, instant, microstamp, running, shell, victoria, VL_INGEST
from density_fixture import COLD, SAMPLE, SSH_MATCH, TOTAL


def sample_witness(bog, original, projected):
    match = SSH_MATCH.search(original["line"])
    if not match:
        raise RuntimeError("invalid bundled density SSH witness")
    name, ip = match.groups()
    start, end = original["ts"], microstamp(instant(original["ts"]) + 1)
    params = {"limit": 2}
    if projected:
        params.update({"class_uid": 3002, "status_id": 1, "user.name": name})
    url = events_path(start, end, params)
    if not projected:
        url = url.replace("/events?", "/query?", 1)
    with Client(bog, 2) as client:
        code, body, _, _ = client.exchange("GET", url, time.monotonic() + 2)
    found = records(status_is((code, {}, body), 200, "density witness search")[1], "density witness")
    if projected:
        for record in found:
            event = record.pop("event", {})
            expect(isinstance(event, dict) and event.get("class_uid") == 3002 and event.get("status_id") == 1
                   and event.get("user", {}).get("name") == name and event.get("src_endpoint", {}).get("ip") == ip,
                   "SSH witness class, user, outcome and IP", repr(event)[:200])
    same_rows(found, [original], "density witness")


def batches(path, cold_index):
    with path.open("rb") as source:
        witness = []
        cold = []
        for i in range(0, COLD, 1000):
            lines = [source.readline() for _ in range(min(1000, COLD - i))]
            if i <= cold_index < i + len(lines):
                witness.append(json.loads(lines[cold_index - i]))
            cold.append(b"".join(lines))
        recent = []
        for b in range(64):
            lines = [source.readline() for _ in range(32)]
            if b == 55:
                witness.append(json.loads(lines[-1]))
            recent.append(b"".join(lines))
        if len(witness) != 2 or source.read(1) or not recent[-1].endswith(b"\n"):
            raise RuntimeError("invalid density bundle row count or witness offsets")
    return cold, recent, witness


def paced(server, recent, start, *, peer=False, sample):
    path, status = (VL_INGEST, 200) if peer else ("/ingest", 204)
    with Client(server, 3) as client:
        sampled = None
        for b, batch in enumerate(recent, 1):
            due = start + (b - 1) * .5
            time.sleep(max(0, due - time.monotonic()))
            if b == 57:
                deadline = min(due + 3, sampled + .750)
            else:
                deadline = due + 3
            ack = accepted(client, path, batch, deadline, status) / 1e9
            if b == 56:
                sampled = sample(ack, start + 56 * .5)
        return ack


def journey(args, bog: Bog):
    root = Path(os.environ.get("SLIPWAY_PARAM_BOG84_DENSITY", "/fixtures/density"))
    shell(["sha256sum", "-c", "SHA256SUMS"], 6, cwd=root)
    meta = json.loads((root / "density.json").read_text())
    if meta["hot"] != SAMPLE - 1 or not meta["clp_version"]:
        raise RuntimeError("invalid density bundle metadata")
    cold, recent, witnesses = batches(root / "density.ndjson", meta["cold"])
    baseline = (root / "prefix-19.zst").stat().st_size
    bog.extra_args.append("-ocsf=true")
    with installation(bog, "density", term=3, ready=4) as store:
        from threading import Lock
        bog.pending, bog.pending_lock = {}, Lock()
        intake(bog, cold, 8, args.deadline - 5, maximum=15)
        checkpoint(bog, COLD, 30)
        with ThreadPoolExecutor(max_workers=5) as jobs:
            def offload():
                with Client(bog, 25) as client:
                    code, body, ended, _ = client.exchange("POST", cutoff_path(stamp(86400)), start + 25)
                receipt((code, {}, body), COLD, None)
                return ended / 1e9

            start = time.monotonic()
            publication = jobs.submit(offload)

            def sample(ack, next_batch):
                expect(publication.done() and publication.result() <= ack, "offload complete by B56 ACK", "offload unfinished")
                size = allocated(bog.data_dir, timeout=max(0.001, min(ack + .100, next_batch) - time.monotonic())) + store.size()
                sampled = time.monotonic()
                expect(sampled <= ack + .100 and sampled < next_batch,
                       "disk sample within 100ms of B56 ACK before B57", f"{sampled - ack:.3f}s after ACK")
                probes.extend(jobs.submit(sample_witness, bog, item, projected)
                              for item in witnesses for projected in (False, True))
                samples.append(size)
                return sampled

            probes, samples = [], []
            paced(bog, recent, start, sample=sample)
            for job in probes:
                job.result()
    peer = victoria(args.workdir)
    vl_bytes = []
    with running(peer, kind="vl"):
        intake(peer, cold, 8, args.deadline - 5, kind="vl", maximum=15)

        def peer_sample(ack, _):
            vl_bytes.append(allocated(peer.data_dir))
            return time.monotonic()

        last = paced(peer, recent, time.monotonic(), peer=True, sample=peer_sample)
        count(peer, "vl", TOTAL, min(args.deadline - 5, last + 12))
    print(f"combined={samples[0]} zstd3={(root / 'prefix-3.zst').stat().st_size} zstd19={baseline} "
          f"CLP {meta['clp_version']}={allocated(root / 'clp')} VL={vl_bytes[0]}", file=sys.stderr)
    expect(samples[0] * 10 <= baseline * 9, "combined Bog allocation at most 90% of zstd-19 prefix",
           f"{samples[0]} versus {baseline} bytes")


if __name__ == "__main__":
    run(journey, timeout=120, cleanup=False)
