"""Observe frozen Bog 8.3 intake replays without changing their workload."""

import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import shutil
import subprocess
import sys


JOURNEY = "bog/8.3/O1/J1"
J3 = "bog/8.3/O1/J3"
PHASE = "BOG83_INTAKE "
PRIOR_REVISION = "aec6c294dcf4f4ade473842e3984bd848f25a26d"
VICTORIA = "victoria-logs-1.55.0"
BATCH_ROWS = 1000
PREFIX = "BOG83_J1_REFUSAL "
HTTP_FAILURE = re.compile(r"^expected POST (\S+) to return .*; observed HTTP (\d+), body (.*)$")
DENOMINATORS = {
    "victoria": ["victoria_rows_per_second", "bog_v8_2_rows_per_second", "bog_v8_2_allocated_bytes"],
    "bog_v8_2": ["bog_v8_2_rows_per_second", "bog_v8_2_allocated_bytes"],
    "candidate": [],
}


def update_digest(digest, stream):
    for chunk in iter(lambda: stream.read(1024 * 1024), b""):
        digest.update(chunk)


def executable(path, *, go=True):
    if not path.is_file() or not os.access(path, os.X_OK):
        raise ValueError(f"missing executable {path}")
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        update_digest(digest, stream)
    info = (subprocess.check_output(["go", "version", "-m", str(path)], text=True,
                                    stderr=subprocess.PIPE, timeout=5) if go else "")
    settings = dict(line.strip()[6:].split("=", 1) for line in info.splitlines()
                    if line.strip().startswith("build\tvcs.") and "=" in line)
    return {"path": str(path), "sha256": digest.hexdigest(), "git_revision": settings.get("vcs.revision"),
            "vcs_modified": settings.get("vcs.modified")}


def cpu_stats():
    """Read visible cgroup CPU counters, including any visible ancestor quotas."""
    try:
        memberships = Path("/proc/self/cgroup").read_text().splitlines()
    except OSError:
        return {}
    stats = {}
    for entry in memberships:
        _, controllers, member = entry.split(":", 2)
        if controllers and "cpu" not in controllers.split(","):
            continue
        roots = [Path("/sys/fs/cgroup") / name for name in
                 (("cpu", "cpu,cpuacct", "cpuacct,cpu") if controllers else ("",))]
        for root in roots:
            leaf = root / member.lstrip("/")
            for directory in (leaf, *(parent for parent in leaf.parents if parent.is_relative_to(root))):
                try:
                    fields = (directory / "cpu.stat").read_text().splitlines()
                except OSError:
                    continue
                stats[str(directory)] = {key: int(value) for key, value in map(str.split, fields)}
                for quota in ("cpu.max", "cpu.cfs_quota_us", "cpu.cfs_period_us"):
                    try:
                        stats[str(directory)][quota] = (directory / quota).read_text().strip()
                    except OSError:
                        pass
    return stats


def environment(host, workdir, procs):
    try:
        output = subprocess.check_output(
            ["findmnt", "-J", "-o", "FSTYPE,SOURCE,TARGET", "--target", str(workdir)],
            text=True, timeout=3)
        mount = json.loads(output)["filesystems"][0]
    except (OSError, ValueError, KeyError, IndexError, subprocess.SubprocessError):
        mount = None
    procs = procs or ""
    return {"host": host, "workdir": str(workdir), "mount": mount,
            "gomaxprocs": int(procs) if procs.isdecimal() and int(procs) > 0 else None,
            "gomaxprocs_env": procs or None, "godebug": os.environ.get("GODEBUG"),
            "affinity_cpu_count": len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None,
            "image_digest": (os.environ.get("BOG_VERIFIER_IMAGE_DIGEST")
                             or os.environ.get("SLIPWAY_PARAM_BOG83_IMAGE_DIGEST"))}


def emit(prefix, **record):
    print(prefix + json.dumps(record, sort_keys=True), file=sys.stderr, flush=True)


def identify(script, binary, evidence):
    baseline = script.parents[2] / "bog-v8.2.0"
    prior = evidence["bog_v8_2"] = dict(executable(baseline), role="comparator", version="v8.2.0")
    if prior["git_revision"] != PRIOR_REVISION or prior["vcs_modified"] != "false":
        raise ValueError(f"{baseline} must be built from clean revision {PRIOR_REVISION}; "
                         f"found {prior['git_revision']}, vcs.modified={prior['vcs_modified']}, "
                         f"sha256={prior['sha256']}")
    evidence["candidate"] = dict(executable(Path(binary)), role="candidate")
    victoria = shutil.which(VICTORIA)
    if victoria is None:
        raise ValueError(f"missing executable {VICTORIA}")
    evidence["victoria"] = dict(executable(Path(victoria)), role="comparator", version="v1.55.0")


def identify_j3(binary, evidence):
    for name, path, version in (
        ("candidate", str(binary), None),
        ("victoria", shutil.which(VICTORIA), "v1.55.0"),
        ("sqlite", shutil.which("sqlite3"), "3.40.1"),
    ):
        try:
            if path is None:
                raise ValueError(f"{name} executable missing")
            evidence[name] = dict(executable(Path(path), go=name != "sqlite"), version=version)
        except (OSError, ValueError, subprocess.SubprocessError) as exc:
            evidence[name] = {"identity_error": str(exc)}


def phases(stderr, journey_id):
    responders = ("victoria", "candidate", "sqlite" if journey_id == J3 else "bog_v8_2")
    evidence = {name: {"rows_per_second": None, "receipt_count": None} for name in responders}
    if isinstance(stderr, bytes):
        stderr = stderr.decode(errors="replace")
    for line in (stderr or "").splitlines():
        if line.startswith(PHASE):
            record = json.loads(line[len(PHASE):])
            evidence[record.pop("responder")] = record
    return evidence


def admission_stage(responder, status, body):
    if responder == "victoria":
        return None
    if status == 503 and body == repr(b"busy\n"):
        # Both Bog admission guards emit this response.
        return "ingest admission (handler slots or byte reservation)"
    if status == 413 and body == repr(b"batch too large\n"):
        return "batch size check"
    return None


def observe(script, args):
    sys.path[:0] = [str(script.parent), str(Path(__file__).resolve().parents[1] / "journeys" / "8.3")]
    import contract

    intake = contract.http_intake
    accepted = contract.accepted
    j3 = args[args.index("--journey") + 1] == J3
    fixture_digest = None
    fixture_source_sha256 = None
    if j3:
        try:
            fixture_source_sha256 = Path("/fixtures/mixed-loghub.ndjson.sha256").read_text().split()[0]
        except (OSError, IndexError):
            pass
        import sqlite_replay

        sqlite_intake = sqlite_replay.sqlite_intake
        exchange = sqlite_replay.exchange

        def observed_sqlite(executable_path, work, payloads, writers, deadline):
            receipts = []
            total = 0

            def observed_payloads():
                nonlocal total
                for payload in payloads:
                    total += 1
                    yield payload

            def observed_exchange(process, command, expected, deadline):
                ack = exchange(process, command, expected, deadline)
                if command.startswith(b"BEGIN IMMEDIATE;\n"):
                    receipts.append(ack)
                return ack

            sqlite_replay.exchange = observed_exchange
            before = cpu_stats()
            interval = None
            try:
                interval = sqlite_intake(executable_path, work, observed_payloads(), writers, deadline)
                return interval
            finally:
                sqlite_replay.exchange = exchange
                emit(PHASE, responder="sqlite", writers=writers, receipt_count=len(receipts),
                     total_batches=total, rows_per_second=rate(total * BATCH_ROWS, interval),
                     cgroup_before=before, cgroup_after=cpu_stats())

        sqlite_replay.sqlite_intake = observed_sqlite

    def rate(rows, interval):
        return rows * contract.NS / (interval[1] - interval[0]) if interval else None

    def observed_intake(server, batches, writers, *args, **kwargs):
        nonlocal fixture_digest
        if fixture_digest is None:
            digest = hashlib.sha256()
            for payload in batches:
                digest.update(payload)
            fixture_digest = digest.hexdigest()
        before = cpu_stats()
        interval = None
        responder = {"victoria": "victoria", "v8.2": "bog_v8_2", "data": "candidate"}[server.data_dir.name]
        indexes = {id(payload): batch for batch, payload in enumerate(batches)}
        receipts = []

        def observed_accept(client, path, payload, deadline, status):
            exchange = client.exchange
            response = None

            def capture(*args, **kwargs):
                nonlocal response
                response = exchange(*args, **kwargs)
                return response

            client.exchange = capture
            try:
                ack = accepted(client, path, payload, deadline, status)
            except contract.JourneyFailed as exc:
                match = HTTP_FAILURE.fullmatch(str(exc))
                if match:
                    _, code, body = match.groups()
                    if response is not None:
                        body = repr(response[1])
                    exc.refusal = {"responder": responder, "route": path, "batch_index": indexes[id(payload)],
                                   "content_length": len(payload), "http_status": int(code), "body_repr": body,
                                   "admission_stage": admission_stage(responder, int(code), body)}
                raise
            finally:
                del client.exchange
            receipts.append(ack)
            return ack

        contract.accepted = observed_accept
        try:
            interval = intake(server, batches, writers, *args, **kwargs)
            return interval
        except contract.JourneyFailed as exc:
            if hasattr(exc, "refusal"):
                # The frozen writer pool has joined, so this includes all receipts
                # observed in the phase, including concurrent in-flight successes.
                record = dict(exc.refusal, receipt_count=len(receipts), total_batches=len(batches),
                              frozen_diagnostic=str(exc))
                emit(PREFIX, **record)
            raise
        finally:
            contract.accepted = accepted
            emit(PHASE, responder=responder, writers=writers, receipt_count=len(receipts),
                 total_batches=len(batches), replay_sha256=fixture_digest,
                 fixture_source_sha256=fixture_source_sha256, rows_per_second=rate(len(batches) * BATCH_ROWS, interval),
                 cgroup_before=before, cgroup_after=cpu_stats())

    contract.http_intake = observed_intake
    sys.argv = [str(script), *args]
    runpy.run_path(str(script), run_name="__main__")


def refusal_from(proc, evidence):
    if proc.returncode != 1:
        return None
    lines = proc.stdout.strip().splitlines()
    for line in proc.stderr.splitlines():
        if line.startswith(PREFIX):
            record = json.loads(line[len(PREFIX):])
            if lines and record["frozen_diagnostic"] == lines[-1]:
                name = record["responder"]
                record["executable"] = evidence[name]
                record["missing_denominators"] = DENOMINATORS[name]
                return record
    return None


if __name__ == "__main__":
    observe(Path(sys.argv[1]), sys.argv[2:])
