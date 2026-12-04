"""Collect responder evidence around the frozen Bog 8.3 buffered replay."""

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
PRIOR_REVISION = "aec6c294dcf4f4ade473842e3984bd848f25a26d"
VICTORIA = "victoria-logs-1.55.0"
PREFIX = "BOG83_J1_REFUSAL "
HTTP_FAILURE = re.compile(r"^expected POST (\S+) to return .*; observed HTTP (\d+), body (.*)$")
DENOMINATORS = {
    "victoria": ["victoria_rows_per_second", "bog_v8_2_rows_per_second", "bog_v8_2_allocated_bytes"],
    "bog_v8_2": ["bog_v8_2_rows_per_second", "bog_v8_2_allocated_bytes"],
    "candidate": [],
}


def executable(path):
    if not path.is_file() or not os.access(path, os.X_OK):
        raise ValueError(f"missing executable {path}")
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    info = subprocess.check_output(["go", "version", "-m", str(path)], text=True, timeout=5)
    settings = dict(line.strip()[6:].split("=", 1) for line in info.splitlines()
                    if line.strip().startswith("build\tvcs.") and "=" in line)
    return {"path": str(path), "sha256": digest.hexdigest(), "git_revision": settings.get("vcs.revision"),
            "vcs_modified": settings.get("vcs.modified")}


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
    sys.path.insert(0, str(script.parent))
    import contract

    intake = contract.http_intake
    accepted = contract.accepted

    def observed_intake(server, batches, *args, **kwargs):
        responder = {"victoria": "victoria", "v8.2": "bog_v8_2", "data": "candidate"}[server.data_dir.name]
        indexes = {id(payload): batch for batch, payload in enumerate(batches)}
        receipts = []

        def observed_accept(client, path, payload, deadline, status):
            try:
                ack = accepted(client, path, payload, deadline, status)
            except contract.JourneyFailed as exc:
                match = HTTP_FAILURE.fullmatch(str(exc))
                if match:
                    _, code, body = match.groups()
                    exc.refusal = {"responder": responder, "route": path, "batch_index": indexes[id(payload)],
                                   "content_length": len(payload), "http_status": int(code), "body_repr": body,
                                   "admission_stage": admission_stage(responder, int(code), body)}
                raise
            receipts.append(ack)
            return ack

        contract.accepted = observed_accept
        try:
            return intake(server, batches, *args, **kwargs)
        except contract.JourneyFailed as exc:
            if hasattr(exc, "refusal"):
                # The frozen writer pool has joined, so this includes all receipts
                # observed in the phase, including concurrent in-flight successes.
                record = dict(exc.refusal, receipt_count=len(receipts), total_batches=len(batches),
                              frozen_diagnostic=str(exc))
                print(PREFIX + json.dumps(record, sort_keys=True), file=sys.stderr)
            raise
        finally:
            contract.accepted = accepted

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
