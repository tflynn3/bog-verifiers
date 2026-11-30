"""Public status and project API checks for the 4.1 journeys."""

import base64
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlencode

from lib import JourneyFailed, expect, free_port

# Reuse the HTML parser used for visible content in the incident report journeys.
sys.path.append(str(Path(__file__).resolve().parents[1] / "3.1"))
from checks import Page, decode

BUDGET = 256 * 1024**2
BOUNDS = {"start": "2026-01-02T00:00:00Z", "end": "2026-01-02T00:01:00Z"}
DISK_FULL = "Disk full. Free space to resume writes."
INSTALLATION = re.compile(r"\bInstallation status\b")
BYTE_COUNT = r"([0-9]{1,3}(?:[, ][0-9]{3})+|[0-9]+)(?![0-9]|[.,][0-9])"
BYTE_UNIT = r"(?:\s*\(bytes\)|\s+bytes)?"
SEPARATOR = r"\s*[:=]?\s*"


def config(bog, projects, grants):
    bog.data_dir.mkdir(mode=0o700)
    bog.data_dir.chmod(0o700)
    path = bog.log_path.with_name("projects.json")
    accounts = {name: {"password": name, "grants": permissions} for name, permissions in grants.items()}
    accounts["ops"]["monitor"] = True
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        os.fchmod(stream.fileno(), 0o600)
        json.dump({"projects": projects, "accounts": accounts}, stream)
    bog.extra_args.extend(("-project-config", str(path)))


@contextmanager
def serving(bog):
    bog.port = free_port()
    previous = bog.proc
    try:
        bog.start(timeout=10, request_timeout=2, create_data_dir=False)
        yield
    finally:
        proc = bog.proc
        if proc is not None and proc is not previous:
            failed = sys.exc_info()[0] is not None
            try:
                code = bog.stop(timeout=5)
            except JourneyFailed:
                bog.kill(timeout=2)
                if not failed:
                    raise
            else:
                if not failed:
                    expect(code == 0, "Bog to exit 0 and be reaped within 5s of SIGTERM",
                           f"exit {code}" if code is not None else f"already exited with status {proc.returncode}")


@contextmanager
def bounded_disk(bog):
    root = Path(os.environ.get("SLIPWAY_PARAM_ENOSPC_MOUNT") or "/dev/shm").resolve()
    kind = subprocess.run(["stat", "-f", "-c", "%T", str(root)], check=True, capture_output=True,
                          text=True, timeout=2).stdout.strip()
    stats = os.statvfs(root)
    if kind != "tmpfs" or not 0 < stats.f_blocks * stats.f_frsize <= BUDGET:
        raise RuntimeError(f"ENOSPC fixture requires a writable tmpfs of at most 256 MiB at {root}")
    with tempfile.TemporaryDirectory(prefix="bog-41-", dir=root) as directory:
        bog.data_dir = Path(directory) / "data"
        filler = Path(directory) / "filler"
        try:
            yield filler
        finally:
            filler.unlink(missing_ok=True)


def fill(filler):
    deadline = time.monotonic() + 10
    stats = os.statvfs(filler.parent)
    size = stats.f_bavail * stats.f_frsize
    if size <= 0:
        raise RuntimeError("ENOSPC fixture already has zero available blocks")
    subprocess.run(["fallocate", "-l", str(size), str(filler)], check=True, capture_output=True,
                   timeout=max(0, deadline - time.monotonic()))
    if os.statvfs(filler.parent).f_bavail != 0 or time.monotonic() > deadline:
        raise RuntimeError("fallocate did not consume all available tmpfs blocks within 10s")


def request(bog, method, path, account=None, *, status=200, password=None, body=None, deadline=None):
    headers = {}
    if account is not None:
        credentials = f"{account}:{account if password is None else password}".encode("ascii")
        headers["Authorization"] = "Basic " + base64.b64encode(credentials).decode("ascii")
    if body is not None:
        headers["Content-Type"] = "application/x-ndjson"
    timeout = 2 if deadline is None else min(2, deadline - time.monotonic())
    expect(timeout > 0, f"{method} {path} to complete before the recovery deadline", "deadline expired")
    actual, fields, data = bog.request(method, path, body, headers, timeout=timeout, raw_headers=True)
    actor = f" as {account}" if account is not None else " without credentials"
    expect(actual == status, f"{method} {path.partition('?')[0]}{actor} to return HTTP {status}",
           f"HTTP {actual}, body {data[:120]!r}")
    combined = {}
    for key, value in fields:
        key = key.lower()
        combined[key] = f"{combined[key]}, {value}" if key in combined else value
    return actual, combined, data


def json_object(response):
    try:
        fields = json.loads(response[2].decode("utf-8"))
    except (ValueError, RecursionError) as exc:
        expect(False, "GET /statusz to return valid UTF-8 JSON", repr(exc))
    expect(isinstance(fields, dict), "GET /statusz to return a JSON object", repr(fields)[:120])
    return fields


def visible_text(node):
    if node.hidden():
        return ""
    return " ".join(part if isinstance(part, str) else visible_text(part) for part in node.parts)


def status_html(page):
    text = " ".join(visible_text(page.root).split())
    title = INSTALLATION.search(text)
    expect(title is not None, "GET / to show Installation status", repr(text[:170]))
    return text[title.end():]


def html_state(text, label, state):
    expect(re.search(rf"\b{re.escape(label)}{SEPARATOR}{re.escape(state)}\b", text),
           f"Installation status to show {label} as {state!r}", repr(text[:200]))


def byte_value(text, label):
    match = re.search(rf"\b{label}{SEPARATOR}{BYTE_COUNT}", text, re.I)
    return parse_bytes(match[1]) if match else None


def parse_bytes(value):
    digits = re.sub(r"[, ]", "", value)
    return int(digits) if len(digits) <= 30 else None


def html_free_bytes(text):
    return byte_value(text, r"Filesystem available" + BYTE_UNIT)


def status_json(fields, *, writes=None, raw=None, events=None, free=None):
    for field, wanted in (("write_status", writes), ("raw_search_status", raw), ("event_search_status", events)):
        if wanted is not None:
            expect(fields.get(field) == wanted, f"/statusz {field}={wanted!r}", repr(fields.get(field))[:120])
    if free is not None:
        actual = fields.get("filesystem_available_bytes")
        expect(type(actual) is int and (actual > 0 if free else actual == 0),
               f"/statusz filesystem_available_bytes to be {'positive' if free else 'zero'}", repr(actual)[:120])


def wait_ready(bog, *, searches):
    deadline = time.monotonic() + 10
    observed = "no ready response"
    while time.monotonic() < deadline:
        try:
            fields = json_object(request(bog, "GET", "/statusz", "ops", deadline=deadline))
            state = "ready" if searches else None
            status_json(fields, writes="ready", raw=state, events=state, free=True)
            text = status_html(Page(decode(request(bog, "GET", "/", "ops", deadline=deadline))))
            html_state(text, "Writes", "Ready")
            if searches:
                html_state(text, "Raw search", "Ready")
                html_state(text, "OCSF search", "Ready")
            available = html_free_bytes(text)
            expect(available is not None and available > 0,
                   "Installation status to show positive filesystem available bytes", repr(text[:200]))
            if time.monotonic() <= deadline:
                return
            observed = "matching status arrived after the deadline"
        except JourneyFailed as exc:
            assertion, _, outcome = str(exc).partition("; observed ")
            observed = f"{outcome} ({assertion})"
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))
    expected = "writes, raw search and OCSF search ready" if searches else "writes ready"
    expect(False, f"both status views to show {expected} and positive free bytes within 10s", observed)


def row(second, line):
    return {"ts": f"2026-01-02T00:00:{second:02d}Z", "line": line}


def ingest(bog, project, rows, *, width, status=204):
    encoded = [json.dumps(record, separators=(",", ":")).encode("utf-8") for record in rows]
    if any(len(record) >= width for record in encoded):
        raise RuntimeError(f"ingest fixture does not fit in {width} bytes per row")
    payload = b"".join(record.ljust(width - 1) + b"\n" for record in encoded)
    return request(bog, "POST", f"/projects/{project}/ingest", "ops", status=status, body=payload)[2]


def search_path(project, endpoint, **filters):
    return f"/projects/{project}/{endpoint}?" + urlencode({**BOUNDS, **filters}, safe=":")


def exact_body(body, wanted, action):
    expect(body == wanted, f"{action} to return body {wanted!r}", repr(body[:120]))


def exact_rows(body, wanted, action, *, class_uid=None):
    if not wanted:
        exact_body(body, b"", action)
        return
    try:
        records = [json.loads(line) for line in body.decode("utf-8").splitlines()]
    except (ValueError, RecursionError) as exc:
        expect(False, f"{action} to return valid UTF-8 NDJSON", repr(exc))
    expect(len(records) == len(wanted), f"{action} to return exactly {len(wanted)} rows",
           f"{len(records)} rows")
    for index, (record, original) in enumerate(zip(records, wanted), 1):
        expected = f"{action} row {index} to preserve the exact timestamp and line"
        if class_uid is None:
            expect(record == original, expected, repr(record)[:160])
        else:
            expect(isinstance(record, dict) and all(record.get(key) == value for key, value in original.items()),
                   expected, repr(record)[:160])
            event = record.get("event")
            actual = event.get("class_uid") if isinstance(event, dict) else None
            expect(type(actual) is int and actual == class_uid,
                   f"{action} row {index} to map to class {class_uid}", repr(actual)[:120])
