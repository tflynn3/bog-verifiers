"""Public HTTP fixtures and process deadlines for the project journeys."""

import base64
import html
import json
import os
import re
import socket
import subprocess
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlencode

from lib import expect, free_port

START = "2026-01-02T00:00:00Z"
END = "2026-01-02T00:01:00Z"
BOUNDS = {"start": START, "end": END}
CURSOR = "bog-next-cursor"
INVALID = b"invalid cursor\n"
NDJSON = "application/x-ndjson"


def row(second, line):
    return {"ts": f"2026-01-02T00:00:{second:02d}Z", "line": line}


def ssh_row(project, octet):
    return row(1, f"Jan 2 00:00:01 edge-{project} sshd[41]: Accepted password for ana "
                  f"from 192.0.2.{octet} port 4022 ssh2")


def password(account):
    return f"fixture-password-{account}"


def basic(account, secret=None):
    credentials = f"{account}:{password(account) if secret is None else secret}"
    return "Basic " + base64.b64encode(credentials.encode()).decode("ascii")


def config(bog, projects, grants):
    path = bog.data_dir.parent / "projects.json"
    accounts = {account: {"password": password(account), "grants": permissions}
                for account, permissions in grants.items()}
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        os.fchmod(stream.fileno(), 0o600)
        json.dump({"projects": projects, "accounts": accounts}, stream)
    if not bog.extra_args:
        bog.extra_args.extend(("-project-config", str(path)))


@contextmanager
def serving(bog):
    try:
        bog.start(timeout=10, request_timeout=2)
        yield
        code = bog.stop(timeout=4)
        expect(code == 0, "Bog to exit zero within 4s of SIGTERM",
               f"exit {code}" if code is not None else f"already exited with {bog.proc.returncode}")
    finally:
        bog.kill(timeout=1)


def rejected_launch(bog, host, reason):
    port = free_port()
    command = [bog.binary, "-data-dir", str(bog.data_dir), "-addr", f"{host}:{port}", *bog.extra_args]
    expected = f"Bog with {reason} to exit nonzero within 5s without listening"
    deadline = time.monotonic() + 5
    with bog.log_path.open("ab") as log:
        bog.proc = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
    try:
        while (left := deadline - time.monotonic()) > 0:
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=min(0.02, left)):
                    expect(False, expected, "accepted a connection on the configured port")
            except ConnectionRefusedError:
                pass
            except TimeoutError:
                pass
            code = bog.proc.poll()
            if code is not None:
                expect(code != 0 and time.monotonic() <= deadline, expected, f"exit {code}")
                return
            time.sleep(min(0.01, max(0, deadline - time.monotonic())))
        expect(False, expected, "process still running at the deadline")
    finally:
        bog.kill(timeout=1)


def project(project_id, endpoint):
    return f"/projects/{project_id}/{endpoint}"


def with_params(path, params):
    return path + "?" + urlencode(params)


def request(bog, method, path, account=None, *, status, body=None, headers=None, secret=None, timeout=2):
    fields = dict(headers or {})
    if account is not None:
        fields["Authorization"] = basic(account, secret)
    actual, response_headers, response = bog.request(method, path, body, fields, timeout=timeout,
                                                     raw_headers=True)
    actor = f" as {account}" if account is not None else " without credentials"
    allowed = (status,) if isinstance(status, int) else status
    expect(actual in allowed, f"{method} {path.split('?')[0]}{actor} to return HTTP {status}",
           f"HTTP {actual}, body {response[:200]!r}")
    fields = {}
    for name, value in response_headers:
        name = name.lower()
        fields[name] = f"{fields[name]}, {value}" if name in fields else value
    return actual, fields, response


def ingest(bog, path, records, account=None, *, status=204, secret=None):
    body = "".join(json.dumps(record, ensure_ascii=False) + "\n" for record in records).encode("utf-8")
    return request(bog, "POST", path, account, status=status, body=body, secret=secret,
                   headers={"Content-Type": NDJSON})


def challenge(response):
    value = response[1].get("www-authenticate", "")
    expect(re.search(r"(?:^|,)\s*Basic(?:\s|$)", value, re.I), "HTTP 401 with a Basic challenge",
           f"WWW-Authenticate {value!r}")


def rows(response, expected):
    body = response[2]
    try:
        actual = [json.loads(line.decode("utf-8")) for line in body.splitlines() if line.strip()]
    except (ValueError, RecursionError) as exc:
        expect(False, "valid UTF-8 NDJSON records", repr(exc))
    expect(actual == expected, f"exact NDJSON rows {expected!r} in order",
           f"{len(actual)} rows, first rows {actual[:4]!r}")


def cursor(response, *, present):
    headers = response[1]
    token = headers.get(CURSOR)
    expect(bool(token and token.strip()) if present else CURSOR not in headers,
           f"Bog-Next-Cursor to be {'present and nonempty' if present else 'absent'}",
           "missing header" if token is None else "empty header" if not token.strip() else "a cursor was returned")
    return token


def invalid_cursor(response):
    expect(response[2] == INVALID, "only the body 'invalid cursor\\n'", repr(response[2][:200]))


def no_logs(response, records, expected):
    body = response[2]
    displayed = html.unescape(body.decode("utf-8", errors="replace"))
    leaks = [record["line"] for record in records
             if record["line"] in displayed
             or json.dumps(record["line"])[1:-1].encode("ascii") in body]
    expect(not leaks and b'"ts"' not in body and b'"line"' not in body, expected, repr(body[:200]))
