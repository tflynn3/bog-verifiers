"""Public HTTP fixtures and bounded server lifecycle for Bog 4.4."""

import base64
import http.client
import io
import json
import os
import socket
import sys
import time
from contextlib import contextmanager
from urllib.parse import urlencode

from lib import JourneyFailed, expect, query_difference


def row(second, line):
    return {"ts": f"2026-01-02T00:00:{second:02d}Z", "line": line}


def search(path, **params):
    bounds = {"start": "2026-01-02T00:00:00Z", "end": "2026-01-02T00:01:00Z"}
    return path + "?" + urlencode({**bounds, **params}, safe=":")


def configure(bog, options, grants, *, monitors=(), extra_args=()):
    bog.data_dir.mkdir(mode=0o700)
    bog.data_dir.chmod(0o700)
    config = bog.data_dir.with_name("projects.json").resolve()
    accounts = {name: {"password": name, "grants": permissions}
                for name, permissions in grants.items()}
    for name in monitors:
        accounts[name] = {"password": name, "monitor": True, "grants": {}}
    fd = os.open(config, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        os.fchmod(stream.fileno(), 0o600)
        json.dump({"projects": list(options), "project_options": options, "accounts": accounts}, stream)
    bog.extra_args.extend(("-project-config", str(config), *extra_args))


@contextmanager
def serving(bog, *, request_timeout=3):
    try:
        bog.start(timeout=8, request_timeout=request_timeout, create_data_dir=False)
        yield
    finally:
        if bog.proc is not None:
            try:
                failed = sys.exc_info()[0] is not None
                code = bog.stop(timeout=4)
                if not failed or code is not None:
                    expect(code == 0, "Bog to exit 0 and be reaped within 4s of SIGTERM",
                           f"exit {code}" if code is not None else f"already exited with {bog.proc.returncode}")
            except JourneyFailed:
                if bog.proc.poll() is None:
                    bog.kill(timeout=1)
                raise
            finally:
                bog.proc = None


def remaining(deadline, action):
    left = deadline - time.monotonic()
    expect(left > 0, action, "deadline expired")
    return left


def authorization(account):
    token = base64.b64encode(f"{account}:{account}".encode("ascii")).decode("ascii")
    return "Basic " + token


def request(bog, method, path, account, *, timeout=3, deadline=None, body=None):
    if deadline is not None:
        timeout = min(timeout, remaining(deadline, f"{method} {path} within its deadline"))
    headers = {"Authorization": authorization(account)}
    if body is not None:
        headers["Content-Type"] = "application/x-ndjson"
    response = bog.request(method, path, body, headers, timeout=timeout)
    if deadline is not None:
        remaining(deadline, f"{method} {path} within its deadline")
    return response


def require_status(response, status, action):
    expect(response[0] == status, f"{action} to return HTTP {status}",
           f"HTTP {response[0]}, body {response[2][:140]!r}")


def ndjson(record):
    return (json.dumps(record, separators=(",", ":")) + "\n").encode("ascii")


def ingest(bog, project, account, record, *, timeout=3, deadline=None):
    path = f"/projects/{project}/ingest"
    response = request(bog, "POST", path, account, body=ndjson(record),
                       timeout=timeout, deadline=deadline)
    require_status(response, 204, f"POST {path}")


def json_object(body, action):
    try:
        value = json.loads(body)
    except (ValueError, RecursionError):
        expect(False, f"{action} to return JSON", repr(body[:140]))
    expect(isinstance(value, dict), f"{action} to return a JSON object", repr(body[:140]))
    return value


def project_limits(response, project, resource):
    require_status(response, 200, "GET /statusz as ops")
    value = json_object(response[2], "GET /statusz")
    for key in ("project_limits", project, resource):
        value = value.get(key)
        expect(isinstance(value, dict), f"/statusz to expose project_limits.{project}.{resource}",
               f"missing or invalid {key!r}: {repr(value)[:120]}")
    return value


def problem(response, resource, action, *, no_cursor=False):
    require_status(response, 429, action)
    headers = {name.lower(): value for name, value in response[1].items()}
    media_type = headers.get("content-type", "").partition(";")[0].strip().lower()
    expect(media_type == "application/problem+json",
           f"{action} to return application/problem+json", f"Content-Type {media_type!r}")
    if no_cursor:
        expect("bog-next-cursor" not in headers, f"{action} to omit Bog-Next-Cursor",
               "Bog-Next-Cursor header present")
    value = json_object(response[2], action)
    fields = {"detail": f"Project {resource} limit reached."}
    if resource == "write":
        fields.update(type="about:blank", status=429)
    actual = {name: value.get(name) for name in fields}
    expect(actual == fields, f"{action} problem fields {fields!r}", repr(actual)[:180])


def read_rows(response, action):
    require_status(response, 200, action)
    try:
        return [json.loads(line) for line in response[2].splitlines() if line.strip()]
    except (ValueError, RecursionError):
        expect(False, f"{action} to return NDJSON rows", repr(response[2][:140]))


def require_rows(actual, wanted, action):
    expect(len(actual) == len(wanted), f"{action} to return exactly {len(wanted)} rows",
           f"{len(actual)} rows")
    for index, (got, expected) in enumerate(zip(actual, wanted), 1):
        if got != expected:
            expect(False, f"{action} row {index} to match its original timestamp and line",
                   query_difference(expected, got))


def poll(deadline, action, sample):
    observed = "no sample before the deadline"
    while time.monotonic() < deadline:
        ready, observed = sample()
        left = deadline - time.monotonic()
        if ready and left > 0:
            return
        time.sleep(max(0, min(0.1, left)))
    expect(False, action, observed)


@contextmanager
def wire_request(bog, method, path, account, deadline, *, body_length=None, receive_buffer=None):
    """Send just HTTP/1.1 request headers on a dedicated connection."""
    headers = [f"{method} {path} HTTP/1.1", f"Host: 127.0.0.1:{bog.port}",
               f"Authorization: {authorization(account)}", "Connection: close"]
    if body_length is not None:
        headers.extend(("Expect: 100-continue", f"Content-Length: {body_length}",
                        "Content-Type: application/x-ndjson"))
    action = f"{method} {path} to connect and send headers within its deadline"
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        if receive_buffer is not None:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, receive_buffer)
        try:
            sock.settimeout(remaining(deadline, action))
            sock.connect(("127.0.0.1", bog.port))
            sock.settimeout(remaining(deadline, action))
            sock.sendall(("\r\n".join(headers) + "\r\n\r\n").encode("ascii"))
        except OSError as exc:
            expect(False, action, repr(exc))
        yield sock


def response_headers(sock, status, deadline):
    """Read one response head without consuming body bytes or skipping 100."""
    action = f"held HTTP connection to return HTTP {status} headers within its deadline"
    head = bytearray()
    try:
        while not head.endswith(b"\r\n\r\n"):
            sock.settimeout(remaining(deadline, action))
            byte = sock.recv(1)
            expect(byte, action, "connection closed before complete headers")
            head.extend(byte)
            expect(len(head) <= 65536, action, "headers larger than 64 KiB")
        remaining(deadline, action)
        first, _, fields = head.partition(b"\r\n")
        parts = first.split()
        expect(len(parts) >= 2 and parts[0] == b"HTTP/1.1" and parts[1] == str(status).encode(),
               action, repr(first[:140]))
        return http.client.parse_headers(io.BytesIO(fields))
    except (OSError, http.client.HTTPException) as exc:
        expect(False, action, repr(exc))


def send_body(sock, body, deadline):
    action = "held POST body to send within its deadline"
    try:
        sock.settimeout(remaining(deadline, action))
        sock.sendall(body)
    except OSError as exc:
        expect(False, action, repr(exc))
