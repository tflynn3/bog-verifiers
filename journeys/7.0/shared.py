"""Shared-mode fixtures and bounded public requests for the 7.0 journeys."""

import base64
import json
import os
import signal
import sys
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlencode

JOURNEYS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(JOURNEYS))
sys.path.append(str(JOURNEYS / "3.1"))
from checks import check_status
from lib import JourneyFailed, expect

TIMELINE = "/projects/timeline"
CHANGES = TIMELINE + "/changes"
T = datetime(2026, 1, 2, tzinfo=timezone.utc)
TERM_SECONDS = 10
KILL_SECONDS = 2
PASSWORD = "test-pass"


def stamp(seconds):
    return (T + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")


def row(seconds, line):
    return {"ts": stamp(seconds), "line": line}


def configure(args, bog, projects, accounts):
    config = Path(args.workdir) / "projects.json"
    fd = os.open(config, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        os.fchmod(stream.fileno(), 0o600)
        json.dump({"projects": projects, "accounts": {
            name: {"password": PASSWORD, "grants": grants} for name, grants in accounts.items()
        }}, stream)
    bog.extra_args = ["-project-config", str(config)]


def remaining(args, limit, expected, reserve=TERM_SECONDS + KILL_SECONDS):
    left = min(limit, args.deadline - reserve - time.monotonic())
    expect(left > 0, expected, "journey deadline reached")
    return left


@contextmanager
def serving(args, bog, *, restart=False):
    def expire(signum, frame):
        expect(False, "journey work to finish in time for shutdown", "journey deadline reached")

    # Bog.request uses SIGALRM for the individual exchange. Use a separate
    # signal to also bound fixture construction and HTML processing.
    startup = "GET /healthz to return HTTP 200 within 10s"
    timeout = remaining(args, 10, startup)
    budget = remaining(args, float("inf"), "time to complete journey work and shutdown")
    previous = signal.signal(signal.SIGUSR1, expire)
    alarm = threading.Timer(budget, os.kill, (os.getpid(), signal.SIGUSR1))
    alarm.daemon = True
    alarm.start()
    try:
        bog.start(timeout=timeout, request_timeout=5, create_data_dir=not restart)
        yield
    except BaseException as failure:
        alarm.cancel()
        if bog.proc is not None and bog.proc.poll() is None:
            try:
                terminate(args, bog)
            except JourneyFailed as shutdown:
                if isinstance(failure, JourneyFailed):
                    raise JourneyFailed(f"{failure} (shutdown: {shutdown})") from None
                raise failure from shutdown
        raise
    else:
        alarm.cancel()
        terminate(args, bog)
    finally:
        alarm.join()
        signal.signal(signal.SIGUSR1, previous)


def terminate(args, bog):
    try:
        expected = "Bog to exit 0 and be reaped within 10s of SIGTERM"
        code = bog.stop(timeout=remaining(args, TERM_SECONDS, expected, reserve=KILL_SECONDS))
        expect(code == 0, expected, f"exit {code}" if code is not None else
               f"already exited with status {bog.proc.returncode} ({bog.log_tail()})")
    finally:
        bog.kill(timeout=KILL_SECONDS)


def request(args, bog, method, path, account=None, *, status=200, body=None):
    action = f"{method} {path.partition('?')[0]} as {account or 'unauthenticated'}"
    headers = {}
    if account is not None:
        credentials = base64.b64encode(f"{account}:{PASSWORD}".encode("ascii")).decode("ascii")
        headers["Authorization"] = f"Basic {credentials}"
    if body is not None:
        headers["Content-Type"] = "application/x-ndjson"
    timeout = remaining(args, 5, f"{action} to complete within 5s")
    deadline = time.monotonic() + timeout
    response = bog.request(method, path, body, headers, timeout=timeout)
    expect(time.monotonic() <= deadline, f"{action} to complete within 5s", "response after deadline")
    check_status(response, status, action)
    return response


def ingest(args, bog, project, account, rows):
    body = "".join(json.dumps(record, ensure_ascii=False) + "\n" for record in rows).encode("utf-8")
    request(args, bog, "POST", f"/projects/{project}/ingest", account, status=204, body=body)


def changes(args, bog, account, *, path=CHANGES, status=200):
    bounds = {"start": stamp(0), "split": stamp(60), "end": stamp(120)}
    return request(args, bog, "GET", path + "?" + urlencode(bounds), account, status=status)
