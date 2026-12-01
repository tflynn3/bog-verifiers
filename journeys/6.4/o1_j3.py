"""Check project search grants and the existing OpenSSH projection alongside inference."""

import base64
import json
import os
import time
from pathlib import Path

from patterns import (T_SHARED, bounds, checked, exact_rows, exchange, ingest, matching_fields, only_row,
                      originals, query, records, row, serving, timestamp_key, wait_for, work_deadline)
from patterns_page import Page, decode, inferred_form
from lib import Bog, expect, run

ALPHA = "/projects/alpha"
BETA = "/projects/beta"
SSH = "Jan 2 03:04:05 example sshd[42]: Accepted publickey for ana from 192.0.2.10 port 4242 ssh2"


def auth(account):
    credential = base64.b64encode(f"{account}:test-{account}".encode("ascii")).decode("ascii")
    return {"Authorization": f"Basic {credential}"}


def configure(args, bog):
    config = Path(args.workdir) / "projects.json"
    fd = os.open(config, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        os.fchmod(stream.fileno(), 0o600)
        json.dump({
            "projects": ["alpha", "beta"],
            "accounts": {
                "writer": {"password": "test-writer", "grants": {"alpha": ["send"], "beta": ["send"]}},
                "reader": {"password": "test-reader", "grants": {"alpha": ["search"]}},
            },
        }, stream)
    bog.extra_args = ["-project-config", str(config)]


def dispatch(project):
    return [row(i, f"dispatch job={project}-{i} attempt={i}", T_SHARED) for i in range(1, 33)]


def journey(args, bog: Bog):
    configure(args, bog)
    reader, writer = auth("reader"), auth("writer")
    ssh = row(33, SSH, T_SHARED)
    alpha = dispatch("alpha") + [ssh]
    window = bounds(0, 1000, T_SHARED)

    with serving(args, bog) as healthy:
        deadline = min(work_deadline(args), healthy + 60)
        ingest(bog, deadline, alpha, ALPHA + "/ingest", writer)
        ingest(bog, deadline, dispatch("beta"), BETA + "/ingest", writer)

        form_path = ALPHA + "/patterns"
        form_deadline = min(deadline, time.monotonic() + 15)

        def form_sample():
            response = exchange(bog, form_deadline, "GET", form_path, headers=reader)
            status = response[0]
            if status != 200:
                return False, f"HTTP {status}, body {response[2][:120]!r}"
            found = inferred_form(bog, form_path, Page(decode(response)))
            return found, "inferred field form shown" if found else "HTTP 200 with no inferred field form"

        wait_for(form_deadline, "GET /projects/alpha/patterns to show the inferred field form within 15s",
                 form_sample)
        route = ALPHA + "/patterns/rows"
        _, _, body = checked(bog, deadline, "GET", query(route, **window), headers=reader)
        rows = records(body, "GET " + route, learned=True)
        exact_rows(rows, originals(alpha), "GET " + route)
        wanted = alpha[22]
        learned = rows.get(timestamp_key(wanted["ts"]))
        expect(learned is not None, "alpha pattern rows to include the original dispatch row 23",
               "row 23 missing")
        fields = matching_fields(learned, "integer", 23)
        expect(fields, "alpha dispatch row 23 to have an inferred integer field of value 23",
               repr(learned["fields"])[:140])
        filtered = query(route, **window, pattern=learned["pattern"], field=min(fields, key=str), op="eq", value=23)
        _, _, body = checked(bog, deadline, "GET", filtered, headers=reader)
        only_row(body, wanted, "GET /projects/alpha/patterns/rows with equality filter", learned=True)

        checked(bog, deadline, "GET", form_path, 401)
        checked(bog, deadline, "GET", query(route, **window), 401)
        checked(bog, deadline, "GET", BETA + "/patterns", 403, headers=reader)
        checked(bog, deadline, "GET", query(BETA + "/patterns/rows", **window), 403, headers=reader)

        events = query(ALPHA + "/events", **window, class_uid=3002, **{"user.name": "ana"})
        _, _, body = checked(bog, deadline, "GET", events, headers=reader)
        only_row(body, ssh, "GET /projects/alpha/events for class_uid=3002 and user.name=ana")
        checked(bog, deadline, "POST", ALPHA + "/query", 405, headers=reader)


if __name__ == "__main__":
    run(journey, timeout=120, cleanup=False)
