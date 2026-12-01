"""Restore shared accounts, isolated OCSF rules, and write access from a backup."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from shared_backup import (BACKUP_BODY, BACKUP_HEADERS, PROJECTS, START, WORK_SECONDS, authorization,
                           check_row, ingest, ndjson_row, private_dir, private_json, query_path,
                           receipt, records, request, serving, verify_and_restore)

PASSWORDS = {"op": "operator-secret", "sender": "sender-secret", "ana": "analyst-secret"}
AUTH = {user: authorization(user, password) for user, password in PASSWORDS.items()}
ORIGINAL = {"ts": START, "line": "LOGIN ana"}
NEW = {"ts": "2026-01-01T00:00:01Z", "line": "LOGIN ana"}


def check_search(bog, deadline, project, route, wanted):
    filters = {"class_uid": 3002, "user.name": "ana"} if route == "events" else {}
    path = query_path(project, route, **filters)
    _, body = request(bog, deadline, "GET", path, AUTH["ana"], 200)
    label = f"GET /projects/{project}/{route} as ana"
    rows = records(body, label)
    expect(len(rows) == len(wanted), f"{label} to return exactly {len(wanted)} rows", f"{len(rows)} rows")
    for n, (actual, original) in enumerate(zip(rows, wanted), 1):
        row = f"{label} row {n}"
        check_row(actual, original, row)
        if route == "events":
            event = actual.get("event")
            user = event.get("user") if isinstance(event, dict) else None
            status = event.get("status_id") if isinstance(event, dict) else None
            class_uid = event.get("class_uid") if isinstance(event, dict) else None
            expect(type(class_uid) is int and class_uid == 3002 and isinstance(user, dict)
                   and user.get("name") == "ana" and type(status) is int and status == 1,
                   f"{row} to project class_uid=3002, user.name=ana, and status_id=1", repr(event)[:170])


def journey(args, bog: Bog):
    root = Path(args.workdir).resolve()
    source, backups, dest = (private_dir(root / name) for name in ("SRC", "B", "D"))
    mapping = private_json(root / "mappings.json", {"mappings": [{
        "class_uid": 3002, "pattern": "^LOGIN (?P<u>[^ ]+)$",
        "fields": {"user.name": "${u}", "status_id": 1},
    }]})
    config = private_json(root / "CFG", {
        "projects": PROJECTS,
        "project_options": {"a": {"ocsf_mappings": str(mapping)}},
        "accounts": {
            "op": {"password": PASSWORDS["op"], "grants": {}, "backup": True},
            "sender": {"password": PASSWORDS["sender"], "grants": {p: ["send"] for p in PROJECTS}},
            "ana": {"password": PASSWORDS["ana"], "grants": {"a": ["search", "export"], "b": ["search"]}},
        },
    })
    bog.data_dir = source
    bog.extra_args = ["-project-config", str(config), "-backup-dir", str(backups)]

    with serving(bog, args.deadline):
        for project in PROJECTS:
            ingest(bog, args.deadline, project, AUTH["sender"], ndjson_row(ORIGINAL))
        request(bog, args.deadline, "POST", "/backups", {}, 401,
                body=BACKUP_BODY, headers=BACKUP_HEADERS, seconds=25)
        request(bog, args.deadline, "POST", "/backups", AUTH["ana"], 403,
                body=BACKUP_BODY, headers=BACKUP_HEADERS, seconds=25)
        request(bog, args.deadline, "GET", "/backups", AUTH["op"], 405)
        _, body = request(bog, args.deadline, "POST", "/backups", AUTH["op"], 201,
                          body=BACKUP_BODY, headers=BACKUP_HEADERS, seconds=25)
        captured = receipt("POST /backups", body)
        expect(captured[0] == 2, "the HTTP 201 receipt to report 2 rows", f"rows={captured[0]}")

    config.unlink()
    mapping.unlink()
    verify_and_restore(bog, args.deadline, backups / "s", dest, captured)
    restored = Bog(args.bog, root, name="D", extra_args=("-project-config", str(dest / "projects.json")))
    with serving(restored, args.deadline):
        check_search(restored, args.deadline, "a", "events", [ORIGINAL])
        check_search(restored, args.deadline, "b", "events", [])
        check_search(restored, args.deadline, "a", "export", [ORIGINAL])
        check_search(restored, args.deadline, "b", "query", [ORIGINAL])
        request(restored, args.deadline, "GET", query_path("b", "export"), AUTH["ana"], 403)
        for user in ("sender", "op"):
            request(restored, args.deadline, "GET", query_path("a", "query"), AUTH[user], 403)
        request(restored, args.deadline, "GET", query_path("a", "query"), authorization("ana", "wrong"), 401)
        ingest(restored, args.deadline, "a", AUTH["sender"], ndjson_row(NEW))

    with serving(restored, args.deadline):
        check_search(restored, args.deadline, "a", "events", [ORIGINAL, NEW])


if __name__ == "__main__":
    run(journey, timeout=WORK_SECONDS, cleanup=False)
