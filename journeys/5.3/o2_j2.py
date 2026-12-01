"""Keep active project mappings isolated, reject invalid rules, and survive restart."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from mappings import (LOGIN_PATTERN, TOTAL_SECONDS, account, apply, check_deadline, check_search,
                      configure, event_record, ingest, poll_state, private_json, record, rules,
                      serving, timed_path)

OPERATOR = "operator"
ANA = record(0, "login ana")
JO = record(1, "login jo")


def check_events(bog, deadline, a_status):
    for project, status in (("a", a_status), ("b", 1)):
        path = timed_path(project, "events", 0, 2, class_uid=3002)
        check_search(bog, deadline, OPERATOR, path, [event_record(ANA, "ana", status)])


def journey(args, bog: Bog):
    deadline = check_deadline(args)
    root = Path(args.workdir).resolve()
    startup = private_json(root / "mappings.json", rules(LOGIN_PATTERN, 1))
    configure(bog, root, {
        OPERATOR: account(OPERATOR, {"a": ["send", "search", "manage_mappings"], "b": ["send", "search"]}),
    }, ["a", "b"], startup)

    with serving(bog, deadline, intermediate=True):
        for project in ("a", "b"):
            ingest(bog, deadline, OPERATOR, project, [ANA])
        check_events(bog, deadline, 1)

        candidate = rules(LOGIN_PATTERN, 2)
        apply(bog, deadline, OPERATOR, "b", candidate, status=403)
        accepted = apply(bog, deadline, OPERATOR, "a", candidate)
        poll_state(bog, min(deadline, accepted + 10), OPERATOR, "a", "ready")
        check_events(bog, deadline, 2)
        apply(bog, deadline, OPERATOR, "a", rules(LOGIN_PATTERN, 9), status=400)
        check_events(bog, deadline, 2)

    with serving(bog, deadline):
        check_events(bog, deadline, 2)
        ingest(bog, deadline, OPERATOR, "a", [JO])
        path = timed_path("a", "events", 0, 2, class_uid=3002)
        check_search(bog, deadline, OPERATOR, path, [
            event_record(ANA, "ana", 2),
            event_record(JO, "jo", 2),
        ])


if __name__ == "__main__":
    run(journey, timeout=TOTAL_SECONDS)
