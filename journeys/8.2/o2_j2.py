"""Verify exact request fields, half-open bounds, and crash recovery."""

from contextlib import closing

from contract import Bog, check_rows, connection, crash, encode, exchange, request_query, run, running, wait_count

OLD = (2, "service=api request_id=r-7 stage=old")
LIVE = [
    (1, "service=api request_id=r-7 stage=new"),
    (2, "service=api request_id=r-70"),
    (3, "service=api request_id=R-7"),
    (4, "service=web request_id=r-7"),
    (5, "service=api outer_request_id=r-7"),
    (6, "service=api request_id=r-7 stage=end"),
]


def check_requests(conn, deadline):
    for request_id, wanted in (("r-7", [LIVE[0], OLD]), ("r-70", [LIVE[1]]), ("r-8", [])):
        _, body = exchange(conn, deadline, "GET", request_query(1, 6, request_id))
        check_rows(body, wanted, f"/query/requests for {request_id}")


def journey(args, bog: Bog):
    deadline = args.deadline - 6
    bog.extra_args.append("-ocsf=false")
    with running(bog, deadline), closing(connection(bog)) as conn:
        exchange(conn, deadline, "POST", "/ingest", data=encode([OLD]), status=204)
        wait_count(conn, deadline, "/checkpointz", 1)
        exchange(conn, deadline, "POST", "/ingest", data=encode(LIVE), status=204)
        check_requests(conn, deadline)
        crash(bog, deadline)
    with running(bog, deadline, fresh=False), closing(connection(bog)) as conn:
        check_requests(conn, deadline)


if __name__ == "__main__":
    run(journey, timeout=75, cleanup=False)
