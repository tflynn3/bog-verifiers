"""Download a project report only with both search and export grants."""

import sys
from email.message import Message
from pathlib import Path
from urllib.parse import urlencode

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from common import BOUNDS, config, ingest, no_logs, project, request, row, serving, ssh_row, with_params
from html_checks import check_report, check_timeline, report_fields


def disposition(response):
    message = Message()
    message["Content-Disposition"] = response[1].get("content-disposition", "")
    return message.get_content_disposition(), message.get_filename()


def journey(args, bog: Bog):
    config(bog, ["a", "b"], {
        "w": {"a": ["send"], "b": ["send"]}, "r": {"a": ["search"]}, "e": {"a": ["search", "export"]},
    })
    match = ssh_row("a", 7)
    context = row(3, "app=db context=A2")
    foreign = row(2, "app=api user=ana id=B1")
    fixtures = [match, context, foreign]
    timeline = with_params(project("a", "timeline"), {**BOUNDS, "key": "user", "value": "ana"})
    endpoint = project("a", "timeline/report")

    with serving(bog):
        ingest(bog, project("a", "ingest"), [match, context], "w")
        ingest(bog, project("b", "ingest"), [foreign], "w")
        page = request(bog, "GET", timeline, "e", status=200)
        check_timeline(page, fixtures, [match], None, foreign)
        body = urlencode(report_fields(bog, timeline, page, endpoint))
        headers = {"Content-Type": "application/x-www-form-urlencoded"}

        denied = request(bog, "POST", endpoint, "r", body=body, headers=headers, status=403)
        expect(disposition(denied)[0] != "attachment", "HTTP 403 without an attachment", repr(disposition(denied)))
        no_logs(denied, fixtures, "HTTP 403 without log lines")

        report = request(bog, "POST", endpoint, "e", body=body, headers=headers, status=200)
        expect(disposition(report) == ("attachment", "incident-report.html"),
               "an attachment named incident-report.html", repr(disposition(report)))
        check_report(report, match, context, foreign)


if __name__ == "__main__":
    run(journey, timeout=55, cleanup=False)
