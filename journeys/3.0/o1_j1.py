"""Follow a user from the timeline into raw context and pivot to the host."""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, run
from browser import TimelineBrowser
from checks import await_file, ingest, row, serving, stamp


def ssh(second, host, pid, user, ip):
    return row(second, f"Jan 2 00:00:{second:02d} {host} sshd[{pid}]: "
                       f"Accepted password for {user} from {ip} port 4022 ssh2")


def journey(args, bog: Bog):
    first = ssh(1, "edge-01", 41, "ana", "192.0.2.7")
    previous = row(2, f"{stamp(2)} INFO cache warmed")
    warning = row(3, f"{stamp(3)} WARN host=edge-01 user=ana retry <worker>")
    following = ssh(4, "edge-010", 42, "anabel", "192.0.2.8")
    last = ssh(5, "edge-01", 43, "lee", "192.0.2.9")
    fields = {"class_uid": "3002", "user.name": "ana", "src_endpoint.ip": "192.0.2.7"}

    with serving(args, bog, [previous, warning]):
        await_file(args, bog, warning, 0, 6)
        ingest(args, bog, [first, following, last])
        with TimelineBrowser(args, bog, [first, previous, warning, following, last]) as browser:
            browser.navigate("/")
            browser.click_action('pointAt(matchingControl(/^incident timeline$/i))',
                                 "the visible Incident timeline link to open")
            browser.await_page(lambda state, _: state["http"] == 200 and
                               state["url"].startswith(browser.origin + "/timeline"),
                               "the Incident timeline link to open /timeline")
            parameters = json.dumps([stamp(1), stamp(6), "user", "ana"])
            browser.click_action(f"searchPoint(...{parameters})",
                                 "the timeline search form to submit GET /timeline for user=ana")
            browser.results([first, warning], 1, "user", "ana", 6)

            browser.open_result(first)
            browser.await_page(lambda _, page: page.detail_scope(first, fields) is not None,
                               f"the opened T01 match to show {fields!r} and exact raw {first['line']!r}")
            browser.open_result(warning)
            browser.await_page(lambda _, page: page.has_context(previous, warning, following),
                               "the opened T03 match to show its exact raw line between exact T02 and T04 "
                               "rows marked as context")

            # Some timelines keep one detail panel open. Restore T01 if opening T03 closed it.
            deadline = browser.deadline(5)
            _, page = browser.snapshot(deadline, "the first match's host pivot to be available")
            scope = page.detail_scope(first, fields)
            if scope is None:
                browser.open_result(first)
                _, page = browser.await_page(lambda _, page: page.detail_scope(first, fields) is not None,
                                             "the first match's details to reopen")
                scope = page.detail_scope(first, fields)
            browser.click_action(f"hostPoint({int(scope.attrs['data-verifier-node'])}, 'edge-01')",
                                 "the opened T01 match to offer a host edge-01 pivot")
            browser.results([first, warning, last], 1, "host", "edge-01", 6, allow_form=True)


if __name__ == "__main__":
    run(journey, timeout=75, cleanup=False)
