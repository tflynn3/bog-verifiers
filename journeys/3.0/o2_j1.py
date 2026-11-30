"""Watch an open-ended request filter through late arrival, pause and resume."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from browser import TimelineBrowser
from checks import access, await_file, ingest, row, serving, stamp, timeline


def journey(args, bog: Bog):
    first = row(1, f"{stamp(1)} INFO service=orders request_id=r-7 phase=queued")
    other = row(2, f"{stamp(2)} WARN service=api request_id=r-70 phase=rejected")
    late = row(3, f"{stamp(3)} INFO service=orders request_id=r-7 phase=retry")
    access_log = access(5, "192.0.2.5", "/orders", "r-7", 503, 531)
    paused_row = row(6, f"{stamp(6)} INFO service=api request_id=r-7 phase=done")
    with serving(args, bog, [first]) as app:
        await_file(args, bog, first, 0, 7)
        with TimelineBrowser(args, bog, [first, other, late, access_log, paused_row]) as browser:
            navigation = browser.navigate(timeline(0, "request", "r-7"))
            document = navigation["document"]
            browser.results([first], 0, "request", "r-7", document=document)

            browser.click_action("pointAt(watchControl())", "the visible Watch control to enable watching")
            browser.wait("watching()", lambda state: state is True, "the timeline to display 'Watching' within 5s",
                         deadline=browser.deadline(5))

            ingest(args, bog, [access_log, other])
            browser.results([first, access_log], 0, "request", "r-7", seconds=8, document=document,
                            details=(access_log, {"class_uid": "4002", "http_response.code": "503"}))

            with app.open("ab") as log:
                log.write((late["line"] + "\n").encode())
            watched = [first, late, access_log]
            browser.results(watched, 0, "request", "r-7", seconds=8, document=document, details=(late, {}))

            browser.click_action("pointAt(watchControl())", "the Watch control to stop watching")
            browser.wait("paused()", lambda state: state is True, "the timeline to stop watching",
                         deadline=browser.deadline(5))
            ingest(args, bog, [paused_row])
            browser.assert_stays(watched, document)

            browser.click_action("pointAt(watchControl())", "the Watch control to resume watching")
            browser.results([*watched, paused_row], 0, "request", "r-7", seconds=8, document=document)
            expected = "the timeline page to close within 5s"
            reply = browser.command("Page.close", {}, browser.deadline(5), expected)
            expect("error" not in reply, expected, repr(reply))


if __name__ == "__main__":
    run(journey, timeout=100, cleanup=False)
