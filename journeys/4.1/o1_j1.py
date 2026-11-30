"""Authorize installation monitoring independently and report disk and process memory."""

import re
import sys
from contextlib import contextmanager
from html import unescape
from pathlib import Path
from threading import Event, Thread
from urllib.parse import urljoin, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from common import (BUDGET, BYTE_COUNT, BYTE_UNIT, INSTALLATION, SEPARATOR, Page, byte_value,
                    config, decode, html_free_bytes, html_state, json_object, parse_bytes,
                    request, search_path, serving, status_html, status_json, visible_text)


def project_list(bog, response, account, wanted):
    source = decode(response)
    page = Page(source)
    status = any(INSTALLATION.search(" ".join(text.split())) for text in
                 (unescape(source), visible_text(page.root)))
    expect(not status, f"GET / as {account} to omit Installation status",
           "Installation status appeared in the response")
    origin = urlsplit(bog.base)
    projects = set()
    for node in page.nodes:
        href = node.attrs.get("href")
        if node.tag != "a" or not href or any(parent.hidden() for parent in node.ancestors()):
            continue
        url = urlsplit(urljoin(bog.base + "/", href))
        match = re.match(r"^/projects/([^/]+)(?:/|$)", url.path)
        if match and (url.scheme, url.netloc) == (origin.scheme, origin.netloc):
            projects.add(match[1])
    expect(projects == wanted, f"GET / as {account} to list only projects {sorted(wanted)!r}",
           repr(sorted(projects)))


def directives(response, header):
    return {value.strip() for value in response[1].get(header, "").split(",") if value.strip()}


def html_memory(text):
    label = r"Resident memory(?: used)?" + BYTE_UNIT
    budget_label = r"Resident memory budget" + BYTE_UNIT
    used = byte_value(text, label)
    budget = byte_value(text, budget_label)
    if budget is None:
        pair = re.search(rf"\b{label}{SEPARATOR}{BYTE_COUNT}{BYTE_UNIT}\s*(?:/|out of|of)\s*"
                         rf"(?:budget\s*:?\s*)?{BYTE_COUNT}", text, re.I)
        if pair:
            budget = parse_bytes(pair[2])
    expect(budget == BUDGET and used is not None and 0 < used <= budget,
           f"Installation status to show positive resident memory used within its {BUDGET}-byte budget",
           f"used={used}, budget={budget}")


def proc_memory(proc):
    try:
        text = Path(f"/proc/{proc.pid}/status").read_text()
    except FileNotFoundError:
        return {}
    values = re.findall(r"^(VmHWM|VmRSS):[ \t]+(\d+)[ \t]+kB$", text, re.M)
    return {key: int(value) * 1024 for key, value in values}


def check_peak(peak):
    expect(peak <= BUDGET, "Bog VmHWM to stay at or below 256 MiB", f"{peak} bytes")


@contextmanager
def watch_peak(bog):
    done = Event()
    breaches = []
    errors = []

    def watch():
        while not done.wait(0.02):
            proc = bog.proc
            if proc is None:
                continue
            try:
                peak = proc_memory(proc).get("VmHWM", 0)
                if peak > BUDGET:
                    breaches.append(peak)
                    proc.kill()
                    return
            except OSError as exc:
                errors.append(exc)
                return

    watcher = Thread(target=watch)
    watcher.start()
    try:
        yield
    finally:
        done.set()
        watcher.join()
        if breaches:
            check_peak(breaches[0])
        if errors:
            raise errors[0]


def journey(args, bog: Bog):
    if not Path("/proc/self/status").is_file():
        raise RuntimeError("Linux /proc is required to measure Bog VmRSS and VmHWM")
    config(bog, ["a", "b"], {"ops": {}, "send": {"a": ["send"]}, "read": {"b": ["search"]}})
    with watch_peak(bog), serving(bog):
        for account, password in ((None, None), ("ops", "wrong")):
            response = request(bog, "GET", "/statusz", account, status=401, password=password)
            challenge = response[1].get("www-authenticate", "")
            expect(re.search(r"(?:^|,)\s*Basic(?:\s|$)", challenge, re.I),
                   "HTTP 401 with a Basic challenge", f"WWW-Authenticate {challenge!r}")
        for account, projects in (("send", set()), ("read", {"b"})):
            request(bog, "GET", "/statusz", account, status=403)
            project_list(bog, request(bog, "GET", "/", account), account, projects)

        home = request(bog, "GET", "/", "ops")
        response = request(bog, "GET", "/statusz", "ops")
        memory = proc_memory(bog.proc)
        for path, reply in (("/", home), ("/statusz", response)):
            cache = directives(reply, "cache-control")
            expect("no-store" in {value.lower() for value in cache},
                   f"GET {path} as ops to return Cache-Control: no-store", repr(sorted(cache)))

        text = status_html(Page(decode(home)))
        for label in ("Writes", "Raw search", "OCSF search"):
            html_state(text, label, "Ready")
        available = html_free_bytes(text)
        expect(available is not None and available > 0,
               "Installation status to show positive filesystem available bytes", repr(available))
        html_memory(text)

        fields = json_object(response)
        status_json(fields, writes="ready", raw="ready", events="ready", free=True)
        used, budget = fields.get("resident_memory_bytes"), fields.get("resident_memory_budget_bytes")
        expect(type(budget) is int and budget == BUDGET and type(used) is int and 0 < used <= budget,
               f"/statusz resident_memory_bytes to be positive within resident_memory_budget_bytes={BUDGET}",
               f"resident_memory_bytes={used!r}, resident_memory_budget_bytes={budget!r}"[:160])
        expect(memory.keys() >= {"VmRSS", "VmHWM"}, "Bog to have readable VmRSS and VmHWM", repr(memory))
        rss = memory["VmRSS"]
        expect(abs(used - rss) <= 16 * 1024**2,
               f"/statusz resident_memory_bytes within 16 MiB of VmRSS ({rss} bytes)", f"{used} bytes")
        check_peak(memory["VmHWM"])

        request(bog, "GET", search_path("b", "query"), "ops", status=403)
        for path, account, wanted in (("/statusz", "ops", {"GET"}), ("/projects/b/query", "read", {"GET", "DELETE"})):
            allow = directives(request(bog, "POST", path, account, status=405), "allow")
            expect(allow == wanted, f"POST {path} Allow to list {', '.join(sorted(wanted))}", repr(sorted(allow)))
        peak = proc_memory(bog.proc).get("VmHWM")
        expect(peak is not None, "Bog to stay running with a measurable VmHWM", "VmHWM missing")
        check_peak(peak)


if __name__ == "__main__":
    run(journey, timeout=60, cleanup=False)
