"""Freeze the 6.4 black-box corpus and its scoring reference from pinned Loghub."""

import csv
import gzip
import hashlib
import io
import ipaddress
import json
import re
import sys
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.request import urlopen

REVISION = "dd61d0952749ee7963bde24220d1be5ede023033"
FAMILIES = ("BGL", "Hadoop", "Spark", "Zookeeper")
EPOCH = datetime(2026, 1, 1, tzinfo=timezone.utc)
COUNT = 2000


def fetch(path):
    with urlopen(f"https://raw.githubusercontent.com/logpai/loghub/{REVISION}/{path}", timeout=15) as response:
        return response.read()


def ipv4(value):
    try:
        ipaddress.IPv4Address(value)
    except ipaddress.AddressValueError:
        return False
    return True


def field_type(values):
    if all(re.fullmatch(r"[+-]?[0-9]+", value) and -(2**63) <= int(value) < 2**63 for value in values):
        return "integer"
    if all(ipv4(value) for value in values):
        return "ipv4"
    return "string"


def references(family, structured):
    groups = defaultdict(dict)
    for index, record in structured.items():
        template = record["EventTemplate"]
        pattern = r"(.+?)".join(map(re.escape, template.split("<*>")))
        match = re.fullmatch(pattern, record["Content"])
        if match:
            groups[template][index] = match.groups()

    eligible = []
    for template, matches in groups.items():
        if len(matches) < 8:
            continue
        slots = []
        for index, values in enumerate(zip(*matches.values())):
            if len(set(values)) >= 2 and all(not re.search(r"\s", value) for value in values):
                kind = field_type(values)
                slots.append({"index": index, "type": kind})
        if len(slots) >= 2:
            slots = slots[:2]
            eligible.append({
                "family": family, "template": template, "slots": slots,
                "rows": {index: [int(captures[slot["index"]]) if slot["type"] == "integer"
                                 else captures[slot["index"]] for slot in slots]
                         for index, captures in matches.items()},
            })
    return sorted(eligible, key=lambda group: (-len(group["rows"]), group["template"].encode("utf-8")))


def build(destination):
    paths = [f"{family}/{family}_2k{suffix}"
             for family in FAMILIES for suffix in (".log", ".log_structured.csv")]
    with ThreadPoolExecutor() as pool:
        sources = dict(zip(paths, pool.map(fetch, paths)))
    rows = [None] * (COUNT * len(FAMILIES))
    by_family = []
    for offset, family in enumerate(FAMILIES):
        path = f"{family}/{family}_2k.log"
        with io.TextIOWrapper(io.BytesIO(sources[path + "_structured.csv"]),
                              encoding="utf-8", errors="replace", newline="") as stream:
            structured = {int(record["LineId"]): record for record in csv.DictReader(stream)}
        if structured.keys() != set(range(1, COUNT + 1)):
            raise ValueError(f"{family} does not have the expected CSV LineIds")
        raw = list(io.BytesIO(sources[path]))
        if len(raw) < COUNT:
            raise ValueError(f"{path} has only {len(raw)} lines")
        joined = {}
        for line_id in range(1, COUNT + 1):
            index = (line_id - 1) * len(FAMILIES) + offset
            source = raw[line_id - 1].removesuffix(b"\n").removesuffix(b"\r")
            stamp = (EPOCH + timedelta(milliseconds=index)).isoformat(timespec="milliseconds")
            rows[index] = {"ts": stamp.replace("+00:00", "Z"), "line": source.decode("utf-8", errors="replace")}
            joined[index] = structured[line_id]
        by_family.append(references(family, joined))

    patterns = [groups[rank] for rank in range(max(map(len, by_family)))
                for groups in by_family if rank < len(groups)][:12]
    if len(patterns) != 12:
        raise ValueError(f"only {len(patterns)} eligible scoring groups")
    payload = json.dumps({"rows": rows, "patterns": patterns}, ensure_ascii=False,
                         separators=(",", ":")).encode("utf-8") + b"\n"
    destination.mkdir(parents=True, exist_ok=True)
    fixture = destination / "fixture.json.gz"
    with fixture.open("wb") as stream, gzip.GzipFile(filename="", fileobj=stream, mode="wb", mtime=0) as output:
        output.write(payload)
    hashes = {path: hashlib.sha256(source).hexdigest() for path, source in sources.items()}
    manifest = {"repository": "https://github.com/logpai/loghub", "revision": REVISION,
                "source_sha256": hashes, "fixture_sha256": hashlib.sha256(fixture.read_bytes()).hexdigest()}
    (destination / "provenance.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    build(Path(sys.argv[1]))
