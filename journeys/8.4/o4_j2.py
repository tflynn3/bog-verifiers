"""Exercise raw search and hot SSE with nested, multiline, and tenant logs."""

import base64
import hashlib
import json
from pathlib import Path

from archive import Bog, row, run, stamp
from bench import cpus, instant, microstamp
from search import Probe
from small_archive import compare, raw_cases


def fixture(kind):
    rows, indices = [], []
    for i in range(16384):
        text = str(i).encode()
        h = hashlib.sha256(text).hexdigest()
        if kind == "tenants":
            seconds = (7919*i % 16384) * 172800 // 16384
            n = min(255, 65536 // (1+int(h[:4], 16)) - 1)
            item = row(f"GET /tenant/{n}/obj/{h} status=200 bytes={i}", seconds)
        elif kind == "traces":
            frames = [f"svc.{h[8*j:8*j+8]}(C.go:{1+(i+j)%997})" for j in range(3)]
            jwt = base64.b64encode(hashlib.sha256(b"jwt" + text).digest()).decode()
            dump = hashlib.sha512(b"dump" + text).hexdigest()
            item = row("\n".join([f"panic req={h}", *frames, f"jwt={jwt} dump={dump}"]), milliseconds=i)
        else:
            values = ({"us": i % 30001}, {"ok": True}, {"route": f"/v2/{h}"},
                      {"retries": [0, i % 7]}, {"error": {"span": h[32:]}})
            line = json.dumps({"trace_id": h, "pod": f"api-{i%128}", f"k{i%5}": values[i%5]}, separators=(",", ":"))
            item = row(line, milliseconds=i)
        rows.append(item)
        if i >= 137 and (i - 137) % 733 == 0 and len(indices) < 20:
            indices.append((i, h[8:24]))
    return rows, indices


def journey(args, _bog: Bog):
    cpus()
    end = stamp(3*86400)
    for kind in ("k8s", "traces", "tenants"):
        rows, indices = fixture(kind)
        ordered = sorted((instant(item["ts"]), i) for i, item in enumerate(rows))

        def window(rows, i):
            center = instant(rows[i]["ts"])
            lo, hi = center - 50000, center + 50000
            return Probe(microstamp(lo), microstamp(hi), [rows[j] for ts, j in ordered if lo <= ts < hi])

        raw = raw_cases(rows, indices, end, window)
        archive = {key: [(probe, {}, {}) for probe in group] for key, group in raw.items()}
        compare(args, Path(args.workdir) / kind, "m", rows, raw, archive, end,
                writers=16 if kind == "tenants" else 8, tail=True)


if __name__ == "__main__":
    run(journey, timeout=120, cleanup=False)
