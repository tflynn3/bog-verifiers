"""Keep manual backup available with scheduling disabled and reject missing prerequisites."""

import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import Bog, expect, run
from scheduled_backup import (START, check_receipt, command, config, ingest, ndjson_row, private_dir,
                              receipt, request, schedule, serving)

MANUAL = b'{"name":"manual"}'


def disabled(bog, deadline):
    value = schedule(bog, deadline)
    expect(value is None, "GET /statusz backup_schedule to be null when -backup-interval is omitted",
           repr(value)[:140])


def journey(args, bog: Bog):
    deadline = args.deadline - 5
    root = Path(args.workdir).resolve()
    data, backups = (private_dir(root / name) for name in ("data", "B"))
    cfg = config(root / "CFG", ("app",), backup=True)
    bog.data_dir = data
    bog.extra_args = ["-project-config", str(cfg), "-backup-dir", str(backups)]

    with serving(bog, deadline):
        disabled(bog, deadline)
        ingest(bog, deadline, "app", ndjson_row({"ts": START, "line": "manual"}))
        fields, _ = request(bog, deadline, "GET", "/backups", "b", 405)
        allow = [value for header, value in fields if header.lower() == "allow"]
        expect(allow == ["POST"], "GET /backups as b to advertise Allow: POST", repr(allow))
        _, body = request(bog, deadline, "POST", "/backups", "b", 201, body=MANUAL,
                          content_type="application/json")
        captured = receipt("HTTP 201 from POST /backups", body)
        expect(captured[0] == 1, "the HTTP 201 receipt to report rows=1", f"rows={captured[0]}")
        request(bog, deadline, "POST", "/backups", "m", 403, body=MANUAL,
                content_type="application/json")
        check_receipt(bog, deadline, captured, "verify-backup", backups / "manual")
        disabled(bog, deadline)

    for present, value, missing in (("-project-config", cfg, "-backup-dir"),
                                    ("-backup-dir", backups, "-project-config")):
        output = command(bog, deadline, ("-backup-interval", "5s", "-data-dir", data, present, value),
                         seconds=2, status=2)
        diagnostic = " ".join(
            re.split(r"(?im)^usage(?:\s+of\b|:)", stream.decode("utf-8", errors="replace"), maxsplit=1)[0]
            for stream in output
        )
        expect(re.search(rf"(?<![\w-])-?{re.escape(missing[1:])}(?![\w-])", diagnostic) is not None,
               f"bog -backup-interval with {present} to name missing {missing}",
               repr(diagnostic[:200]))


if __name__ == "__main__":
    run(journey, timeout=50, cleanup=False)
