# Bog 8.4 O4 race review retry

Apply [the conductor patch](codex-review-race-evidence.patch) from the root of
`bog-factory`. After build and vet, the conductor tests the exact candidate
checkout with `go test -race -json -count=1 -timeout=240s` under a 300s Linux
runner deadline. It streams Go JSON and runner stderr and saves both under
`BOG_STATE_DIR/review-race/<full-sha>/run-*/`, alongside a per-run `checks.txt`.
Go includes test binary output and goroutine dumps in the JSON stream.

A Go timeout, race report, or test failure fails the candidate check. An outer
deadline without Go failure evidence triggers a combined run on the recorded
base, followed by package-by-package runs on both revisions through the same
Linux runner. The conductor resumes review once all isolated candidate
packages pass. Any remaining missing candidate verdict leaves the check
inconclusive. Base failures are recorded as comparison evidence.

For a manual retry, use clean detached checkouts of the candidate and the base
recorded by the review. The historical candidates were
`ffd5d6a64ed27bc9a77dbd1ad7c8148de996f626` and
`49c648a3294f7423b40a9efdbc2a5f55d6d91aa1`. This cycle's pinned review base was
`9c7a8e5a2b8fee36fceca2c2c2f61173307e2f69`.

```sh
PYTHONPATH=codex-mcp codex-mcp/.venv/bin/python - "$review_base" "$review_candidate" <<'PY'
import sys
from pathlib import Path

from server import _compare_review_race

verdict, report = _compare_review_race(
    Path(sys.argv[1]), Path(sys.argv[2]),
    ["./cmd/bog", "./internal/httpapi", "./internal/wal"],
)
print(verdict)
print(report)
PY
```

The shared Linux Go test fixture uses three stale `searchObjectServer.bytes`
references on the affected Bog revisions. Apply
[the #247 fixture patch](bog-8.4-linux-fixture.patch) in the Bog checkout being
prepared for qualification and commit it before requesting review. It uses the
existing traffic counter and keeps the transferred-byte assertion. Historical
race evidence uses the original, unmodified revision.
