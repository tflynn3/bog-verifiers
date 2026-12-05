# Bog 8.4 O4 race review retry

Apply [the review runner patch](codex-review-race-evidence.patch) from the root of
`bog-factory`. After build and vet, the runner tests the exact reviewed Git
revision with `go test -race -json -count=1 -timeout=240s`. The Linux command
deadline is 300 seconds and the wrapper deadline is 360 seconds. The console
streams Go events and emitted child stderr. Each attempt retains the original
streams and a report under `BOG_STATE_DIR/review-race/<full-sha>/run-*/`. The
report records the SHA, package, exit code, and last package and test events.
Go includes goroutine stacks and test binary output in its JSON events.

An explicit Go failure, data race, or Go test timeout fails the check. Runner
admission and SSH errors are infrastructure errors. An outer exit 124 or 137
without a Go verdict is inconclusive. After an inconclusive run, the reviewer
compares the candidate with its first parent, alternating parent and candidate
on the same native runner for each package. Approval of a Go change requires
passing race evidence on the exact candidate. The parent results provide
diagnostic context.

For the historical #248 comparison, use clean detached checkouts of each pair
on one configured native Linux runner. Pass the parent checkout as
`review_parent` and the candidate checkout as `review_candidate`.

| Candidate | First parent |
| --- | --- |
| `49c648a3294f7423b40a9efdbc2a5f55d6d91aa1` | `4dbe68b12343471ebdd261a2078d03a179a0372e` |
| `ffd5d6a64ed27bc9a77dbd1ad7c8148de996f626` | `2fc19f2e7da5858b864917d11ea2fbb4bcc3a3be` |

```sh
PYTHONPATH=codex-mcp codex-mcp/.venv/bin/python - "$review_parent" "$review_candidate" <<'PY'
import sys
from pathlib import Path

from server import _compare_review_race

verdict, report = _compare_review_race(
    Path(sys.argv[1]), Path(sys.argv[2]),
    ["./cmd/bog", "./internal/httpapi", "./internal/wal"],
)
print(verdict)
print(report)
sys.exit({"pass": 0, "fail": 1, "infrastructure": 2, "inconclusive": 3}[verdict])
PY
```

If a candidate test hangs, give the existing #248 owner the candidate and
parent SHAs, package and test name from the Go timeout, and goroutine stacks
from the retained JSON. If the outer deadline ended the run before Go emitted
stacks, report the active tests as leads and identify the missing evidence.
Historical comparisons use the original revisions, including any fixture
failures. For new revisions, the [#247 fixture patch](bog-8.4-linux-fixture.patch)
shows how to use the traffic counter for the transferred-byte assertion.
