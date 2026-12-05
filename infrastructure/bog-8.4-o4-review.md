# Bog 8.4 O4 race review retry

Apply [the conductor patch](codex-review-race-evidence.patch) from the root of
`bog-factory`. It preserves the candidate race gate after build and vet. Each
run streams Go JSON and SSH stderr and saves both under
`BOG_STATE_DIR/review-race/<full-sha>/run-*/`. Go folds test binaries' emitted
stderr into the JSON output. The JSON preserves timeout goroutine dumps and race
stacks. The per-run `checks.txt` records the exit code, last package event, and
last test event.

Recover the reviewed candidate by SHA in a disposable checkout. The later
reviewed candidate was `ffd5d6a64ed27bc9a77dbd1ad7c8148de996f626` from
`slipway/47505827-6492-4ba4-bd2d-ada10448719c`. The earlier review used
`49c648a3294f7423b40a9efdbc2a5f55d6d91aa1` from
`slipway/dbebfc07-0084-4a1d-a8eb-153da22df06e`. Use the SHA recorded by the
review being retried. For this cycle the pinned main SHA is
`9c7a8e5a2b8fee36fceca2c2c2f61173307e2f69`.

Run the comparison from the patched conductor using its Python environment.
Pass the two clean detached checkout paths as `review_main` and
`review_candidate`. The comparison runs both revisions serially through the
same qualified `bog-linux` host and slot policy. Every package gets a 240s Go
timeout and a 300s runner deadline with the same CPU and Go parallelism limits.

```sh
PYTHONPATH=codex-mcp codex-mcp/.venv/bin/python - "$review_main" "$review_candidate" <<'PY'
import sys
from pathlib import Path

from server import _compare_review_race

_compare_review_race(
    Path(sys.argv[1]), Path(sys.argv[2]),
    ["./cmd/bog", "./internal/httpapi", "./internal/wal"],
)
PY
```

Keep each package's `checks.txt`, JSON, and stderr with the retry record. A 124
or 137 with no Go failure evidence leaves the race gate inconclusive. A Go
timeout or detected race fails the gate. Cite the package, failing or
still-running test, and trace from the saved JSON. The package comparison
supports diagnosis. The conductor race gate and frozen O4/J1 and O4/J2 still
govern the review.
