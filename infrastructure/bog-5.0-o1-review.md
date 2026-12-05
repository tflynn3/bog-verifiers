# Bog 5.0 shared recovery review

The deterministic review runner is owned by `bog-factory`. Apply
[codex-review-race-evidence.patch](codex-review-race-evidence.patch) from that
repository's root to install the change. The default review budgets are 240s for
Go tests, 300s for the Linux command, and 360s for the local wrapper.
The runner streams Go JSON and SSH diagnostics and keeps each run under
`BOG_STATE_DIR/review-race/<sha>/run-*/`, including the last package and test events in
`checks.txt`. The transcript retains any Go goroutine dump and child logs
emitted by the tests. Output held only in a child-process buffer requires
instrumentation in the test that owns it.

Both previous reviews built and vetted successfully before the race test hit the
360s wrapper deadline. Their candidates, `2bac210495e1` and `8888e96a3844`, have
the same tree. A deadline without a Go timeout report leaves the test outcome
unresolved. A Go timeout with the running tests and stack dump is a test failure.
A runner slot error or SSH failure has its own classification.

If the timeout recurs, use disposable baseline and candidate checkouts under the
same scratch directory, at `717ec6631bcc` and `8888e96a3844` for the historical
case. Run from that directory so both trees use one Linux runner slot, toolchain,
and cache. Retain the log outside the scratch directory.

```sh
set -o pipefail
BOG_LINUX_TIMEOUT=1800 bog-linux run -- bash -c '
  for package in ./cmd/bog ./internal/backup ./internal/httpapi; do
    for revision in baseline candidate; do
      printf "\n=== %s %s ===\n" "$revision" "$package"
      status=0
      (cd "$revision" && timeout -k 5s 285s go test -p=4 -race -json -count=1 -timeout=240s "$package") || status=$?
      printf "=== %s %s exit=%s ===\n" "$revision" "$package" "$status"
    done
  done
' 2>&1 | tee "$review_log"
```

Record the package, the named failing or still-running test, and the relevant
stack frames and child output. If both revisions hit an outer deadline, record
the runner diagnostics and leave the cause open until the evidence identifies it.

After the shared recovery change lands, run the pinned managed verifier against
the landed main SHA. The journey runner builds one binary from that SHA and
passes that binary to both journeys.

```sh
SLIPWAY_PARAM_MODE=journeys
SLIPWAY_PARAM_BRANCH=main
SLIPWAY_PARAM_COMMIT="$landed_main_sha"
SLIPWAY_PARAM_JOURNEYS=bog/5.0/O1/J1,bog/5.0/O1/J2
```

Record the main SHA, binary digest and both `JOURNEY` verdicts.
