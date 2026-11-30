# Bog 3.1 incident report review evidence

The two cycle 423 deterministic review records (A2A tasks
`01a22d01-9942-79bb-b374-8358522805b1` and
`01a22d09-e39c-716b-9485-5d783460e6e5`) tested commits `ec1168a2373c` and
`4b3cd6f419cd`. Both commits resolve to tree
`94303a89f66733ae72132b64db5fadc8714b4654`. Both recorded
`TestShippedTimelineWatch` as the first named failure in the retained output.

A fresh Linux-runner checkout of `4b3cd6f419cdc9617fbfd4c8f10cb370117e7177`
reproduced the failure with
`go test -race -count=1 -run '^TestShippedTimelineWatch$' ./cmd/bog` (exit 1).
The traceback identifies the ambiguous locator.

```text
--- FAIL: TestShippedTimelineWatch (1.40s)
    timeline_watch_linux_test.go:74: shipped timeline Watch: exit status 1 (context: <nil>)
        AssertionError: Locator expected to have Value '2026-01-02T00:00:00Z'
        Actual value: None
        Error: strict mode violation: locator("[name=\"start\"]") resolved to 2 elements:
            1) <input required="" name="start" value="2026-01-02T00:00:00Z" placeholder="2026-01-02T00:00:00Z"/> aka get_by_role("textbox", name="Start (UTC)")
            2) <input name="start" type="hidden" value="2026-01-02T00:00:00Z"/> aka locator("#timeline-report-form input[name=\"start\"]")
FAIL	bog/cmd/bog	1.407s
```

The checkout, Go caches, and separate build, temporary and test-data
directories passed write probes with at least 23,466,354 free blocks and
7,639,627 free inodes. Both `/proc/self/status` and `/proc/self/mountinfo`
were readable. The runner slot held its own writable, empty tmpfs with
16,384 free blocks and 1,015,350 free inodes. The EIO and ENOSPC messages
preceding the Playwright traceback in the older review tails do not establish
a runner fault. The focused repro produced the assertion without those messages.

Route the failure to `bog-ui` under issue #188. Scope the Watch test's
`start`, `end`, `key` and `value` lookups to the search form and keep their
value assertions. The report form needs its own fields. Rerun deterministic
review on the completed candidate.

The PR profile passed on `ca132b017ffc077fbdc2ef7cc779daa882f866d6` on Linux
with 18 passing suites and one capability-based skip. The recorded J1 result
on that SHA is a separate rejection (`expected one checkbox for B and one for C;
observed [None, None, 4]`).

After the repair merges, run the pinned 3.1-capable managed verifier with
bundled Chromium and these settings against the resulting main SHA:

```sh
SLIPWAY_PARAM_MODE=journeys
SLIPWAY_PARAM_BRANCH=main
SLIPWAY_PARAM_COMMIT="$resulting_main_sha"
SLIPWAY_PARAM_JOURNEYS=bog/3.1/O1/J1,bog/3.1/O1/J2
```

Record the SHA and both `JOURNEY` verdicts from the managed run. If form or
checkbox lookup fails, replay the failing journey's ingest and timeline GET
on that SHA and retain the returned `/timeline` HTML with the verdict. Use
the captured form, checkbox ownership and Match preview to route the failure.
