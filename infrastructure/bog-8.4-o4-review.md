# Bog 8.4 O4 race review retry

Apply [the review runner patch](codex-review-race-evidence.patch) with
`git apply` from the root of `bog-factory`. It was checked against factory
revision `acdf71e5f3dee8c2ebb6c3dcc8fc43611b1a2965`. After build and vet, the runner tests the exact reviewed Git
revision with `go test -race -json -count=1 -timeout=240s`. When the touched
command package contains the O4 tests, the runner starts with
`TestLiveIngestDuringArchiveReads` and
`TestLiveTailReplaysRepeatedGapsAcrossCheckpoints` and requires passing Go events
for the selected tests. It then runs each full touched package separately. The Linux command
deadline is 300 seconds and the wrapper deadline is 360 seconds. The console
streams Go events and emitted child stderr. Each attempt retains the original
streams and a report under `BOG_STATE_DIR/review-race/<full-sha>/run-*/`. The
report records the SHA, package, exit code, and last package and test events.
Go includes goroutine stacks and test binary output in its JSON events.

An explicit Go failure, data race, or Go test timeout fails the check. Runner
admission and SSH errors are infrastructure errors. An outer exit 124 or 137
without a Go verdict is inconclusive. After an inconclusive run, the reviewer
compares the candidate with its first parent, alternating parent and candidate
on the same native runner for each inconclusive full package. Approval of a Go change requires
passing race evidence on the exact candidate. The parent results provide
diagnostic context.

For the historical #248 comparison, run the following from the patched factory
checkout with `BOG_REPO` pointing to a local Bog repository containing the four
revisions. The command uses clean detached checkouts and the same configured
native Linux runner for each package and revision.

| Candidate | First parent |
| --- | --- |
| `49c648a3294f7423b40a9efdbc2a5f55d6d91aa1` | `4dbe68b12343471ebdd261a2078d03a179a0372e` |
| `ffd5d6a64ed27bc9a77dbd1ad7c8148de996f626` | `2fc19f2e7da5858b864917d11ea2fbb4bcc3a3be` |

```sh
PYTHONPATH=codex-mcp codex-mcp/.venv/bin/python - "$BOG_REPO" <<'PY'
import subprocess
import sys
import tempfile
from pathlib import Path

from server import _compare_review_race

source = Path(sys.argv[1]).resolve()
pairs = (
    ("4dbe68b12343471ebdd261a2078d03a179a0372e", "49c648a3294f7423b40a9efdbc2a5f55d6d91aa1"),
    ("2fc19f2e7da5858b864917d11ea2fbb4bcc3a3be", "ffd5d6a64ed27bc9a77dbd1ad7c8148de996f626"),
)
packages = ["./cmd/bog", "./internal/httpapi", "./internal/wal"]
codes = {"pass": 0, "fail": 1, "infrastructure": 2, "inconclusive": 3}
statuses = []
with tempfile.TemporaryDirectory(prefix="review-history-") as directory:
    parent, candidate = Path(directory) / "parent", Path(directory) / "candidate"
    for checkout in (parent, candidate):
        subprocess.run(["git", "clone", "-q", "--shared", "--no-checkout", source, checkout], check=True)
    for parent_sha, candidate_sha in pairs:
        for checkout, sha in ((parent, parent_sha), (candidate, candidate_sha)):
            subprocess.run(["git", "-C", checkout, "checkout", "-q", "--detach", sha], check=True)
        verdict, report = _compare_review_race(parent, candidate, packages)
        print(f"{candidate_sha} vs {parent_sha}: {verdict}\n{report}", flush=True)
        statuses.append(codes[verdict])
sys.exit(max(statuses))
PY
```

Route a demonstrated fixture or runtime failure through the existing #248 work
with the candidate and parent SHAs, package and test name, and goroutine stacks
from the retained JSON. After a fix, rerun build, vet, and every touched package
on the new composed SHA. If the outer deadline ended the run before Go emitted
stacks, report the active tests as leads and identify the missing evidence.
Historical comparisons use the original revisions, including any fixture
failures. For new revisions, the [#247 fixture patch](bog-8.4-linux-fixture.patch)
shows how to use the traffic counter for the transferred-byte assertion.

## Managed O4 evidence

Use the existing [Job preflight](check_bog84_o4_job.sh) for the pinned verifier
image and Bog SHA, four-CPU allocation, host-local ext4 workspace and pinned
inputs. The patched controller defaults the managed verifier parameter
`artifact_dir` to `/bog-workload`. The standalone `--prepare-o4` command sets this
parameter on the retry manifest. Run `--runtime NAMESPACE JOB` while the
verifier pod is running to check the effective CPU quota, mount and tools.

Before Kubernetes removes the Job or its pods, collect the evidence with
read access to the worker scratch directory. For a separate operator host, use
a copy of the artifact directories announced in each verifier log.

```sh
infrastructure/collect_bog84_o4_job.sh NAMESPACE JOB evidence/JOB /srv/bog-84-workload/scratch
```

The collector saves Job and pod events, pod status (including termination
details), verifier logs, the logged `BOG_RESULT`, and the original
`artifacts/result.json` per pod. It checks report agreement against the
container exit code. Pending pods, missing reports, and partial artifact
uploads are visible in the collected evidence.

## Evidence recovered on 2026-12-05

The retained factory review results for both candidate SHAs above show passing
build and vet followed by exit 124 at the 300-second runner deadline. The
recorded command was `bog-linux test -race -count=1 ./cmd/bog ./internal/httpapi
./internal/wal`. The retained results contain no Go test verdict, verbose
output, JSON events, or stacks. Both candidate race results are inconclusive.

Managed run `bog-journeys-check-o4-19561a7f-9d0efc-5736` in `kagent`
(UID `1571007d-2881-46ef-9cc3-b5dabef6573e`) tested
`19561a7f1b47852ed33dbdc47468a774799fa776`. Both verifier containers exited 2
with reason `Error`, both Jobs ended with `BackoffLimitExceeded`, and the
WorkflowRun recorded `VerificationInfrastructureError`. The retained
`BOG_RESULT` logs classify both attempts as `infra_error`. J1 found overlayfs
and no `/bog-workload` mount. J2 found a one-CPU cgroup quota
(`100000/100000`). Neither attempt produced a release qualification verdict.
The [qualified retry procedure](check_bog84_o4_job.sh) checks these prerequisites.

On the same `19561a7f1b47` revision, native Linux build and vet passed. The
focused uncached race run passed `TestLiveIngestDuringArchiveReads` (6.38s)
and `TestLiveTailReplaysRepeatedGapsAcrossCheckpoints` (4.82s). These are
diagnostic results for this revision. The full touched-package run provides
the separate deterministic race verdict.

The retained Job for `bog-journeys-check-o4-9d42d2b0-5470d9-9616` had a
`100m` CPU request, a one-CPU limit, and no workload volume or worker
selector. Its Kind cluster ran stock kslip v0.3.1 and had neither the
`bog-linux-01` worker nor the `kagent/bog-84-workload` claim. Preparing the
retry from its retained WorkflowRun produced a four-CPU request and limit,
the ext4 scratch and comparator mounts, and the original pinned image and
Bog commit. The manifest needs a qualified destination before submission.

The later retained run `bog-journeys-check-o4-9d42d2b0-ddde4c-3365` had the
same one-CPU limit and no workload volume. Its source context has only the
Kind control-plane node and lacks the workload claim. The retained run
exports successfully with `--prepare-o4-run`, preserving the verifier
digest and Bog commit. A retry requires a benchmark cluster with the worker
and claim.

Run `bog-journeys-check-o4-9d42d2b0-a7406e-5482` reproduced the stock kslip
v0.3.1 Job with a one-CPU limit and no workload volume. Its retained
WorkflowRun rendered a retry with four CPUs and the scratch and comparator
mounts at the original verifier digest. The active cluster had only the
Kind control-plane node and lacked the benchmark claim.

When qualified ext4 scratch is available, the O4 entrypoint can stage the
checkout and build there using the configured `BOG84_WORKDIR` parameter,
the workload mount, or `TMPDIR`. A native Linux smoke test exercised both
frozen entrypoints through CPU qualification into workload setup on ext4.

On 2026-12-06, `bog-journeys-check-o4-9d42d2b0-d03c70-5231` recorded two
infrastructure errors. The active context still runs stock kslip v0.3.1 and
contains only `slipway-e2e-control-plane`. The recovered retry manifest
requests four CPUs, mounts `bog-84-workload` scratch and ClickHouse, and
retains the verifier digest and Bog revision. Destination preflight returned
exit 2 because the context has neither the qualified worker nor the bound
claim. The standalone retry needs a qualified destination.

Run `bog-journeys-check-o4-2eb47a5d-1467df-1031` reproduced the failure
against Bog `2eb47a5d69f464e0caf2ad0f9829f05c17e261a6`. The retained Job
requested 100m CPU with a one-CPU limit and had no workload volume or
node selector. The source context still has only the Kind control-plane
node and no `kagent/bog-84-workload` claim. The retained WorkflowRun can
regenerate the pinned retry manifest for a qualified destination.

When moving between workers, a retained custom workload root can coexist
with a remounted standard claim on the destination. The launcher checks
the mount table for both layouts and verifies ext4 and private directory
creation before starting either journey.
