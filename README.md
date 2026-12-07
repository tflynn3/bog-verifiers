# bog-verifiers

The Cycle 7 PR gate uses Bog `be7f937a1025a57166d15888727012ed4989a6b4` as
its reference. The verifier fetches the requested
branch, checks out the exact commit, and builds `./cmd/bog` with Go 1.27 on Linux.
It launches Bog in a private data directory on a local filesystem and drives
its HTTP API from a separate process. Recovery checks use stopped copies of
the documented WAL and commit marker.

## Slipway entrypoint

- PR verification uses `SLIPWAY_REPOSITORY`, `SLIPWAY_CANDIDATE_BRANCH`, and
  `SLIPWAY_CANDIDATE_COMMIT`. The fetched branch tip must match the full SHA.
  Standalone runs can set `SLIPWAY_PARAM_MODE=smoke` and supply
  `SLIPWAY_PARAM_BRANCH`, `SLIPWAY_PARAM_COMMIT`, and optionally
  `SLIPWAY_PARAM_REPOSITORY`. Run the same entrypoint on the baseline and
  each PR head. The fetched history must contain the Cycle 7 reference for
  the paired smoke and WAL handoffs.
- Set `SLIPWAY_PARAM_REQUIRE_QUERY_RESPONSE_BYTES=1` on the candidate
  verification step for the PR implementing #7. That run rejects a binary
  whose `-help` lacks `-query-max-response-bytes`. Leave the parameter unset
  for baseline runs and unrelated tracks, where that missing flag skips
  only the response byte suite.
- Set `SLIPWAY_PARAM_REQUIRE_QUERY_ADMISSION=1` on the #19 release candidate
  verification step. The gate requires both `-query-concurrency` and
  `-query-work-budget` in `-help` and passing reports for both suites. The
  published report must match the tested SHA, profile, and completion record.
  Leave the parameter unset for baseline runs and unrelated tracks. Each
  missing flag marks its own suite as skipped with `coverage: unavailable`
  in `BOG_RESULT`. The existing query, ingest, pagination, and recovery
  suites still run.
- With the same candidate inputs, use `--full`, `--compare`, or
  `SLIPWAY_PARAM_MODE=full` or `compare` for the paired post-cycle matrix and
  WAL handoffs against `4ff49aae9672cf5aec8e3fbd20ffe0a84ae15bc0`.
  Both revisions must be present in the fetched history and build before the
  suites start. A missing or unbuildable candidate fails at checkout or build.
  A missing or unbuildable pinned baseline is an infrastructure error.
- `SLIPWAY_PARAM_MODE=post-cycle` also gates controlled log replay performance
  against `be7f937` and the pre-Bloom reference `4ff49aa`. For a standalone step,
  use `SLIPWAY_INPUT_TESTEDCOMMIT` to select an exact commit reachable from
  `main`. Set `SLIPWAY_PARAM_REPOSITORY` to override the default Slipway remote.
- `--legacy` or `SLIPWAY_PARAM_MODE=legacy` checks the pinned Cycle 1 build
  `25d0c0acc103bd73f0552a8f10240c8d8c1d023d`, which predates the paged API.
  Standalone runs default to that SHA on `main` and accept
  `SLIPWAY_PARAM_REPOSITORY`.
- `SLIPWAY_PARAM_MODE=indexed` runs the historical indexed comparison against
  Cycle 1 with its original workload and ratio targets. It accepts the same
  candidate inputs as post-cycle mode.
- The image runs as UID and GID 65532. Exit 0 passes. Exit 1 rejects and writes
  a diagnostic to stderr and to the runner's `/dev/termination-log`. Exit 2
  denotes an infrastructure error. Overall watchdogs are four minutes for
  the PR and legacy runs, 30 minutes for `--full`, and two hours for the
  historical indexed comparison.
- The disk suites use a private, writable 1–128 MiB Linux mount, such as the
  default 64 MiB container `/dev/shm`. `SLIPWAY_PARAM_ENOSPC_MOUNT` selects
  another suitable mount.

### Bog 8.3 benchmark storage

`bog/8.3/O1/J3` and `bog/8.3/O3/J1` require writable ext4 on
`bog-linux-01`. The runner checks `SLIPWAY_PARAM_BOG83_WORKDIR` when set,
otherwise it tries `/bog-workload`, the verifier workspace, and the system
temporary directory in order. It creates a private directory on the first
writable ext4 location. Both the runner and the frozen scripts check the
filesystem type.

For managed jobs, register `bog-linux-01` as a Kubernetes worker. Prepare
`/srv/bog-workload` on its benchmark disk, verify `findmnt -n -o FSTYPE
--target /srv/bog-workload` reports `ext4`, and make the directory writable by
UID/GID 65532. Apply the [local volume and claim](infrastructure/bog-8.3-ext4-storage.yaml)
in the Job's namespace (the supplied manifest uses `kagent`).

Deploy kslip v0.2.0 with [the controller patch](infrastructure/kslip-v0.2.0-bog-8.3-ext4.patch).
It schedules the affected Job on `bog-linux-01` and mounts the `bog-83-ext4`
claim at `/bog-workload`. The Job also sets the verifier's workspace parameter
to that mount. The runner creates and cleans up a private directory there for
each journey. Make the pinned verifier image available to the worker's container
runtime.

An image rebuild updates the Verifier registration. The kslip controller
deployment supplies the Job's volume and scheduling configuration. Before
retrying, check that the benchmark node is Ready, the claim is Bound, and the
generated Job template contains the node selector and workload mount. For
externally generated Jobs, apply the
[Job patch](infrastructure/bog-8.3-ext4-job.patch.yaml) before creation.

### Bog 8.4 local intake benchmark Job

`bog/8.4/O1/J3` on `bog-linux-01` needs four CPUs and writable ext4
scratch. On the Kubernetes worker, run
`sudo infrastructure/provision_bog84_o4.sh --scratch-only` to prepare
`/srv/bog-84-workload/scratch` and check writes as UID/GID 65532. Bind the
[local volume and claim](infrastructure/bog-8.4-o4-storage.yaml) in the
verifier Job's namespace. The Job mounts the claim's `scratch` subdirectory
at `/bog-workload`. The patched controller sets `BOG84_WORKDIR` to that
mount unless the Job supplies an explicit override. It also sets `TMPDIR`
to the mount for subprocesses that allocate temporary files. An override of
`BOG84_WORKDIR` must point to writable ext4 in the pod.
If the qualified worker's ext4 disk is mounted elsewhere, set
`BOG84_WORKLOAD_ROOT` to a dedicated directory on that disk when running the
host provisioner and when rendering storage or checking the Job. The claim
still exposes its `scratch` subdirectory at `/bog-workload` in the pod.
Place the ext4 mount at or above the workload root. The local PV binds the
root before resolving `scratch`, so a separate mount at `scratch` is outside
the bind. Worker preflight checks both paths before a retry.
If the default mount is absent and the Job still passes
`BOG84_WORKDIR=/bog-workload`, the runner can use a qualified alternate
claim mount named by `BOG84_O4_WORKLOAD` or a verifier-visible
`BOG84_WORKLOAD_ROOT` (also accepted as a Slipway parameter). The configured
workload root can expose the full claim with a `scratch` child or mount
scratch directly. If `BOG84_WORKDIR` names the configured workload root, the
runner checks its `scratch` child first.
An explicit `BOG84_WORKDIR` can also point to a full claim mounted at a custom
path without a workload alias. If the root fails qualification, the runner
checks its `scratch` child for writable ext4.
If a retained workspace path now resolves to a filesystem such as overlay or
tmpfs, the runner also tries configured temporary directories, its own
workspace, the configured artifact directory, and the standard Linux
temporary directories (`/tmp` and `/var/tmp`). A dangling workspace symlink
is treated as a missing path. Each fallback requires ext4 and successful
private directory creation.
With no explicit override, the runner also checks the worker's provisioned
`/srv/bog-84-workload/scratch` directory and the standard Linux temporary
directories. Each fallback must support creating private scratch on ext4.
The verifier uses the same ext4 lookup for checkout and build staging, and
sets `TMPDIR` and `GOTMPDIR` to its private staging directory when that
lookup succeeds. If the usual paths fail, the runner also checks ext4 bind
mounts whose filesystem root identifies the provisioned workload directory
or its `scratch` subdirectory. It also recognizes a scratch bind at a
verifier-visible kubelet `volume-subpaths/bog-84-workload/verify/<index>`
target when the workload claim is the root of its ext4 filesystem. An
overlay-only Job remains an infrastructure error. A cluster without the
qualified worker and bound claim needs a retry on a qualified destination.

Managed runs require the patched kslip controller described below to add the
mount when it creates the Job. For local O1/J3, the controller maps retained
workspace and artifact paths under `/srv/bog-84-workload`, `/bog-workload`, or
the absolute `BOG84_WORKLOAD_ROOT` parameter to the scratch mount. It also
defaults evidence storage to that mount. To prepare a retry from an existing
Job and check the destination cluster, run

```sh
infrastructure/check_bog84_o4_job.sh --prepare-o1 kagent FAILED_JOB > retry.json
BOG84_RETRY_WORKER_SSH=ops@benchmark-worker \
  infrastructure/check_bog84_o4_job.sh --preflight-o1 kagent retry.json
```

To submit directly from an existing Job, run
`infrastructure/check_bog84_o4_job.sh --retry-o1-job kagent FAILED_JOB benchmarks`.
Set `BOG84_RETRY_WORKER_SSH` for the qualified destination worker. This path
replaces a stale workspace override with the claim's mounted scratch root,
then checks the destination Job, Pod, and worker before submission.
Both direct O1 retry commands provision a missing `bog-84-workload` claim
on the destination before those checks. If the matching static claim already
exists in Pending, the retry applies only the backing volume and waits for
the claim to bind. For an existing qualified claim, the
retry repairs missing or unwritable ext4 scratch after Job and Pod admission
checks and repeats the write probe as UID 65532 before submission.

If Kubernetes has already collected the failed Job, prepare the retry from the
retained WorkflowRun's O1 step. A rejected O1 step is also eligible when its
diagnostic lists O1/J3 among the journeys that could not run. The retry still
runs the full selection, including any sibling journeys that previously rejected.
It uses the recorded verifier image digest and the step's pinned repository
inputs. The retained-run retry sets the workspace to the claim's mounted scratch
root, `/bog-workload`, even if the failed step specified a stale workspace.
A retry prepared from a saved Job manifest also replaces its workspace
override with the mount root checked by worker preflight.

```sh
infrastructure/check_bog84_o4_job.sh --prepare-o1-run kagent FAILED_WORKFLOWRUN o1 > retry.json
```

To submit directly from a retained run, use the source Kubernetes context and
set `BOG84_RETRY_KUBECONFIG` for the qualified destination if needed. Set
`BOG84_RETRY_WORKER_SSH` to the destination worker's SSH login with access to
`sudo -n` for the scratch check. The command verifies the claim and Job and
Pod admission, then checks ext4 and private directory creation as UID 65532
on the worker before submitting.

```sh
BOG84_RETRY_WORKER_SSH=ops@benchmark-worker \
  infrastructure/check_bog84_o4_job.sh --retry-o1-run kagent FAILED_WORKFLOWRUN o1 benchmarks
```

If the source cluster lacks the qualified worker, prepare the retry for a
namespace on a cluster that has it. Supply a Git endpoint reachable from that
cluster when the original endpoint uses source-cluster DNS. The retry keeps the
original verifier image digest, journey selection, branch, and commit. If the
image is only available in the source cluster, publish it to a registry the
destination can pull from and set `BOG84_RETRY_IMAGE` to that mirror at the same
digest. Prepare the ext4 scratch on the destination worker, then render the
local volume and claim for the destination namespace and hostname. For a
destination with no existing `bog-84-workload` volume, apply the rendered
manifest before running preflight.

On a qualified destination where the worker is already registered with
Kubernetes, `BOG84_RETRY_WORKER_SSH=ops@benchmark-worker infrastructure/check_bog84_o4_job.sh --provision-o1 benchmarks`
prepares ext4 scratch on the worker, applies the local volume and claim, and
checks the binding. Run it with the destination Kubernetes context and the
same workload root and hostname configuration used to prepare the retry.

```sh
BOG84_RETRY_NAMESPACE=benchmarks BOG84_RETRY_REPOSITORY=https://git.example/bog.git \
  BOG84_RETRY_IMAGE="registry.example/bog-verifier@$original_digest" \
  infrastructure/check_bog84_o4_job.sh --prepare-o1 kagent FAILED_JOB > retry.json
infrastructure/check_bog84_o4_job.sh --storage-o1 benchmarks > workload.json
kubectl --kubeconfig /path/to/benchmark.kubeconfig apply -f workload.json
KUBECONFIG=/path/to/benchmark.kubeconfig BOG84_RETRY_WORKER_SSH=ops@benchmark-worker \
  infrastructure/check_bog84_o4_job.sh --preflight-o1 benchmarks retry.json
```

The prepared retry sets `TMPDIR=/bog-workload` and uses that mount for its
workspace and verifier artifacts. This replaces any artifact directory retained
from the source Job. Preflight checks the destination worker and local claim. It uses
server-side dry-run for both the Job and its
verifier Pod to check that admission preserves the scratch mount, temporary
directory, and four-CPU configuration. It then uses
`BOG84_RETRY_WORKER_SSH` to verify that UID 65532 can create private
scratch on ext4 before submitting the prepared Job.
If the qualified `bog-linux-01` host is registered under another Kubernetes
hostname label, set `BOG84_O1_NODE` to that label for both preparation and
preflight, and when rendering storage. Point `BOG84_RETRY_WORKER_SSH` at the
physical worker. Preflight checks that its short hostname is `bog-linux-01`
and that UID 65532 can create private ext4 scratch at the path backing the claim.
For managed Jobs, set `BOG84_WORKLOAD_NODE` to that label when rendering
storage with `--storage-o1` and when running `--rollout-o1` and
`--preflight-o1-managed`. Both commands verify the local claim and check ext4
scratch as UID 65532 over SSH. The rollout provisions a missing claim, completes
a matching Pending claim, or repairs scratch on an existing qualified claim
before updating the controller image and workload hostname together.

```sh
BOG84_KSLIP_IMAGE="$controller_digest_reference" BOG84_RETRY_WORKER_SSH="$worker_ssh" \
  infrastructure/check_bog84_o4_job.sh --rollout-o1 kagent
BOG84_KSLIP_IMAGE="$controller_digest_reference" BOG84_RETRY_WORKER_SSH="$worker_ssh" \
  infrastructure/check_bog84_o4_job.sh --preflight-o1-managed kagent
```

Once the submitted retry is running, use the same Kubernetes context and
`BOG84_O1_NODE` setting to check the actual Pod's placement, CPU affinity,
writable ext4 scratch as UID 65532, and bundled intake inputs.

```sh
infrastructure/check_bog84_o4_job.sh --runtime-o1 benchmarks RETRY_JOB
```

### Bog 8.4 O2 benchmark Jobs

O2/J2 and O2/J3 require four usable CPUs. The benchmark Job requests and
limits four CPUs on `bog-linux-01` and uses the namespace's
[`bog-84-workload` local claim](infrastructure/bog-8.4-o4-storage.yaml). O2/J2
uses the pinned ClickHouse comparator from the claim's `tools` directory.
O2/J3 uses the frozen density bundle from the claim's `density` directory,
mounted read-only at `/fixtures/density`. The Job sets `BOG84_DENSITY` to that
mount path unless the operator supplies a different bundle location.

On the worker, publish ClickHouse 26.12.1.1370 and build the density bundle
from the approved Loghub archives using the CLP Core executable. Verify the
inputs as UID/GID 65532 before creating the Job.

```sh
sudo infrastructure/provision_bog84_o4.sh /path/to/clickhouse
sudo infrastructure/provision_bog84_density.sh /path/to/archives /path/to/clp \
  /srv/bog-84-workload
sudo infrastructure/provision_bog84_o4.sh --check-o2
```

On a native Linux runner, the verifier can discover those same inputs in
`/srv/bog-84-workload` or the worker root set in `BOG84_WORKLOAD_ROOT`.
It uses the provisioned `scratch` directory when `/bog-workload` and an
explicit workspace are absent. A full workload claim mounted at
`/bog-workload` or `BOG84_O4_WORKLOAD` supplies `scratch/`, `tools/clickhouse`,
and `density/` from the same root. Custom comparator and density paths take
precedence. If the controller's default paths are absent, the launcher can
resolve them from the full claim, provisioned worker directories, or ext4
bind mounts of those directories at alternate paths. O2/J2 still checks the
verifier process's CPU quota and affinity.

Managed runs need the [patched kslip controller](infrastructure/kslip-v0.3.1-bog-8.4-o4-job.patch)
before the next Job is generated. The [controller publication workflow](.github/workflows/publish-bog84-controller.yml)
runs when its definition or controller patch changes on `main` and can also be
dispatched manually. It tests the patched Job builder and executes both frozen
O2 entrypoints through workload setup with repaired Job inputs before publishing
an amd64/arm64 image. Use the digest from its job summary and the SSH destination of the
qualified worker. The controller tested at verifier revision `2523875` is
`ghcr.io/tflynn3/bog-verifiers/kslip-controller@sha256:b198f5b5722d6aa7f592eb3b74799b47bef7989d770e35ffecf1a94c9f7e6591`.
On a qualified cluster, the O2 rollout can create a missing static workload
binding, complete a matching Pending claim, or repair scratch on an existing
claim. It verifies ext4 scratch, ClickHouse and the density bundle as UID 65532
on the worker before updating the controller. The SSH user needs
noninteractive sudo. Set `BOG84_RETRY_CLICKHOUSE_SOURCE` to the absolute path
of the pinned executable on the worker if rollout or retry needs to install
it. Provision the verified density bundle on the worker before rollout or
retry using `provision_bog84_density.sh`.

If an approved prebuilt bundle is already staged on the worker, set
`BOG84_RETRY_DENSITY_SOURCE` to its absolute directory directly under
`BOG84_WORKLOAD_ROOT`. During rollout or standalone retry preflight, a failed
density check triggers checksum verification as UID 65532 and an atomic move
into the claim's `density` directory. An empty kubelet subPath can be replaced.
An occupied destination fails without replacing its contents.

```sh
BOG84_KSLIP_IMAGE="$controller_digest_reference" BOG84_RETRY_WORKER_SSH="$worker_ssh" \
  infrastructure/check_bog84_o4_job.sh --rollout-o2 kagent
BOG84_KSLIP_IMAGE="$controller_digest_reference" BOG84_RETRY_WORKER_SSH="$worker_ssh" \
  infrastructure/check_bog84_o4_job.sh --preflight-o2-managed kagent
infrastructure/check_bog84_o4_job.sh --runtime kagent NEW_JOB
```

The managed preflight compares the running controller configuration with the
expected image digest and checks the worker and fixture bundle. The patched controller
maps retained O2 paths under a configured `BOG84_WORKLOAD_ROOT` to the Job's
scratch, ClickHouse and density mounts. Submit a fresh managed run after rollout
and use its Job name for the runtime check, which verifies actual CPU quota,
affinity and mounted inputs.

For a standalone retry, export the failed
Job to a cluster with the qualified worker and bound claim. The retry keeps
the original commit, verifier image digest, and all selected journeys.
Set `BOG84_RETRY_REPOSITORY` or `BOG84_RETRY_IMAGE` when the destination needs
a reachable Git endpoint or a mirror of the original verifier digest. The
pinned verifier image must support the destination worker's architecture.
For a standalone O2 retry on a qualified worker with a different
`kubernetes.io/hostname` label, export `BOG84_O2_NODE` with that label when
preparing, preflighting and checking the retry. Set the destination PV's
hostname affinity to the same label and bind it to the retry namespace's
`bog-84-workload` claim. On that worker, set `BOG84_O2_NODE` to its short
hostname when running `provision_bog84_o4.sh` to prepare or check the O2 inputs.
For a destination without an existing workload volume, render the matching
PV and claim with `infrastructure/check_bog84_o4_job.sh --storage-o2 benchmarks`.
Apply that manifest in the benchmark cluster after provisioning the worker's
ext4 directories and fixtures.

```sh
BOG84_RETRY_NAMESPACE=benchmarks \
  infrastructure/check_bog84_o4_job.sh --prepare-o2 kagent FAILED_JOB > retry.json
KUBECONFIG=/path/to/benchmark.kubeconfig \
  infrastructure/check_bog84_o4_job.sh --preflight-o2 benchmarks retry.json
```

To prepare, preflight and submit directly from the retained Job, run
`infrastructure/check_bog84_o4_job.sh --retry-o2-job kagent FAILED_JOB benchmarks`.
Keep `KUBECONFIG` pointed at the source cluster and set `BOG84_RETRY_KUBECONFIG`
for the destination cluster. Set `BOG84_RETRY_WORKER_SSH` to the qualified
worker so preflight can check scratch and the selected fixtures as UID 65532.

If the failed Job has been collected, prepare the retry from the retained
WorkflowRun and its O2 step. Recovery accepts an infrastructure-error attempt
or a rejection whose summary identifies a selected O2/J2 or O2/J3 journey that
could not run. It requires a digest-pinned verifier image, a static repository,
branch and full commit SHA, and an explicit verifier timeout. The reconstructed
Job uses the destination claim's verified scratch root at `/bog-workload`.

```sh
BOG84_RETRY_NAMESPACE=benchmarks \
  infrastructure/check_bog84_o4_job.sh --prepare-o2-run kagent FAILED_WORKFLOWRUN o2 > retry.json
```

To prepare, preflight and submit a retained WorkflowRun in one command, use
`--retry-o2-run kagent FAILED_WORKFLOWRUN o2 benchmarks`. Set
`BOG84_RETRY_KUBECONFIG` for the destination cluster. The retry command
requires `BOG84_RETRY_WORKER_SSH` with noninteractive sudo on the destination
worker. Both O2 retry commands can create the static workload binding when
the claim is missing, complete a matching Pending claim, or repair ext4 scratch
on an existing qualified claim. They check scratch and the selected fixtures
as UID 65532 before creating a Job. Provision the selected density input on the
worker ahead of the retry. The command prints the new Job name
for runtime checks.

The preflight checks the worker and claim, then uses Kubernetes server-side
dry runs for both the Job and its Pod template. It checks that Pod admission
preserves the selected journeys, pinned image and source checkout, benchmark input paths,
four-CPU provisioning, and the required mounts. The standalone retry defaults
the workspace to `/bog-workload` and writes matching `KSLIP_PARAM_*` and
`SLIPWAY_PARAM_*` values for the workspace and selected O2 comparators so the
factory adapter and direct verifier entrypoint resolve the same inputs.
When a retained run specifies `/bog-workload/tools/clickhouse` or
`/bog-workload/density` from the full-claim layout, the retry maps those
inputs to the read-only comparator and density mounts on the same claim.
A retained run that specifies `BOG84_WORKLOAD_ROOT` can also use its
`tools/clickhouse` and `density` children. The retry maps those source worker
paths to the destination claim's corresponding mounts.
After submitting the O2 retry, use `--runtime-o2 NAMESPACE JOB` to check
the running verifier and its placement on the qualified worker. The checker
first compares the live Pod's CPU resources, mounts, selected journeys and
pinned inputs with its Job, then checks effective CPU quota and affinity,
the scratch filesystem, comparator version, and fixture checksums inside
the Pod.

If the source cluster reports both a one-CPU quota and a missing density
bundle, inspect its controller and local claim before retrying there. A
cluster without a qualified worker and bound workload claim can export the
retained run with `--prepare-o2-run` for a destination that has both.

### Bog 8.4 O4 benchmark Jobs

Both O4 journeys need a four-CPU verifier Job on `bog-linux-01`. O4/J1
requires writable ext4 scratch. Run
`sudo infrastructure/provision_bog84_o4.sh /path/to/clickhouse` on that worker
with the Linux ClickHouse 26.12.1.1370 executable. The script creates private
ext4 scratch for UID/GID 65532 and verifies the comparator under that identity
before publishing it at `/srv/bog-84-workload/tools/clickhouse`. Register the
worker with Kubernetes, render the local PV and claim for the destination
namespace with `infrastructure/check_bog84_o4_job.sh --storage-o4 NAMESPACE`,
and bind them there. Make the pinned verifier image available on the worker.
Recheck the scratch and comparator as UID 65532 with
`sudo infrastructure/provision_bog84_o4.sh --check-o4` before retrying.
If the qualified Linux worker is registered under another hostname, use
`BOG84_WORKLOAD_NODE` when preparing and checking the worker, rendering its
local storage, and preparing and checking the Job. Keep the O4/J1 verifier
parameter `BOG84_HOST` at its default of `bog-linux-01`. Set
`BOG84_WORKLOAD_ROOT` consistently if the worker's ext4 volume is mounted at a
different path. When the provisioned tree is already visible inside the verifier
at an alternate mount, set the workflow parameter `bog84_workload_root` to that
path. The verifier discovers its `scratch` directory and `tools/clickhouse`
there and qualifies scratch as writable ext4 before launching O4.
If the default `/bog-workload` mount is absent or unqualified, staging and both
journeys also check the configured worker tree and temporary directories for
writable ext4 scratch, including when the Job passes `BOG84_WORKDIR=/bog-workload`.
Default artifact output follows the qualified scratch. O4/J2 and its runtime
probe can use the tree's ClickHouse when `/bog-tools/clickhouse` is absent.
For a direct launch with the whole provisioned tree mounted at `/bog-workload`
or exposed through `BOG84_O4_WORKLOAD`, staging and both journeys use its
`scratch` directory when it qualifies. O4/J2 can find the provisioned executable
in `tools/clickhouse` on the same mount. Explicit workspace and comparator
parameters take precedence.

For a managed run, set `BOG84_KSLIP_IMAGE` to the published
[patched kslip controller](infrastructure/kslip-v0.3.1-bog-8.4-o4-job.patch)
digest and set `BOG84_RETRY_WORKER_SSH` to the qualified worker's SSH login
with noninteractive sudo. Run `infrastructure/check_bog84_o4_job.sh --rollout-o4 NAMESPACE`
against the benchmark cluster before submitting a new WorkflowRun. This binds
the static local claim if it is absent or Pending and repairs missing or
unwritable scratch on a qualified ext4 volume. It verifies scratch as UID 65532
and checks the provisioned ClickHouse before rolling out the controller. Use
`--preflight-o4-managed NAMESPACE` to recheck the worker
and deployed controller. For a standalone retry, prepare a fresh manifest
from the failed Job, retaining its pinned image, commit, and journey selection.
Run the preflight against the destination cluster with `BOG84_RETRY_WORKER_SSH`
set to the workload node's SSH login. It verifies that UID 65532 can create
private scratch on ext4 and checks the provisioned comparator when selected.
On a native Linux runner with scratch configured through `GOTMPDIR`, the verifier
can use that directory for staging and both journeys if it is writable ext4.

```sh
infrastructure/check_bog84_o4_job.sh --prepare-o4 kagent FAILED_JOB > retry.json
infrastructure/check_bog84_o4_job.sh --preflight-o4 kagent retry.json
```

If Kubernetes has collected the failed Job, recover a fresh manifest from the
retained WorkflowRun step. Recovery accepts a final infrastructure error or an
aggregate rejection that names a selected O4 journey that could not run. The
retry runs the full original selection with the digest-pinned verifier image
and static repository, branch, and commit inputs.
Standalone O4 retries carry matching KSLIP and Slipway inputs so the selection
and tools reach the pinned verifier even when it starts directly. They place
temporary tool files and artifacts on the mounted workload volume. Preparation
sets both workspace parameters to `/bog-workload`, the scratch root checked by
the worker preflight.

```sh
infrastructure/check_bog84_o4_job.sh --prepare-o4-run kagent WORKFLOWRUN o4 > retry.json
```

If the source cluster has no qualified worker or claim, export the retry for
the benchmark cluster. Set `BOG84_RETRY_REPOSITORY` when the destination
cannot reach the original Git endpoint. Set `BOG84_RETRY_IMAGE` to a
destination-accessible mirror at the original verifier image digest if the
image is only loaded in the source cluster. The ClickHouse mount is still added
for O4/J2 when it uses the provisioned comparator. If the source Job used a
relocated workload root, preparation rebinds its `tools/clickhouse` path to
`/bog-tools/clickhouse` on the destination claim.

```sh
BOG84_RETRY_NAMESPACE=benchmarks \
BOG84_RETRY_REPOSITORY=https://git.example/bog.git \
BOG84_RETRY_IMAGE="registry.example/bog-verifier@${VERIFIER_DIGEST}" \
  infrastructure/check_bog84_o4_job.sh --prepare-o4 kagent FAILED_JOB > retry.json
KUBECONFIG=/path/to/benchmark.kubeconfig \
  infrastructure/check_bog84_o4_job.sh --preflight-o4 benchmarks retry.json
```

To submit a retry from a failed Job that still exists, use
`--retry-o4-job kagent FAILED_JOB benchmarks`. This keeps the original
Job's source lease and init containers, when present. After the Job is
collected, use `--retry-o4-run kagent WORKFLOWRUN o4 benchmarks`.
Both commands accept the repository and image overrides above. Set
`BOG84_RETRY_KUBECONFIG` for the destination cluster, or set
`BOG84_RETRY_CONTEXT` to select a benchmark context from the same kubeconfig.
With a separate kubeconfig, the retry uses its current context unless
`BOG84_RETRY_CONTEXT` selects another context in that file.
The command recovers the manifest from the current source context, then uses
the destination for storage provisioning, Job and Pod admission checks, and
submission. It prints the new Job name.

Both retry commands require `BOG84_RETRY_WORKER_SSH` to reach
the physical `bog-linux-01` worker with `sudo -n`. If Kubernetes uses a
different hostname label for that worker, set `BOG84_WORKLOAD_NODE` to the
label for Job placement and volume affinity. If the destination claim is
absent or its matching static claim is Pending, the retry prepares scratch and binds the
local volume. With a Bound claim, it can repair missing or unwritable scratch
after Job and Pod admission checks. The worker probe checks the local volume's
`scratch` directory for ext4 and tests private directory creation as UID 65532.
It also checks the pinned ClickHouse executable when O4/J2 uses the workload
claim's comparator.
If that check fails because the worker has no usable ClickHouse, set
`BOG84_RETRY_CLICKHOUSE_SOURCE` to the absolute path of an existing
ClickHouse 26.12.1.1370 executable on the destination worker. The O4 retry,
`--preflight-o4` with worker SSH, and `--rollout-o4` can install it into the
claim after checking ext4 scratch as UID 65532. The worker validates the
staged executable before publishing it and checks the installed copy before
the retry or rollout proceeds.

The server-side dry runs check the admitted Job and Pod for the workload
mount, four-CPU allocation and verifier identity before any workload starts.
Run `infrastructure/check_bog84_o4_job.sh --runtime-o4 NAMESPACE JOB` for a
standalone retry. It checks that the live Pod is bound to the node with the
configured hostname label, then probes effective CPU quota, affinity,
scratch filesystem, and tools inside the verifier container.
For either O4 journey the patched controller sets `TMPDIR`, `BOG84_WORKDIR`,
and `artifact_dir` to the qualified `/bog-workload` scratch mount. For O4/J2 it
maps the claim's ClickHouse path to `/bog-tools/clickhouse`, including retained
paths under a relocated `bog84_workload_root`.
Collect pod events, termination state, logs, and verdict artifacts after the run.
[O4 evidence procedure](infrastructure/bog-8.4-o4-review.md#managed-o4-evidence)

## Default coverage

- Captured Apache, Git daemon, and application logs and seeded events exercise
  narrow and wide windows with rare, absent, common, and one-character literals.
  The independent oracle compares decoded NDJSON rows in timestamp, serial
  commit, and row order. Cases cover exact duplicates, Unicode, escaped
  controls, pre-epoch and extreme dates, and half-open nanosecond bounds.
  See [fixture provenance](corpus/README.md).
- Cursor walks cover changing limits, a full terminal page without a cursor,
  more than 1,000 ties, equivalent time zones, and malformed, tampered,
  mismatched, and pre-restart tokens. The verifier walks established and fresh
  cursors across two backfill commits. Active walks change page size and
  express the same bounds in different time zones.
- The work budget suite sets `-query-work-budget=32` when advertised and
  checks HTTP 503 without rows or `Bog-Next-Cursor` for ordinary scans and
  for lookahead on first pages and continuations. When candidate help
  advertises `-retained-tail-max-bytes`, the suite requires the sparse
  first page to reject before issuing an uncertifiable cursor.
- The admission suite independently detects `-query-concurrency` and sets it
  to 1. An unread response holds the slot through TCP backpressure. Ordinary
  queries, first pages, and continuations must return HTTP 503 within two
  seconds without NDJSON or `Bog-Next-Cursor`, while health and ingest still
  succeed. After the held client disconnects, a retry succeeds, the existing
  cursor excludes the backfill, and a fresh walk includes it. The verifier
  also checks that the acknowledged backfill survives SIGKILL and restart.
- The #129 aggregate admission probe runs when the candidate exposes
  `httpapi.NewWithQueryAdmissionLimits`. A Go overlay installs the probe
  without writing to the candidate checkout. The provisional binding uses
  `QueryAdmissionLimits{PreparedBytes, ScanBuffers, Captures}` and gives each
  resource its own deterministic limit. The probe checks complete plain-text
  503s, the existing Go client's retry classification, and exact continuation
  and terminal replay after capacity returns. Slot and work-budget refusals
  retain their existing diagnostic text.
- The response byte suite counts raw UTF-8 NDJSON, including JSON escapes
  and record newlines. It checks the exact-fit ordinary prefix and HTTP 422
  with no rows or cursor when the first matching record exceeds the cap by
  one byte. A snapshot walk crosses a byte cut within tied duplicates,
  excludes matching backfill acknowledged after its first page, and ends
  without a cursor. A fresh walk includes the backfill.
- Eight writers and overlapping readers check that batches are visible whole.
  Each writer queries immediately after each observed 204 and checks that its
  whole batch is visible. Cross-batch ties are tested with serial POSTs.
  HTTP edge cases include an exact 4 MiB body with a record larger than
  256 KB, fixed-length and chunked bodies one byte over the limit, truncated
  uploads, and valid and invalid UTF-16 surrogate escapes.
- Twenty-four SIGKILL rounds each send three batches with observed 204s and
  two with observed 400s, leave two uploads incomplete, and fully send four
  more requests concurrently without reading their final responses. The
  client syncs observed 204s and 400s to a receipt ledger outside Bog's data
  directory before SIGKILL and reads the ledger to reconcile after each
  restart. Each acknowledged batch must appear once, each rejected or
  incomplete batch must stay absent, and each unknown outcome may contribute
  zero rows or one whole batch. Each request ID is sent once.
- Offline copies check historical surrogate replay, truncation of uncommitted
  suffixes, and startup refusal for committed corruption or invalid markers
  with file preservation. The default gate also covers exclusive directory
  locking and concurrent ENOSPC rejections.
- The Linux log replay builds 65,573 rows per run from seeded selections of
  captured Apache access, Git daemon, and multiline application logs, and
  authored syslog messages. It uses fresh stores for steady and shuffled
  append orders. Serial acknowledgments establish the append order for the
  stable timestamp sort in the independent oracle. Ordinary queries and
  complete cursor walks compare exact rows, including duplicates and ties.
- An 8,192-row dense prefix precedes long stretches with one dense-literal
  match per 8,192 rows. The replay also checks rare and absent literals,
  four-byte grams that occur on distinct rows of one sealed block, Unicode
  in composed and decomposed forms, quotes, backslashes, and control
  characters. Dedicated queries hit the first sealed block, the final
  37-row partial block, and the end of a 96 KiB line in an over-budget block.
- Dense and rare walks start before an early and tied backfill. Each walk
  continues after the first acknowledged POST and finishes after a second
  POST seals the partial block. Fresh ordinary and paged queries include
  the backfill. After SIGKILL and restart the verifier checks the same data,
  requires HTTP 400 for old cursors, and tests a second restart after
  appending a near-4 MiB frame followed by a small backfill.
- The PR gate opens each revision's WAL with the other, verifies the
  committed files, appends using the receiver, and reopens the extended
  WAL with the original writer. The oracle checks both ordinary queries
  and complete walks at every step.

## Timing and compatibility

The default smoke ingests 8,192 rows in eight-row POSTs on eight persistent
connections. It reconciles every row live and after restart, and records
durable requests and rows per second, POST latency, narrow and wide query
latency, peak RSS, and restart-to-health time. Timing measurements carry
no PR verdict thresholds.

The paired log replay smoke runs one pair per append order on identical
HTTP bodies, with the baseline first for steady and the candidate first for
shuffled. Each side records 36 raw HTTP latency samples per dense, rare,
and absent query category before and after restart, all timed POSTs,
durable ingest throughput, Linux peak RSS, and restart-to-health time.
Query latency includes receiving the response body. The PR gate checks
correctness and sample completeness.

Full mode also checks SIGTERM draining and reopening acknowledged data at
zero allocatable blocks. It runs 12 alternating-order pairs on one Linux
host and filesystem.
Each pair uses fresh stores and identical seeded HTTP bodies. Steady, burst,
and backfill each use two seeds and two repetitions, with 32,768 rows per
run, eight rows per POST, and either one or eight persistent connections.
Results include both exact SHAs, per-pair timings, and median
candidate-to-baseline ratios.
Full mode also opens each revision's WAL with the other revision, appends
eight concurrent small batches in each direction, and reopens the result
with the original writer. The handoffs verify the original WAL prefix and
the complete query results at each step.

Post-cycle QA runs 56 SIGKILL trials. It also runs six alternating-order
performance pairs per workload and reference on the same Linux host and
local filesystem with the same Go version and resource limits. Each side
ingests one million rows across four connections, with 500 rows per POST.
Timestamp ties are contained within a POST. Complete cursor walks reconcile
every row before and after restart. Query timings include ordinary requests
and cursor continuations, with first-page timings for the absent literal.
A fixed-cadence control measures steady dense queries after restart.
The median candidate-to-reference ratio across the six pairs must meet
each applicable limit for each append order and phase.

| Reference | Metric | Target |
| --- | --- | --- |
| `be7f937` | Each query p95 and durable POST p99 | ≤ 1.15 |
| `be7f937` | Durable rows per second | ≥ 0.90 |
| `be7f937` | Ingest and WAL replay peak RSS | ≤ 1.05 |
| `be7f937` | Steady restart-to-health | ≤ 0.95 |
| `be7f937` | Shuffled restart-to-health | ≤ 1.05 |
| `4ff49aa` | Steady dense query p95 after restart | ≤ 1.15 |
| `4ff49aa` | Rare and absent query p95 | ≤ 0.25 |

The historical indexed comparison retains its 48 planned pairs, with
1,000,000 rows per run in 500-row POSTs and the Cycle 1 baseline. Its median
candidate-to-baseline targets are:

| Metric | Target |
| --- | --- |
| Wide query p95 | ≤ 0.50 |
| Narrow query p95 | ≤ 1.25 |
| Rare or absent filter query p95 | ≤ 1.50 |
| Durable ingest rows per second | ≥ 0.80 |
| Peak RSS | ≤ 1.25 |
| Restart-to-health | ≤ 1.25 |

`BOG_RESULT` records the requested and tested SHAs, the comparison baseline
SHA when configured, binary and fixture digests, seeds, suite outcomes, and
timings. `BOG_BUILD`, `BOG_PROCESS`, `BOG_SIGKILL`,
`BOG_FULL_DISK`, `BOG_PERFORMANCE_PAIR`, and `BOG_LOG_REPLAY_PAIR` provide
detailed evidence. `BOG_LOG_REPLAY_SAMPLE` publishes raw samples in each
PR's run log. The paired replay suite also writes its samples and ratios
to `pairs.jsonl`.
Set `SLIPWAY_PARAM_ARTIFACT_DIR` to a writable directory to retain
`result.json`, process logs, the crash ledger, and per-pair samples. The
small-batch POST metrics use all requests for percentiles and retain up to 128
raw samples per run. Match a Slipway report to its WorkflowRun UID, step, and
image digest. Standalone runs can set `BOG_VERIFIER_IMAGE_DIGEST`.

## Reproduce the pinned check

With the supplied checkout at `../bog` on the pinned `main`, copy a Git
bundle into the image's container and run the default entrypoint.

```sh
docker build -t bog-verifier .
qa_dir=$(mktemp -d)
git -C ../bog bundle create "$qa_dir/bog.bundle" refs/heads/main
container=$(docker create \
  -e SLIPWAY_REPOSITORY=/tmp/bog.bundle \
  -e SLIPWAY_CANDIDATE_BRANCH=main \
  -e SLIPWAY_CANDIDATE_COMMIT=be7f937a1025a57166d15888727012ed4989a6b4 \
  bog-verifier)
docker cp "$qa_dir/bog.bundle" "$container:/tmp/bog.bundle"
docker start -a "$container"
```

Run harness regressions with `python3 -B -m unittest discover -s tests -v`.

## Linux release qualification for #108 and #116

Storage owns writable recovery and checkpoint publication under #53.
Query/HTTP owns the cursor progress contract under #70.
Release Verification owns the native gate, producers, and validators.
Core Architecture owns the registry and fitness companion. Recheck the
Storage and Query/HTTP leases and the selector and query delivery handoffs
before dispatching the reviewed #108 and #116 revision.

Dispatch **Linux release verification** from the verifier ref with the full
composed Bog commit SHA. The workflow builds one clean Go 1.27.0 binary on
each of the native Ubuntu 24.04 amd64 and arm64 runners. All producers on each
runner share that binary and the `linux-release-v1` fixture. The final job
requires both architecture results for the dispatched revision and distinct
binary digests. The `linux-release-evidence-amd64` and
`linux-release-evidence-arm64` artifacts contain the reports, build metadata,
digests, and logs.

Both runners require explicit passing Go test events for all seven real-TCP
query test groups and their required subtests in the candidate checkout.
These cover failed opening writes, capture slot reuse, retirement, shutdown
while a resume is held, fitting pages, and refusal framing. The pinned query
model also requires fitting pages at opening limits 1 and 10 in ordinary WAL
and retained modes, replay in both modes, and listener startup tests. The
query tooling checkout also runs `TestPinnedQueryGenerationReplacement` in
the same model invocation. It starts the pinned binary on a tail-only
restore and checks fixed-budget paging across successive publications,
terminal replay, and capture release. The gate checks the candidate revision
and native binary SHA-256 and retains the raw model, handler, and validation
events. When the paired parity probe explicitly reports missing loopback
control or writable tail selection, the runner omits the replacement case
and still runs the existing model and handler checks. Strict native
qualification requires exactly one replacement pass and one matching
identity in the model events.

The workflow runs the pinned #70 production-client paging probe against the
candidate binary and runs the candidate checkout's #53 Linux durability
producer. The tied fixture must reject cleanly at 10 work units and exhaust
at 11. The sparse fixture must reject cleanly at 313 and exhaust at 314 with
a 96-byte response cap and resume limit 1. The walks check exact row order,
duplicate multiplicity, and snapshot membership after acknowledged appends
between issuance and resume. Current reports record resume limit 1 for each
successful tied, duplicate, and sparse boundary walk. A separate tied
fixture uses a 96-byte cap to trim the four-row request to two rows, then
resumes at limit 1 after appending two more ties. The snapshot must exhaust
in exactly three pages with the original four rows, including duplicates.
Schema version 1 reports record the failure
page, budget, HTTP status, and diagnostic when issuance or continuation fails.
The durability report must demonstrate prior-process cursor
rejection and verify readiness and ingest in both filesystem retarget
directions. The native workflow checks that the producer removed its fixture
root and records `fixture_root_cleanup` in the schema v1 durability report.
New native qualifications require that case to pass, kernel-observed ENOSPC,
exact restart replay in both retarget directions, and recovery after freeing
space. Historical reports may
omit it, and an explicit cleanup failure rejects either report format.

The writable restore probe runs after the selected-tail capability probe
passes. It checks ordinary WAL reopen and exact ordered replay after an
immediate post-204 SIGKILL, with the compaction status, start, and retirement
routes hidden by default. In the first verified restore it issues a cursor,
retargets the configured path to procfs, and checks readiness and a durable
append while the path points away. After retargeting back it repeats both
checks, then verifies the exact suffix from both appends and the held walk
through publication and retirement. Both
native verdicts require these additional observations. Historical reports
remain readable without them.

At both 196,608 and 393,216 seed rows under the 128 MiB cgroup limit, the
capacity producer records clustered and scattered backfill timelines.
Each proves an acknowledged append and continuation during compaction,
publication at the exact newer cutoff, exhaustion of the held snapshot,
and fresh visibility. The workflow builds the capacity producer, pinned query
model, and both strict consumers from `ecb3ca2`. Before running the workloads,
the native runner creates a child cgroup under the same delegation, verifies
the 128 MiB memory and zero swap limits, moves a short-lived process into the
child, and removes it after the process exits. The strict release consumer
also receives the query model and TCP handler event files and checks the
replacement test's candidate identity. The producer uses 2,147,483,648
work units for live queries. The report records peak sampled
checkpoint staging bytes. After each held walk exhausts, the
producer retries its terminal page, checks the NDJSON response byte for
byte, records the positive predecessor pin count, and retires the capture
with the continuation token that fetched that page.
Qualification requires an observed zero after retirement, reclamation credit
for the corresponding predecessor and replacement generations, and an exact
fresh walk. The benchmark runs both its strict cutover and correlated-evidence
validators on the same report consumed by the strict release validator. The
workflow checks the report identity against the architecture's build digest
and rechecks the binary after running the validators. On
restart in the same directory, the producer reads back the published
generation, covered cutoff, and committed row count. The independent append
ledger checks the full ordered walk through the committed suffix and terminal
exhaustion. Each fixture also requires process, cgroup, and fixture root cleanup.

The capacity producer handoff uses these additive fields in each schema v1 result.

- The producer uses distinct disposable subtrees for the two scales and
  records `cgroup_memory_limit_bytes` and `cgroup_swap_max_bytes` from
  kernel readbacks. Strict validation requires 128 MiB and disabled swap.
- `cgroup_peak_memory_bytes` and `diagnostics.cgroup_memory_events` come
  from `memory.peak` and `memory.events` before subtree removal, including
  on early exit. Qualification requires zero `oom_kill` and `oom_group_kill`
  when the group counter is present. The capacity tooling and release
  validators read the same producer report file. A timed
  `cgroup_memory_current.bytes` observation may equal the reported peak
  for its fixture cgroup. Both validators must accept the producer's passing
  report and reject the same serialized fixtures with missing, null, or nonzero
  raw `oom_kill`, decreasing sample time, terminal replay before exhaustion,
  or a 128 MiB overlap observation with a 64 MiB final peak.
- `diagnostics.restart` records the same directory identity across process
  lifetimes, the recovered checkpoint, and the exact acknowledged ledger
  and WAL suffix counts.
- Release Verification keeps missing pin counters pending through the
  drain deadline. An observed zero after explicit retirement completes the
  proof. An observation window ending with a missing counter preserves
  pending evidence for diagnosis.
- `diagnostics.candidates` records clean exit and reaping for the startup
  and restart processes. Qualification also checks that each process was
  live at teardown, the kernel recorded zero OOM kills, and the fixture
  store was removed.

Failed runs upload the producer report and logs when available. The workflow
records the fixture-root check even when the producer exits with an error.
Historical schema v1 parsing remains available without the current evidence flags.

Both native jobs run the combined parity producer and strict parity validator
from Bog revision `dcbfa3fa98d75f9dca1dbff1b035d814f37fe438`. They require
passing Go test events in `parity-events.jsonl` and
`parity-validation-events.jsonl` and matching schema-v1 `parity.json`
evidence for ordinary WAL reopen, held-cursor restore, immediate
post-acknowledgment SIGKILL, and `tail_only_two_cycle_parity`. The selected-tail
case checks both generations' exact recovery points, consumed frame and
suffix digests, and ordered walks after restart and after independent
restore. The joint verdict requires both native binaries to qualify for
the same candidate revision and parity gate revision, with the SHA-256 of
each binary checked against its native build. Standard schema-v1 validation
still accepts historical parity reports. HTTP 404 from the opted-in
loopback probe or an absent `bog.authority` after the first writable tail
publication skips selected-tail parity. Ordinary WAL parity still runs.
The selector reader follows ADR 0038's proposed v2 encoding. Storage
confirmation is pending. The probe opens `bog.backup` through the same
checked artifact opener and tests that FIFO metadata is rejected within
the parity deadline. Native qualification requires selected-tail parity
to pass.

Strict native qualification also requires `writable_restore_cycles` in the
combined report. This probe advances a verified v1 restore at two exact
cutoffs, exports and verifies each v2 image, and checks held and fresh
framed walks and same-directory restart. Each cycle identifies the pinned
predecessor after a byte-identical terminal retry, explicitly retires the capture,
and requires zero pins and observed reclamation for that replacement. The first restore
checks `/ready` after the configured directory symlink is retargeted to
procfs. The final restored append survives SIGKILL and replay. On that
restart the producer leaves a retained cursor open and sends SIGTERM
while a two-row append is in flight. It requires HTTP 204 and a clean
exit, then reopens the same directory to check exact ordinary and framed
replay and rejection of the prior-process cursor. Strict served-runtime
validation requires this shutdown evidence.

Both native jobs also run the race-enabled `TestReleaseRetainedShutdown`
from the pinned shutdown tooling checkout against the same SHA-256-pinned
candidate used by the other producers. That test holds an admitted
continuation under TCP backpressure across compaction, observes the retired
predecessor pin, and checks that SIGTERM closes the listener while the
process still holds the directory lock. It drains the exact terminal NDJSON
response, requires a clean reaped exit, and walks the same directory through
exhaustion after restart. The gate requires one test pass and one package
pass in `retained-shutdown-events.jsonl` and a matching successful producer
record with the candidate revision, native architecture, and shutdown
tooling revision. Earlier schema-v1 reports remain readable through standard
validation.
The shared proof and both strict consumers accept an acknowledgment at
the fresh-visibility sample and reject one after that sample, even if it
precedes the end of the full walk. Their fixtures cover the passing report
and standard schema-v1 archive compatibility. Both native jobs run these
tests under the race detector before collecting live evidence and record
the capacity validation revision with the qualification.
Route capacity fixture failures to the existing Release Verification owner
with the native architecture, checkout and candidate revisions, and the
capacity report and runner log. Release Verification owns the pinned parity producer and immediate SIGKILL fixture.

The supplemental parity report checks legacy WAL replay, append, and restart, then removes the original data and
bundle and starts the candidate on the verified v1 restore. Ordinary queries
and framed cursor walks check restored rows and exact parity after restart.
The combined parity report independently kills the first restored process
on its first HTTP 204 and checks all eight rows in order through cursor
exhaustion after restarting the same directory.
After the reopened restore acknowledges a second append with HTTP 204, the
verifier requests SIGKILL of that live process before reading or closing the
response body and checks its reaped exit signal before restarting.
Cutover qualification requires both observations
and exact ordered replay of all eight rows. Restored launches use the shipped control defaults.
The two-cycle tail-only fixture also kills each live replacement after
the held walk, byte-exact terminal retry, pin retirement, and fresh walk.
Each cycle submits a malformed batch after opening a cursor and checks that
its valid prefix never enters the visible or recovered history. After exporting the exact
selected suffix it reopens the same directory, appends a probe row, and
kills the process directly on HTTP 204. A second reopen must replay that
row and the complete ordered history. When status advertises
generation-correlated predecessor pins, each cycle requires the matching
reclamation observation after the final pin drains.

Both native runners run the command-owned `cmd/bog-verify` race tests.
They require the default drill phase and operator-signal tests to pass.
For candidates advertising `-retained-tail-max-bytes`, they also require the
shipped-server drill against the runner's pinned binary. The same package
run includes #117's opt-in schema tests when such tests land.

The parity report counts six HTTP 404 responses across status, start, and
retirement probes on restored startup and restart. When the operator CLI is available, a separate restored copy
serves the default backup comparison. If `compare -help` advertises `-max-pages`,
the comparison must also finish at the exact page ceiling and report an
incomplete comparison at a lower ceiling. The resource probe discovers `-retained-tail-max-bytes` in
candidate help. This release probe requires the composed runtime to expose
that flag as a byte limit for uncovered WAL frames. At the restored tail
limit, Bog must reject a whole two-row batch with HTTP 503, preserve the WAL
and commit marker, and serve the exact acknowledged rows before and after
restart.

The small replacement probe runs on the full legacy WAL before the
isolated v1 restore test. The full WAL supplies the prefix needed to
publish a new v1 checkpoint. The probe checks the held cursor and fresh
ordinary and framed HTTP queries after replacement and restart. The
schema v1 report identifies the store in its existing `live_replacement`
object.

Candidate help gates the writable restore probe. The short Slipway suite
probes `BOG_CAPACITY_CONTROL=1` on loopback and falls back to the advertised
legacy flag after HTTP 404. Candidates exposing neither capability skip the
suite. The suite checks the disabled default, verifies HTTP 404 or startup
refusal with wildcard opt-in, and verifies the exact generation and cutoff
after SIGKILL. It also compares held and fresh HTTP walks with an uncovered
tail and checks ordinary query parity after restart. The manually dispatched release gate requires the
composed revision and passing evidence on both native architectures.

Current cutover qualification also requires the corrupt v1 suffix to exit
with status 1 and unchanged suffix, checkpoint manifest, and backup metadata.
It also requires unchanged backup metadata after writable restart and exact
replay of a byte-framed continuation across an acknowledged append. The
short loopback fixture seeds a predecessor checkpoint before holding its
cursor. It checks exact continuation replay after replacement, then retries
the terminal page before retiring the capture with its continuation token.
The default and wildcard listeners must hide the retirement action.
Qualification requires rejection of a malformed token, a positive predecessor
pin count after terminal retry, and an empty HTTP 204 for the issued token
followed by an observed zero. Native qualification also requires a clean
HTTP 410 when the retired terminal cursor is resumed. Slipway allows the
retirement subprobe to skip on older controls.
The release gate also checks the small fixture's process exits and removal.

Both native jobs require the replacement and restart proof in `control.json`.
The fixture holds a cursor at a fixed work budget across checkpoint replacement.
The replacement and sparse fixed-budget probes each read a continuation
token from the response headers, close the connection with the body unread,
and use the delivered token on a new connection. Both check exact terminal
replay after resuming the walk.
Fresh ordinary and paged requests must match the full append-ledger order,
including the duplicate rows and uncovered committed suffix, before and after
reopening the same directory. The verifier checks framing and records ordered
row digests and the raw terminal response and retry digests. A separate sparse,
byte-trimmed fixture verifies exhaustion with a smaller continuation limit at
the issuing budget. The low-budget opening may cleanly refuse the request
before issuing a cursor. The higher-budget walk must issue and exhaust.
Strict served-runtime validation also requires `bog-export` from the same
candidate checkout to walk one row per page after replacement and after restart.
Both walks must exhaust within the exact page budget and match the ordered
ledger digest in `control.json`, including duplicate rows and the committed suffix.
Qualification also requires the architecture and lifecycle tests to pass.
Historical report validation remains available without
`--require-replacement-restart` and `--require-control-scope`.

Both native jobs require passing `TestReleaseCapacityControlScope` and
`TestReleaseCapacityControlScope/loopback_with_opt_in` events in
`capacity-control-scope-events.jsonl`. The pinned Go test verifies that
each listener belongs to the candidate and is bound to the requested
address. It checks HTTP 404 and health on default loopback and opted-in
wildcard. On opted-in loopback it commits a seed row, requests cutoff 1,
and polls for a newer generation covering exactly that row. An HTTP 404
on the positive capability probe skips that subtest outside strict
qualification.

Both native jobs also require a passing `control_scope` case in `control.json`.
The probe checks that the environment opt-in exposes status on the IPv4
loopback listener. It then requires HTTP 404 for status, start at a valid
committed cutoff, and retirement with an issued cursor on default and
explicitly disabled loopback listeners, as well as on the wildcard listener.
Wildcard opt-in can either hide all three operations or refuse startup with
exit status 1. An older binary that returns HTTP 404 to the enabled loopback
probe records a skip, which is insufficient for native qualification.

The release gate checks the binary's ELF machine against the native runner
and binds each mandatory report to that runner's binary digest, revision,
and fixture ID. Each runner passes its build-time SHA-256 directly to
validation. The control report carries the architecture explicitly. The
joint verdict binds both architectures to the same verifier commit. Each
runner records its filesystem, delegated cgroup settings, and explicit parity
test events alongside the per-case reports and cleanup evidence.
