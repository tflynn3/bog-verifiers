# Release acceptance journeys

Each release in the Slipway delivery model defines outcomes, and each outcome has one or more
acceptance journeys: a user's steps and the expected result. This directory holds their executable
form. Journeys are written once per release, when the release plan is frozen at G1, and the verifier
image digest is pinned for the release. They change again only for the next release.

## Contract

- `index.json` maps a journey ID to a script path relative to this directory:
  `{"bog/0.1/O1/J1": "0.1/o1_j1.py"}`.
- A script runs as `python3 -B <script> --bog <binary> --workdir <dir> --corpus <dir> --journey <id>`
  inside the verifier image (non-root, standard library only, no network beyond loopback).
- Exit 0 when the journey passes. Exit 1 when the observed behavior differs from the journey spec,
  printing one line: `expected <spec behavior>; observed <what happened>`. Any other exit status is a
  harness error, not a product failure.
- Use `lib.py` (`Bog`, `expect`, `run`) to start Bog with a private data directory, ingest, query,
  page through results, crash it with SIGKILL and restart it.
- Test only behavior a user can observe through the documented CLI and HTTP API. Never read Bog's
  source or rely on internal files other than the documented data-directory layout.
- Each journey must finish within 180 seconds (`SLIPWAY_PARAM_JOURNEY_TIMEOUT`).
- **Unprivileged container sandbox (strict)**: Slipway runs verifier Pods as non-root `65532:65532` with
  `Capabilities.Drop: ["ALL"]`, `AllowPrivilegeEscalation: false`, read-only `/sys/fs/cgroup`, and a `1 GiB`
  pod memory limit. Never call `mount(2)`, `umount(2)`, `chroot`, `sudo`, or write to `/sys/fs/cgroup`.
  - For full-disk (`ENOSPC`) journeys, create a `TemporaryDirectory` on `os.environ.get("SLIPWAY_PARAM_ENOSPC_MOUNT") or "/dev/shm"` (a private writable `tmpfs` mount already present in every verifier Pod) and fill a sibling filler file until `write()` returns `errno.ENOSPC`.
  - For memory-budget journeys, read `/proc/<pid>/status` (`VmHWM` / `VmRSS`) continuously during ingest and queries so an unbounded binary is rejected (`exit 1`) as soon as it crosses the target ceiling rather than OOMKilling the `1 GiB` verifier Pod.

## Running

The verifier runs the journeys for one or more outcomes with:

```sh
SLIPWAY_PARAM_MODE=journeys \
SLIPWAY_PARAM_JOURNEYS=bog/0.1/O1/J1,bog/0.1/O1/J2 \
SLIPWAY_PARAM_REPOSITORY=https://github.com/tflynn3/bog.git \
SLIPWAY_PARAM_BRANCH=main SLIPWAY_PARAM_COMMIT=<sha> /verifier/verify.sh
```

A failure reports `<journey ID>: expected ...; observed ...` and never test source. bog-conductor
turns that into the outcome's status and the builders' brief.

The 0.2 journeys require Linux and have a 120-second budget each. For native 0.2 O1/J1
qualification, pass `--native` immediately after the script path and set
`SLIPWAY_PARAM_JOURNEY_CGROUP_PARENT` to a writable delegated cgroup v2 parent with the memory
controller enabled for its children. Direct invocations report per-start memory metrics and
identify the default pod path as RSS-only smoke evidence. The 0.2 O2/J1 journey uses the pod's
existing writable tmpfs for disk exhaustion.

The 0.3 journeys enforce the RC memory limit through Linux `/proc`. The verifier image builds
and includes the Linux v0.2.0 binary pinned to `73ab42cd636a4b87e75656ca05776f20704dcaf0` for
O1/J2. During the journey both binaries run locally and use the same data directory.

The 8.0 verifier image includes the Linux v7.5.0 executable pinned to commit
`276bc9b1bd53949687565f004130e51c95028666` for the O1/J2 in-place upgrade.

Run the separate 50 GB cloud acceptance on one Linux `n2-standard-8` VM with a local ext4 SSD.
Use the same release candidate and a fresh work directory on that SSD.

```sh
python3 -B journeys/8.0/cloud_50gb.py --bog /path/to/rc/bog --workdir /path/on/ext4/work
```

The `bog-blackbox` target and the default Slipway image both package the
read-only mixed Loghub fixture and its SHA-256 file under `/fixtures`.
The build fetches the four pinned archives from Zenodo record 8196385.
Run O1/J3 and O3/J1 on bog-linux-01 with a workload directory on ext4.
For factory-managed Jobs, apply the [KSlip v0.2.0 controller patch](../infrastructure/kslip-v0.2.0-bog-8.3-ext4.patch)
to the controller source and deploy that build. The controller provisions the
mount before Job creation for `bog-blackbox` journey steps containing either
ID with the default `bog-linux-01` host. The cluster needs a schedulable node
with the `kubernetes.io/hostname=bog-linux-01` label and an ext4 kubelet volume
directory. The controller mounts a disk-backed `emptyDir` at `/bog-workload`
and grants group 65532 access. Operators constructing Jobs directly can use
the equivalent [Job patch](../infrastructure/bog-8.3-ext4-job.patch.yaml).
An existing ext4 volume at a different path can be supplied with
`SLIPWAY_PARAM_BOG83_WORKDIR`. On native Linux the runner can also use the
system temporary directory if it is on ext4. The runner creates a private
directory for each journey and returns an infrastructure error when it cannot
create that directory on ext4.

Run `bog/8.3/O1/J3` on bog-linux-01 with `SLIPWAY_PARAM_BOG83_HOST=bog-linux-01`
and `SLIPWAY_PARAM_BOG83_WORKDIR` pointing to the ext4 workload mount. Run the
same ID and image on the GCP us-central1 n2-standard-8 with
`SLIPWAY_PARAM_BOG83_HOST=gcp-us-central1` and `SLIPWAY_PARAM_BOG83_WORKDIR`
pointing to its 375 GB Local SSD mount. Acceptance requires both host runs.

For Bog 8.4 O1/J3 and O4/J1, set `SLIPWAY_PARAM_BOG84_WORKDIR` to the
provisioned workload volume. O1/J3 runs on both `bog-linux-01` (ext4) and
`gcp-us-central1` (the 375 GB Local SSD on a us-central1 n2-standard-8).
Select the run with `SLIPWAY_PARAM_BOG84_HOST`. O4/J1 uses bog-linux-01.
Performance journeys need four CPUs. The image packages the checksum-checked
mixed Loghub inputs, v8.3.0, VictoriaLogs, SQLite, and DuckDB with httpfs.

For managed O1/J3 on bog-linux-01, O2/J2, O2/J3, O4/J1 and O4/J2 runs, apply the
[kslip controller patch](../infrastructure/kslip-v0.3.1-bog-8.4-o4-job.patch)
to kslip tag `v0.3.1` and test the generated Job before building the controller
image with the kslip Dockerfile.

```sh
git checkout --detach 8e5e90e74576a549e689c63af9944944174b6722
git apply /path/to/bog-verifiers/infrastructure/kslip-v0.3.1-bog-8.4-o4-job.patch
go test ./internal/workflow -run '^TestBog84VerifierJob'
```

Roll out that image to the `controller` container in
`kslip-system/deployment/kslip-controller` using the published controller
image digest.

```sh
BOG84_KSLIP_IMAGE="$patched_controller_image" infrastructure/check_bog84_o4_job.sh --rollout kagent
```

Rebuilding the verifier image
alone leaves the stock controller's one-CPU limit in place. The patched
controller sets a four-CPU request and limit on `bog-blackbox` journey Jobs
selecting local O1/J3, O2/J2, O2/J3, O4/J1 or O4/J2 and selects `bog-linux-01`.
Run the cloud O1/J3 qualification separately on its provisioned host with
`SLIPWAY_PARAM_BOG84_HOST=gcp-us-central1` and an explicit Local SSD workspace.
The cluster that creates the Jobs must have that worker Ready and schedulable, with four CPUs
available and the pinned verifier image available for its architecture.
The rollout command checks the worker and bound claim before updating the
controller. It requires a published image digest and checks the completed rollout.
The controller matches the memory request to the existing limit so the Job
has Guaranteed QoS, including when source delivery adds an init container.
Configure the benchmark worker's kubelet with the static CPU Manager policy
to assign the verifier four exclusive CPUs. The harness checks
the visible cgroup CPU quota and pins itself within the process affinity.

On the schedulable `bog-linux-01` worker, back `/srv/bog-84-workload` with
ext4. Create a `scratch` subdirectory writable by UID 65532, and install the
executable Linux ClickHouse 26.12.1.1370 multicall binary as
`tools/clickhouse`. Apply the [local volume and claim](../infrastructure/bog-8.4-o4-storage.yaml)
in the verifier Job namespace (the supplied manifest uses `kagent`). The
Job binds `scratch` at `/bog-workload` and passes that directory to the runner as
`BOG84_O4_WORKLOAD`. For O2/J2 and O4/J2 the Job mounts the tools directory read-only
and sets `KSLIP_PARAM_BOG84_CLICKHOUSE=/bog-tools/clickhouse` when there is
no explicit comparator parameter. The runner forwards the path
as `SLIPWAY_PARAM_BOG84_CLICKHOUSE`. The
runner creates a private directory for each journey under the mounted path.
A configured workspace must be writable. Local O1/J3 and O4/J1 check the filesystem
before starting the frozen script. When there is no explicit workdir, managed
Jobs try `BOG84_O4_WORKLOAD`, `/bog-workload`, the runner's `TMPDIR`, `TMP`, or
`TEMP`, the verifier workspace, and the configured `ARTIFACT_DIR` in that order.
The artifact directory can serve as scratch when it is already mounted on ext4
and writable by UID 65532. The runner removes the private journey directory
after execution. Each candidate directory must be writable and on ext4.
An explicit workdir must itself qualify. The runner accepts
`KSLIP_PARAM_BOG84_WORKDIR` and `KSLIP_PARAM_BOG84_HOST` as aliases for the
corresponding Slipway parameters.
Native runs can also use ext4 scratch in the verifier's work or temporary
directory. Provisioning failures report an infrastructure error. Run the
preflight in the cluster that creates the verifier Jobs, with
`patched_controller_image` set to the image reference rolled out above.
Then submit a new workflow run and check its generated Job.

```sh
BOG84_KSLIP_IMAGE="$patched_controller_image" infrastructure/check_bog84_o4_job.sh --preflight kagent
infrastructure/check_bog84_o4_job.sh kagent "$job"
infrastructure/check_bog84_o4_job.sh --runtime kagent "$job"
```

The preflight checks the worker's hostname label, at least four allocatable CPUs,
and the claim's binding to the worker-local volume at `/srv/bog-84-workload`.
The Job check verifies resources, worker and bound claim. A one-CPU Job
reports its actual node selector, workload claim, CPU request and CPU limit
and exits with status 2.
Run the runtime check while the verifier Pod is running. It checks the
owned Pod for Guaranteed QoS and runs the frozen CPU qualification inside
the verifier container. It also creates a private directory on the effective
ext4 workspace and checks the ClickHouse version or verifies the density
bundle checksums when required, without starting a benchmark. A combined O2
Job can report both CPU qualification and density bundle failures in one check.

For installations using the Slipway controller, the
[Slipway controller patch](../infrastructure/slipway-bog-8.4-o4-job.patch)
adds the claim and four CPUs to local O1/J3, O2/J2, O2/J3 and the O4 benchmark Jobs.
It also mounts the read-only ClickHouse tools for O2/J2 and the read-only density
bundle for O2/J3 when those paths are supplied by the workload claim.

For a standalone verifier Job manifest that includes the local O1/J3, apply
the [strategic merge patch](../infrastructure/bog-8.4-o1-j3-job.patch.yaml)
before creation. It uses the same worker, claim and ext4 scratch as the
managed Job and preserves the pinned verifier image and journey list.
Check the patched manifest locally before submitting it to the cluster.

```sh
kubectl patch --local --type=strategic -f verifier-job.yaml \
  --patch-file infrastructure/bog-8.4-o1-j3-job.patch.yaml -o yaml > verifier-job-ext4.yaml
infrastructure/check_bog84_o4_job.sh --manifest verifier-job-ext4.yaml
```

The manifest check validates the Job spec locally. The cluster preflight still
checks the deployed controller, Ready worker and bound claim. The runtime check
for O1/J3 also checks the December 3 intake fixture and comparator executables.

To recover a failed local O1 verifier Job that lacks the mount, prepare a
fresh standalone manifest directly from that Job:

```sh
infrastructure/check_bog84_o4_job.sh --prepare-o1 kagent "$failed_job" > retry-o1.json
```

The command also accepts a saved Job file in place of the namespace and Job
name. The retry keeps the pinned image, candidate and original O1 journey list. It
removes the old Job identity and matches source-fetch init requests to limits
for Guaranteed QoS. Submit the retry in a cluster with the qualified worker
and bound claim. Use `--standalone --runtime` to check the retry while it runs.

For a standalone retry of an O2 Job, prepare a fresh manifest directly from
the failed Job or from a saved Job file. The checker applies
[the O2 resource and volume patch](../infrastructure/bog-8.4-o2-job.patch.yaml),
discards the old Job identity and selector, and matches source-fetch init
requests to their limits for Guaranteed QoS. It validates the result locally
and writes the manifest to stdout. The retry preserves the verifier image,
candidate, journey list, and explicit ClickHouse and density parameters.
The retry mirrors kslip inputs into the Slipway environment used by
`verify.sh`. The admission check compares both sets of launch inputs so an
injected alias cannot change the candidate or selected journeys.
It mounts `tools` from the claim for O2/J2 when using the default ClickHouse
path and `density` for O2/J3 when using `/fixtures/density`. Provision the
directories required by the selected journeys before submission. When O2/J3
uses an alternate bundle path, that path must be inside a verifier volume mount.

```sh
infrastructure/check_bog84_o4_job.sh --prepare-o2 kagent "$failed_o2_job" > retry-o2.json
```

If the source cluster lacks a qualified worker or local claim, export the
Job for the qualified cluster. Set `BOG84_RETRY_NAMESPACE` to the destination
namespace and, if necessary, `BOG84_RETRY_REPOSITORY` to a reachable Git
endpoint serving the same branch and commit. If the verifier image was loaded
locally in the source cluster, set `BOG84_RETRY_IMAGE` to a registry mirror
with the original image digest. The retry can pull the same digest from the mirror.
Run `sudo sh infrastructure/provision_bog84_o4.sh --check-o2` on the
destination worker for a combined retry using the default mounts. Use
`--check-o2-j2` for raw search only or `--check-o2-j3` for density only.
Each check verifies writable ext4 scratch and the selected inputs as UID 65532.
Then check the destination cluster before submitting the retry.

```sh
KUBECONFIG="$qualified_kubeconfig" infrastructure/check_bog84_o4_job.sh --standalone --preflight "$retry_namespace"
KUBECONFIG="$qualified_kubeconfig" kubectl create -f retry-o2.json
```

Use the name returned by `kubectl create` with `--standalone --runtime`
in the same cluster and namespace.
This standalone run produces its own Job logs. For the managed delivery gate,
roll out the patched controller on the qualified cluster and submit a fresh
workflow run.

For a standalone Job that runs O4/J1 and O4/J2, use
[the O4 strategic merge patch](../infrastructure/bog-8.4-o4-job.patch.yaml).
It mounts ext4 scratch and the ClickHouse executable from the workload claim.
Check the resulting Job and its running verifier on the qualified cluster.

```sh
kubectl patch --local --type=strategic -f verifier-job.yaml \
  --patch-file infrastructure/bog-8.4-o4-job.patch.yaml -o yaml
infrastructure/check_bog84_o4_job.sh --standalone --runtime kagent "$job"
```

The patch sets the verifier's UID/GID to 65532. If the Job uses init
containers, match each container's CPU and memory requests
to its limits for Guaranteed QoS. For controller-generated Jobs, deploy the
patched controller so newly created Jobs receive the provisioning.

Use `--prepare-o4` to read the failed Job from the current cluster and generate
a validated standalone retry manifest. The command only reads the live Job.
An exported Job file is also accepted.

```sh
infrastructure/check_bog84_o4_job.sh --prepare-o4 kagent "$failed_o4_job" > retry-o4.json
```

The retry keeps the pinned verifier image, candidate and selected O4 journeys.
It requests and limits the verifier to four CPUs and matches the init
container requests to their limits. For O4/J2 it mounts the default ClickHouse
tool or preserves the explicitly configured path. The retry fills an empty
`KSLIP_PARAM_BOG84_CLICKHOUSE` in kslip Jobs so the image's parameter adapter
forwards the mounted path. Submit the retry on the qualified cluster and check
the new Job with `--standalone --runtime`.

To smoke test the frozen O1/J3, O2/J2 and O4 entry points on the existing Linux runner,
run this from the verifier checkout. It runs the real affinity and workspace
checks and stops at intake or comparator setup before running the benchmarks.

```sh
bog-linux run -- env BOG84_NATIVE_SMOKE=1 python3 -B -m unittest \
  tests.test_journeys.JourneysTest.test_bog84_native_cpu_and_workspace_smoke \
  tests.test_journeys.JourneysTest.test_bog84_native_o2_journeys_reach_comparison_and_archive_setup
```

The O2 smoke runs J2 through CPU qualification into comparator setup. It
publishes a small test density bundle and runs J3 through checksum validation
into archive setup.

For O2/J2, O3/J2 and O4/J2, provision the Linux ClickHouse 26.12.1.1370
multicall executable and set `SLIPWAY_PARAM_BOG84_CLICKHOUSE` to its path.
For O2/J3, build the density bundle offline from the four Zenodo 8196385
archives with the CLP core executable and zstd on PATH.

```sh
python3 -B journeys/8.4/density_fixture.py <archives> <new-bundle-directory> <clp-core-executable>
```

For managed O2/J3 runs, build and publish the bundle on the worker before
creating the Job. The provisioner accepts the original record 8196385 files
(`HDFS_v1.zip`, `BGL.zip`, `SSH.tar.gz`, and `Mac.tar.gz`) or the four
archives already prepared for the frozen builder (`HDFS_1.tar.gz`,
`BGL.tar.gz`, `OpenSSH.tar.gz`, and `Mac.tar.gz`). For the original files,
it verifies the published checksums and prepares byte-identical log prefixes
with the member names the builder expects. It then runs the frozen builder
and verifies the resulting checksums before publishing the complete directory
at `/srv/bog-84-workload/density`. It can publish over an empty directory
created by Kubernetes. Create a fresh Job after publishing so the Pod mounts
the completed directory.

```sh
sh infrastructure/provision_bog84_density.sh "$archives" "$clp_core" /srv/bog-84-workload
sudo sh infrastructure/provision_bog84_density.sh --check /srv/bog-84-workload
```

Run the check on the worker before submitting the Job. When run as root it
verifies traversal and checksums as UID and GID 65532, the same IDs used by
the Job. The provisioner runs the same checks before publishing.
The patched controller mounts this subdirectory read-only at
`/fixtures/density`. An explicit `bog84_density` Job parameter selects a
bundle already mounted at that path inside the verifier. Native runs can
use the provisioned `/srv/bog-84-workload/density` directory when the default
mount is absent. Set `SLIPWAY_PARAM_BOG84_DENSITY` for another bundle location.
