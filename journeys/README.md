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
The build uses checksum-verified excerpts from Zenodo record 8196385.
On bog-linux-01, O1/J3 and O3/J1 accept writable ext4 and overlay.
For factory-managed Jobs with a dedicated ext4 mount, deploy the
[KSlip v0.2.0 controller patch](../infrastructure/kslip-v0.2.0-bog-8.3-ext4.patch)
and provision the [local volume and claim](../infrastructure/bog-8.3-ext4-storage.yaml).
The controller schedules matching Jobs on `bog-linux-01` and mounts the
`bog-83-ext4` claim at `/bog-workload`. Operators constructing Jobs
directly can use the [Job patch](../infrastructure/bog-8.3-ext4-job.patch.yaml).
Set `SLIPWAY_PARAM_BOG83_WORKDIR` to specify a workspace root. With no
override, the runner prefers writable ext4 and can use writable overlay
in Jobs without the mount. The runner creates a private directory for each
journey and returns an infrastructure error if no suitable directory is writable.

Run `bog/8.3/O1/J3` on bog-linux-01 with `SLIPWAY_PARAM_BOG83_HOST=bog-linux-01`
and `SLIPWAY_PARAM_BOG83_WORKDIR` pointing to the ext4 workload mount. Run the
same ID and image on the GCP us-central1 n2-standard-8 with
`SLIPWAY_PARAM_BOG83_HOST=gcp-us-central1` and `SLIPWAY_PARAM_BOG83_WORKDIR`
pointing to its 375 GB Local SSD mount. Acceptance requires both host runs.
