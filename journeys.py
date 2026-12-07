"""Release acceptance journeys for bog (verifier profile `journeys`).

verify.sh runs this profile for SLIPWAY_PARAM_MODE=journeys. bog-conductor passes the journeys to
run as SLIPWAY_PARAM_JOURNEYS, a comma-separated list of journey IDs such as `bog/0.1/O1/J1`.
journeys/index.json maps journey IDs to scripts under journeys/. An optional
journeys/repairs.json registers missing scripts without editing a frozen index. A script exits 0 when the
journey passes, 1 when the observed behavior differs from the journey's spec (printing one line
that names the expected and observed behavior), and any other status for a harness problem.

The release's journeys are frozen with the release: they are written once at G1 and the verifier
image digest is pinned for the release. Builders never see these scripts. A failure reports
the journey ID and the script's one-line expected/observed message, with responder
evidence for Bog 8.3 buffered intake refusals.
"""

import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from infrastructure import bog83_j1

HERE = Path(__file__).resolve().parent
JOURNEY_DIR = Path(os.environ.get("BOG_JOURNEYS_DIR", str(HERE / "journeys")))
CORPUS_DIR = HERE / "corpus"
JOURNEY_ID = re.compile(r"^[a-z][a-z0-9-]{2,19}/[0-9]+[.][0-9]+/O[0-9]+/J[0-9]+$")
DEFAULT_TIMEOUT = int(os.environ.get("SLIPWAY_PARAM_JOURNEY_TIMEOUT", "180"))
MESSAGE_LIMIT = 400
JOURNAL_STAT_REPAIR = {"bog/4.3/O1/J2", "bog/4.3/O1/J3"}
BOG83_EXT4_JOURNEYS = {bog83_j1.J3, "bog/8.3/O3/J1"}
BOG83_HOST_PARAM = "SLIPWAY_PARAM_BOG83_HOST"
BOG83_WORKDIR_PARAM = "SLIPWAY_PARAM_BOG83_WORKDIR"
BOG83_WORKLOAD_MOUNT = Path("/bog-workload")
BOG84_CAPTURE = "bog/8.4/O1/J1"
BOG84_INTAKE = "bog/8.4/O1/J3"
BOG84_O4_JOURNEYS = {"bog/8.4/O4/J1", "bog/8.4/O4/J2"}
BOG84_RAW_SEARCH = "bog/8.4/O2/J2"
BOG84_DENSITY = "bog/8.4/O2/J3"
BOG84_BENCHMARKS = BOG84_O4_JOURNEYS | {BOG84_INTAKE, BOG84_RAW_SEARCH, BOG84_DENSITY}
BOG84_HOST_PARAM = "SLIPWAY_PARAM_BOG84_HOST"
BOG84_WORKDIR_PARAM = "SLIPWAY_PARAM_BOG84_WORKDIR"
BOG84_O4_WORKLOAD_ENV = "BOG84_O4_WORKLOAD"
BOG84_WORKLOAD_MOUNT = Path("/bog-workload")
BOG84_WORKER_SCRATCH = Path("/srv/bog-84-workload/scratch")
BOG84_DEFAULT_TMP = Path("/tmp")
BOG84_VAR_TMP = Path("/var/tmp")
LINUX_MOUNTINFO = Path("/proc/self/mountinfo")
BOG84_O4_CPU_ERROR = "qualification requires four CPUs"
BOG84_DENSITY_PARAM = "SLIPWAY_PARAM_BOG84_DENSITY"
BOG84_DENSITY_MOUNT = Path("/fixtures/density")
BOG84_CLICKHOUSE_MOUNT = "/bog-tools/clickhouse"
BOG84_WORKER_DENSITY = BOG84_WORKER_SCRATCH.with_name("density")
BOG84_WORKER_CLICKHOUSE = BOG84_WORKER_SCRATCH.with_name("tools") / "clickhouse"


def bog84_worker_root(env):
    return (env.get("SLIPWAY_PARAM_BOG84_WORKLOAD_ROOT")
            or env.get("KSLIP_PARAM_BOG84_WORKLOAD_ROOT") or env.get("BOG84_WORKLOAD_ROOT"))


def bog84_worker_path(env, default):
    root = bog84_worker_root(env)
    return Path(root) / default.relative_to(BOG84_WORKER_SCRATCH.parent) if root else default


def bog84_workload_roots(env):
    mount = env.get(BOG84_O4_WORKLOAD_ENV)
    return (Path(mount), BOG84_WORKLOAD_MOUNT) if mount else (BOG84_WORKLOAD_MOUNT,)


def bog84_workdir(env):
    return env.get(BOG84_WORKDIR_PARAM) or env.get("KSLIP_PARAM_BOG84_WORKDIR")


def bog84_clickhouse_path(env):
    value = env.get("SLIPWAY_PARAM_BOG84_CLICKHOUSE") or env.get("KSLIP_PARAM_BOG84_CLICKHOUSE")
    default_missing = value == BOG84_CLICKHOUSE_MOUNT and not Path(value).exists()
    if default_missing or (not value and not shutil.which("clickhouse")):
        roots = bog84_workload_roots(env)
        if configured := bog84_workdir(env):
            workdir = Path(configured)
            roots = (workdir.parent if workdir.name == "scratch" else workdir, *roots)
        tools = [mount / "tools" / "clickhouse" for mount in dict.fromkeys(roots)]
        tools.append(bog84_worker_path(env, BOG84_WORKER_CLICKHOUSE))
        tools.extend(bog84_mounted_workload(env, "tools/clickhouse"))
        return next((executable for path in tools if (executable := shutil.which(str(path)))), value)
    return value


def bog84_density_bundle(env):
    """Resolve and check the launch inputs without repeating the frozen SHA-256 check."""
    configured = env.get(BOG84_DENSITY_PARAM) or env.get("KSLIP_PARAM_BOG84_DENSITY")
    root = Path(configured) if configured else BOG84_DENSITY_MOUNT
    if not shutil.which("sha256sum", path=env.get("PATH")):
        raise ValueError("O2/J3 requires sha256sum on PATH")
    try:
        try:
            root = root.resolve(strict=True)
        except FileNotFoundError:
            # The provisioned directory can also be exposed by a full claim
            # mount or directly on a native worker.
            if (configured and root != BOG84_DENSITY_MOUNT) or root.is_symlink():
                raise
            bundles = [mount / "density" for mount in bog84_workload_roots(env)]
            bundles.append(bog84_worker_path(env, BOG84_WORKER_DENSITY))
            bundles.extend(bog84_mounted_workload(env, "density"))
            bundle = next((path for path in bundles if path.exists() or path.is_symlink()), None)
            if bundle is None:
                raise
            root = bundle
            root = root.resolve(strict=True)
        for name in ("SHA256SUMS", "density.json", "density.ndjson", "prefix-3.zst", "prefix-19.zst"):
            entry = root / name
            if not entry.is_file() or not os.access(entry, os.R_OK):
                raise ValueError(f"missing or unreadable file: {entry}")
        clp = root / "clp"
        if not clp.is_dir() or not os.access(clp, os.R_OK | os.X_OK):
            raise ValueError(f"missing or unreadable directory: {clp}")
    except (OSError, RuntimeError, ValueError) as exc:
        raise ValueError(
            f"check the density bundle at {root}: {exc}; mount the provisioned "
            f"bog-84-workload density directory at {BOG84_DENSITY_MOUNT} "
            f"or set {BOG84_DENSITY_PARAM} to a mounted bundle; "
            "for an unprovisioned Job, use --prepare-o2-run to prepare a retry for a qualified cluster"
        ) from exc
    return root


def requested_journeys(raw):
    """Parse the comma-separated journey list. Returns (ids, malformed ids)."""
    ids = []
    for part in (raw or "").split(","):
        part = part.strip()
        if part and part not in ids:
            ids.append(part)
    return ids, [i for i in ids if not JOURNEY_ID.match(i)]


def load_registry(directory=None):
    base = Path(directory or JOURNEY_DIR)
    registry = {}
    for name in ("repairs.json", "index.json"):
        path = base / name
        if not path.is_file():
            continue
        data = json.loads(path.read_text())
        if not isinstance(data, dict) or not all(isinstance(v, str) for v in data.values()):
            raise ValueError(f"journeys/{name} must map journey IDs to script paths")
        # The frozen index owns any ID it already declares.
        registry.update(data)
    return registry


def last_line(text):
    lines = [line.strip() for line in (text or "").splitlines() if line.strip()]
    return (lines[-1] if lines else "")[:MESSAGE_LIMIT]


def bog83_ext4_workspace(work=None):
    configured = os.environ.get(BOG83_WORKDIR_PARAM)
    if configured:
        roots = [Path(configured)]
    else:
        roots = [BOG83_WORKLOAD_MOUNT]
        if work is not None:
            roots.append(Path(work))
        roots.append(Path(tempfile.gettempdir()))
    problems = []
    overlay_fallback = None
    for candidate in dict.fromkeys(roots):
        try:
            root = candidate.resolve(strict=True)
            filesystem = subprocess.check_output(
                ["findmnt", "-n", "-o", "FSTYPE", "--target", str(root)], text=True, timeout=3,
            ).strip()
            if filesystem == "ext4":
                return tempfile.TemporaryDirectory(prefix="bog-journey-", dir=root)
            if filesystem == "overlay" and overlay_fallback is None:
                overlay_fallback = root
            problems.append(f"{root} is {filesystem}")
        except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
            problems.append(f"{candidate}: {exc}")
    if overlay_fallback is not None:
        return tempfile.TemporaryDirectory(prefix="bog-journey-", dir=overlay_fallback)
    raise ValueError("journey work directory must be on ext4 or overlay and writable: " + ", ".join(problems))


def bog84_mounted_workload(env, relative):
    """Resolve a provisioned workload input from an ext4 claim's bind mounts."""
    worker_root = bog84_worker_path(env, BOG84_WORKER_SCRATCH).parent
    # Mountinfo paths can omit any host prefix above the claim when a
    # dedicated ext4 filesystem is mounted on an ancestor of the claim.
    # Keep the claim name in each candidate so an unrelated /scratch bind
    # does not qualify as a workload mount.
    workload_input = Path(relative)
    # A retry may keep the source worker's configured root while the
    # destination exposes the standard local claim at a different mountpoint.
    claim_roots = tuple(dict.fromkeys((worker_root, BOG84_WORKER_SCRATCH.parent)))
    inputs = []
    for claim in claim_roots:
        parts = claim.parts[1:]
        inputs.extend(Path("/", *parts[start:], workload_input) for start in range(len(parts)))
    try:
        mounts = LINUX_MOUNTINFO.read_text(errors="surrogateescape")
    except OSError:
        return
    for line in mounts.splitlines():
        mount, _, filesystem = line.partition(" - ")
        fields = mount.split()
        if len(fields) < 6 or not filesystem.startswith("ext4 "):
            continue
        root, target = (Path(re.sub(r"\\([0-7]{3})", lambda m: chr(int(m[1], 8)), value))
                        for value in fields[3:5])
        # A mount may expose the claim, one of its inputs, or the backing
        # filesystem at a non-root target. In the last case the claim lives
        # below that target using its filesystem-relative path.
        if root == target == Path("/"):
            continue
        # When the claim is a filesystem root, a bind has a root like /scratch
        # or /tools. A kubelet volume-subpaths target carries the volume name
        # above the container name and mount index instead of at its leaf.
        named_subpath = (target.name.isdecimal() and
                         target.parts[-4:-1] == ("volume-subpaths", "bog-84-workload", "verify"))
        if named_subpath and root == Path("/"):
            # A local claim backed by the filesystem root may expose its
            # entire tree through the named bind.
            yield target / workload_input
        elif named_subpath and relative == "scratch" and root.is_relative_to("/scratch"):
            yield target
        elif named_subpath and root == Path("/", workload_input.parts[0]):
            yield target.joinpath(*workload_input.parts[1:])
        elif any(target.name == claim.name for claim in claim_roots):
            if root == Path("/") and (target / relative).exists():
                yield target / relative
            elif root == Path("/scratch") and relative == "scratch":
                yield target
        for input_path in inputs:
            if input_path.is_relative_to(root):
                candidate = target / input_path.relative_to(root)
                # A filesystem root alone provides no evidence of a claim.
                if root != Path("/") or os.access(candidate, os.F_OK):
                    yield candidate
            elif relative == "scratch" and root.is_relative_to(input_path):
                # A retry may expose only its private directory within claim
                # scratch. The launcher still checks the effective mount and
                # creates a private journey directory there as the verifier UID.
                yield target


def bog84_intake_workspace(work=None, *, staging=False):
    """Create private scratch on qualified ext4 for the frozen local benchmarks."""
    configured = bog84_workdir(os.environ)
    workload_mounts = bog84_workload_roots(os.environ)
    worker_root = bog84_worker_root(os.environ)
    if worker_root:
        # The provisioner supplies a full workload tree, but the verifier
        # may see only its scratch subdirectory mounted at the configured root.
        workload_mounts = (*workload_mounts, Path(worker_root))
    override = Path(configured) if configured else None
    controller_workdir = override is not None and (
        override == BOG84_WORKLOAD_MOUNT or BOG84_WORKLOAD_MOUNT in override.parents
    )
    # A retained Job can carry a workdir from a different worker. Try the
    # explicit path first, then the claim layouts exposed to the retry.
    mounts = ((override,) if override is not None else ()) + workload_mounts
    roots = []
    for mount in mounts:
        if mount in workload_mounts and (mount / "scratch").is_dir():
            roots.append(mount / "scratch")
        roots.append(mount)
        if mount not in workload_mounts and (mount / "scratch").is_dir():
            # A custom WORKDIR can expose the full claim without a workload
            # alias. Keep the explicit directory first and qualify its child
            # independently if the root is an unwritable mount or on overlay.
            roots.append(mount / "scratch")
    # A retained run can name a custom root even when the destination uses
    # the standard worker directory on its root filesystem.
    worker_scratch = (bog84_worker_path(os.environ, BOG84_WORKER_SCRATCH), BOG84_WORKER_SCRATCH)
    # A claim bind can still identify the qualified scratch when a retained
    # workdir points outside every currently configured workload root.
    roots.extend(bog84_mounted_workload(os.environ, "scratch"))
    temp_roots = [Path(os.environ[name]) for name in ("TMPDIR", "GOTMPDIR", "TMP", "TEMP")
                  if os.environ.get(name)]
    fallback_roots = list(temp_roots)
    if work is not None:
        fallback_roots.append(Path(work))
    artifact_dir = os.environ.get("SLIPWAY_PARAM_ARTIFACT_DIR") or os.environ.get("KSLIP_PARAM_ARTIFACT_DIR")
    if artifact_dir:
        fallback_roots.append(Path(artifact_dir))
    standard_roots = (BOG84_DEFAULT_TMP, BOG84_VAR_TMP)
    if override is None or controller_workdir or not override.is_dir():
        # A retained override from another worker can disappear even when
        # the destination supplies qualified scratch through its temp paths.
        # Python only returns the first usable temp path, which can be on overlay.
        roots.extend(fallback_roots)
        # Native workers can expose the provisioner's scratch directly. Probe
        # Linux's standard temporary directories independently of overlay TMPDIR.
        roots.extend((*worker_scratch, *standard_roots))
    else:
        roots.extend(worker_scratch)
    checked = []
    # A retained workdir can still exist on an unqualified filesystem, such
    # as overlay or a memory-backed emptyDir. Try verifier-provided paths in
    # that case, while keeping an explicit ext4 directory subject to its own
    # write check.
    candidates = dict.fromkeys(roots, False)
    for path in (*fallback_roots, *standard_roots):
        candidates.setdefault(path, True)
    override_on_non_ext4 = False
    for path, requires_non_ext4_override in candidates.items():
        if requires_non_ext4_override and not override_on_non_ext4:
            continue
        try:
            if not path.is_dir():
                checked.append(f"{path} is missing or is not a directory")
                continue
            candidate = path.resolve(strict=True)
            filesystem = subprocess.check_output(
                ["findmnt", "-n", "-o", "FSTYPE", "--target", str(candidate)], text=True, timeout=3,
            ).strip()
            if filesystem == "ext4":
                if staging:
                    return tempfile.mkdtemp(prefix="bog-verify-", dir=candidate)
                return tempfile.TemporaryDirectory(prefix="bog-journey-", dir=candidate)
            if path == override:
                override_on_non_ext4 = True
            checked.append(f"{candidate} is {filesystem}")
        except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
            checked.append(f"{path}: {exc}")
    raise ValueError("bog-linux-01 requires writable ext4 workspace: " + ", ".join(checked))


def bog84_host():
    return os.environ.get(BOG84_HOST_PARAM) or os.environ.get("KSLIP_PARAM_BOG84_HOST") or "bog-linux-01"


def bog84_requires_ext4(journey_id, host):
    if journey_id == BOG84_INTAKE:
        return host == "bog-linux-01"
    if journey_id == "bog/8.4/O4/J1":
        return True
    return journey_id == "bog/8.4/O4/J2" and bool(
        os.environ.get("KSLIP_RUN_UID") or os.environ.get("SLIPWAY_RUN_UID")
        or os.environ.get("KSLIP_PARAM_MODE") == "journeys"
        or os.environ.get("SLIPWAY_PARAM_MODE") == "journeys"
        or os.environ.get(BOG84_O4_WORKLOAD_ENV) or BOG84_WORKLOAD_MOUNT.is_dir()
    )


def bog84_workspace_diagnostic(journey_id, exc, *, require_ext4):
    kind = "writable ext4" if require_ext4 else "writable"
    diagnostic = (f"harness error: cannot create journey workspace: mount the bog-84-workload "
                  f"claim at {BOG84_WORKLOAD_MOUNT} on bog-linux-01 "
                  f"or set {BOG84_WORKDIR_PARAM} to a {kind} directory")
    if journey_id in BOG84_O4_JOURNEYS:
        diagnostic += ("; check the managed Job's worker, claim and four-CPU limit "
                       "with infrastructure/check_bog84_o4_job.sh; recover an unprovisioned "
                       "run with --prepare-o4-run and --preflight-o4 on the benchmark cluster")
    if journey_id == BOG84_INTAKE:
        diagnostic += ("; for an unmounted managed Job, use infrastructure/check_bog84_o4_job.sh "
                       "--prepare-o1-run and --preflight-o1 with BOG84_RETRY_WORKER_SSH on a cluster "
                       "with the four-CPU worker and bound ext4 claim")
    return f"{diagnostic}; {exc}"


def run_journey(journey_id, script, binary, corpus, timeout, *, work=None):
    host = os.environ.get(BOG83_HOST_PARAM) or "bog-linux-01"
    local_ext4 = journey_id in BOG83_EXT4_JOURNEYS and host == "bog-linux-01"
    observed = journey_id in (bog83_j1.JOURNEY, bog83_j1.J3)
    configured = os.environ.get(BOG83_WORKDIR_PARAM) or None
    qualification_host = bog84_host()
    bog84_local = journey_id in BOG84_BENCHMARKS and (journey_id != BOG84_INTAKE or qualification_host == "bog-linux-01")
    explicit_bog84_root = None
    if journey_id in BOG84_BENCHMARKS:
        explicit_bog84_root = bog84_workdir(os.environ)
    bog84_root = explicit_bog84_root
    if bog84_local and not bog84_root:
        bog84_root = os.environ.get(BOG84_O4_WORKLOAD_ENV)
    bog84_o2 = journey_id in {BOG84_RAW_SEARCH, BOG84_DENSITY}
    if bog84_o2 and (not bog84_root or
                     (Path(bog84_root) == BOG84_WORKLOAD_MOUNT and not BOG84_WORKLOAD_MOUNT.exists())):
        worker_scratch = bog84_worker_path(os.environ, BOG84_WORKER_SCRATCH)
        roots = (*bog84_workload_roots(os.environ), worker_scratch,
                 *bog84_mounted_workload(os.environ, "scratch"))
        bog84_root = next((path for path in roots if path.is_dir()), bog84_root or None)
    if bog84_o2 and bog84_root:
        root = Path(bog84_root)
        if root in bog84_workload_roots(os.environ) and (root / "scratch").is_dir():
            bog84_root = root / "scratch"
    bog84_local_intake = bog84_local and journey_id in {BOG84_INTAKE, "bog/8.4/O4/J1"}
    bog84_o4_search = journey_id == "bog/8.4/O4/J2"
    require_ext4 = bog84_requires_ext4(journey_id, qualification_host)
    extra = {"host": host} if observed else {}
    try:
        if require_ext4:
            workspace = bog84_intake_workspace(work)
        elif bog84_o4_search and not explicit_bog84_root:
            # Share O4's provisioned scratch discovery. Standalone raw search
            # without a workload mount can still use ordinary temporary storage.
            try:
                workspace = bog84_intake_workspace(work)
            except ValueError:
                workspace = tempfile.TemporaryDirectory(prefix="bog-journey-")
        elif local_ext4:
            workspace = bog83_ext4_workspace(work)
        else:
            workspace = tempfile.TemporaryDirectory(prefix="bog-journey-", dir=configured if observed else bog84_root)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        diagnostic = f"harness error: cannot create journey workspace: {exc}"
        if local_ext4:
            diagnostic += (f"; managed Slipway Jobs need the bog-83-ext4 claim mounted at "
                           f"{BOG83_WORKLOAD_MOUNT} on bog-linux-01; "
                           f"set {BOG83_WORKDIR_PARAM} for an alternate writable ext4 mount")
        elif bog84_local_intake or bog84_o4_search or (bog84_o2 and bog84_root):
            diagnostic = bog84_workspace_diagnostic(journey_id, exc, require_ext4=require_ext4)
        return {"name": journey_id, "status": "infra_error", **extra,
                "diagnostic": diagnostic}
    with workspace as tmp:
        command = [sys.executable, "-B"]
        if observed:
            procs = os.environ.get("SLIPWAY_PARAM_BOG83_GOMAXPROCS") or os.environ.get("GOMAXPROCS")
            extra["environment"] = bog83_j1.environment(host, Path(tmp), procs)
            executables = extra["executables"] = {}
            if journey_id == bog83_j1.JOURNEY:
                try:
                    bog83_j1.identify(script, binary, executables)
                except (OSError, ValueError, subprocess.SubprocessError) as exc:
                    return {"name": journey_id, "status": "infra_error", **extra,
                            "diagnostic": f"J1 executable provisioning: {exc}"}
            else:
                bog83_j1.identify_j3(Path(binary), executables)
            command.append(str(HERE / "infrastructure" / "bog83_j1.py"))
        if journey_id in JOURNAL_STAT_REPAIR:
            command.append(str(HERE / "journeys" / "repairs" / "journal_stat.py"))
        if journey_id == BOG84_CAPTURE:
            command.append(str(HERE / "journeys" / "repairs" / "bog84_allocation.py"))
        command.extend([str(script), "--bog", str(binary), "--workdir", tmp,
                        "--corpus", str(corpus), "--journey", journey_id])
        env = None
        if local_ext4 or (observed and configured):
            env = dict(os.environ, **{BOG83_HOST_PARAM: host, BOG83_WORKDIR_PARAM: tmp})
        if bog84_root or bog84_local_intake or bog84_o4_search:
            env = dict(os.environ, **{BOG84_WORKDIR_PARAM: tmp})
        if bog84_local_intake or bog84_o4_search or (bog84_o2 and bog84_root):
            env.update(TMPDIR=tmp, GOTMPDIR=tmp)
        if journey_id == BOG84_INTAKE:
            env = dict(os.environ if env is None else env, **{BOG84_HOST_PARAM: qualification_host})
        if journey_id in {BOG84_RAW_SEARCH, "bog/8.4/O4/J2"}:
            clickhouse = "SLIPWAY_PARAM_BOG84_CLICKHOUSE"
            value = bog84_clickhouse_path(os.environ)
            if value and value != os.environ.get(clickhouse):
                env = dict(os.environ if env is None else env)
                env[clickhouse] = value
        if journey_id == BOG84_DENSITY:
            env = dict(os.environ if env is None else env)
            try:
                env[BOG84_DENSITY_PARAM] = str(bog84_density_bundle(env))
            except ValueError as exc:
                return {"name": journey_id, "status": "infra_error",
                        "diagnostic": f"harness error: {exc}"}
        if observed and procs:
            env = dict(os.environ if env is None else env, GOMAXPROCS=procs)
        started = time.monotonic()
        try:
            proc = subprocess.run(command, stdin=subprocess.DEVNULL, capture_output=True, text=True,
                                  timeout=timeout, cwd=tmp, env=env)
        except subprocess.TimeoutExpired as exc:
            if observed:
                extra["intake"] = bog83_j1.phases(exc.stderr, journey_id)
            return {"name": journey_id, "status": "infra_error",
                    "diagnostic": f"journey timed out after {timeout}s",
                    "seconds": round(time.monotonic() - started, 1), **extra}
        seconds = round(time.monotonic() - started, 1)
        message = last_line(proc.stdout) or last_line(proc.stderr)
        if observed:
            extra["intake"] = bog83_j1.phases(proc.stderr, journey_id)
        if journey_id == bog83_j1.J3:
            extra["frozen_exit_code"] = proc.returncode
            if proc.returncode == 0 and any(
                    phase["rows_per_second"] is None or phase["receipt_count"] != phase["total_batches"]
                    for phase in extra["intake"].values()):
                return {"name": journey_id, "status": "infra_error", "seconds": seconds, **extra,
                        "diagnostic": "J3 passed without complete rate and receipt evidence"}
            mount = extra["environment"]["mount"] or {}
            rate = extra["intake"]["candidate"].get("rows_per_second")
            if host == "bog-linux-01" and mount.get("fstype") == "ext4":
                # The required ext4 qualification adds the floor to frozen parity.
                if proc.returncode == 0 and rate is not None and rate < 2_200_000:
                    return {"name": journey_id, "status": "rejected", "seconds": seconds, **extra,
                            "diagnostic": f"ext4 qualification requires 2200000 rows/s; observed {rate:.0f}"}
            elif host == "bog-linux-01":
                extra["qualification"] = "unqualified-filesystem"
        if proc.returncode == 0:
            return {"name": journey_id, "status": "passed", "seconds": seconds, **extra}
        if proc.returncode == 1:
            result = {"name": journey_id, "status": "rejected", "seconds": seconds, **extra,
                      "diagnostic": message or "journey failed without an expected/observed message"}
            refusal = bog83_j1.refusal_from(proc, executables) if journey_id == bog83_j1.JOURNEY else None
            if refusal:
                binary_info = refusal["executable"]
                blocked = binary_info["role"] == "comparator"
                classification = "comparator-blocked" if blocked else "candidate-failure"
                missing = ", ".join(refusal["missing_denominators"]) or "none"
                stage = refusal["admission_stage"] or "unknown"
                result.update(status="infra_error" if blocked else "rejected",
                              classification=classification, refusal=refusal,
                              diagnostic=f"{classification}: {refusal['responder']} "
                              f"revision={binary_info['git_revision']} sha256={binary_info['sha256']}; "
                              f"{message}; batch_index={refusal['batch_index']} "
                              f"Content-Length={refusal['content_length']} stage={stage}; "
                              f"receipts={refusal['receipt_count']}/{refusal['total_batches']}; "
                              f"missing denominators={missing}")
            return result
        diagnostic = f"journey harness exited {proc.returncode}: {message}"
        if bog84_local_intake and "requires ext4 workspace" in message:
            diagnostic += ("; mount the bog-84-workload scratch volume on bog-linux-01 "
                           f"or set {BOG84_WORKDIR_PARAM} to a writable ext4 directory")
        if bog84_local and BOG84_O4_CPU_ERROR in message:
            if "affinity exposes" in message:
                diagnostic += ("; check the worker's CPU Manager assignment and the verifier's cpuset "
                               "for four usable CPUs")
            else:
                diagnostic += ("; check the new Job's four-CPU request and limit and the rollout of "
                               "the patched kslip controller")
                if bog84_o2:
                    diagnostic += ("; inspect the Job with infrastructure/check_bog84_o4_job.sh --runtime"
                                   " or prepare a four-CPU retry with --prepare-o2-run")
        return {"name": journey_id, "status": "infra_error", "seconds": seconds,
                "diagnostic": diagnostic, **extra}


def run_journeys(ids, registry, binary, corpus=CORPUS_DIR, timeout=DEFAULT_TIMEOUT, directory=None, *, work=None):
    base = Path(directory or JOURNEY_DIR).resolve()
    results = []
    for journey_id in ids:
        relative = registry.get(journey_id)
        if not relative:
            results.append({"name": journey_id, "status": "infra_error",
                            "diagnostic": "journey is not implemented in bog-verifiers"})
            continue
        script = (base / relative).resolve()
        if base not in script.parents or not script.is_file():
            results.append({"name": journey_id, "status": "infra_error",
                            "diagnostic": f"journey script {relative} is missing"})
            continue
        results.append(run_journey(journey_id, script, binary, corpus, timeout, work=work))
    return results


def summarize(results):
    """Return (exit code, diagnostic): 0 all passed, 1 a journey failed, 2 harness problems only."""
    failed = [r for r in results if r["status"] == "rejected"]
    broken = [r for r in results if r["status"] == "infra_error"]
    if failed:
        # The conductor keeps only the first 600 characters of the rejection.
        # Preserve J1's diagnostic before sibling diagnostics.
        detailed = [r for r in failed + broken if r["name"] == bog83_j1.JOURNEY]
        detailed.extend(r for r in failed if r["name"] != bog83_j1.JOURNEY)
        parts = [f"{r['name']}: {r['diagnostic']}" for r in detailed]
        other_broken = [r["name"] for r in broken if r["name"] != bog83_j1.JOURNEY]
        if BOG84_INTAKE in other_broken:
            # Keep the O1 retry signal ahead of sibling diagnostics that
            # can fill the retained WorkflowRun diagnostic.
            other_broken.remove(BOG84_INTAKE)
            parts.insert(0, f"1 journey(s) could not run: {BOG84_INTAKE}")
        if other_broken:
            parts.append(f"{len(other_broken)} journey(s) could not run: " + ", ".join(other_broken))
        return 1, "; ".join(parts)
    if broken:
        return 2, "; ".join(f"{r['name']}: {r['diagnostic']}" for r in broken)
    if not results:
        return 2, "no journeys were run"
    return 0, ""


def main(source, work, sha, verify):
    """Entry point from verify.main for profile `journeys`; `verify` is the verify module."""
    evidence = work / "artifacts"
    evidence.mkdir(exist_ok=True)
    ids, malformed = requested_journeys(os.environ.get("SLIPWAY_PARAM_JOURNEYS"))
    result = verify.new_result(sha, sha, "journeys")
    result["suites"] = [{"name": journey_id, "status": "pending"} for journey_id in ids]

    def checkpoint():
        temporary = evidence / "result.tmp"
        temporary.write_text(json.dumps(result, sort_keys=True) + "\n")
        temporary.replace(evidence / "result.json")

    def infra(reason):
        result.update(status="infra_error", diagnostic=reason)
        checkpoint()
        print(f"Bog journeys infrastructure error: {reason}", file=sys.stderr)
        return 2

    checkpoint()
    if not ids:
        return infra("SLIPWAY_PARAM_JOURNEYS lists no journey IDs")
    if malformed:
        return infra("malformed journey IDs: " + ", ".join(malformed))
    qualification_host = bog84_host()
    if all(bog84_requires_ext4(journey_id, qualification_host) for journey_id in ids):
        (work / "stage").write_text("qualify Bog 8.4 scratch")
        try:
            with bog84_intake_workspace(work):
                pass
        except (OSError, ValueError) as exc:
            result["suites"] = [{"name": journey_id, "status": "infra_error",
                                 "diagnostic": bog84_workspace_diagnostic(journey_id, exc, require_ext4=True)}
                                for journey_id in ids]
            _, reason = summarize(result["suites"])
            return infra(reason)
    (work / "stage").write_text("build")
    try:
        binary = verify.build(source, work, evidence / "build.log", sha=sha)
    except verify.Rejected as exc:
        reason = verify.diagnostic(exc)
        result["build"].update(status="rejected", diagnostic=reason)
        result.update(status="rejected", diagnostic=f"build: {reason}")
        checkpoint()
        return verify.reject(work, sha, "build", 0, reason)
    except verify.InfrastructureError as exc:
        result["build"].update(status="infra_error", diagnostic=verify.diagnostic(exc))
        return infra("build: " + verify.diagnostic(exc))
    digest = verify.file_sha256(binary)
    result["build"].update(status="passed", binary_sha256=digest)
    try:
        registry = load_registry()
    except (ValueError, json.JSONDecodeError) as exc:
        return infra(str(exc))
    (work / "stage").write_text(f"journeys ({len(ids)})")
    results = run_journeys(ids, registry, binary, work=work)
    for entry in results:
        host = f" {entry['host']}" if "host" in entry else ""
        print(f"JOURNEY {entry['name']}{host} {entry['status']} {entry.get('seconds', 0)}s {entry.get('diagnostic', '')}")
    result["suites"] = results
    code, reason = summarize(results)
    if code == 0:
        result["status"] = "passed"
        checkpoint()
        (work / "passed").write_text(f"{sha} {digest} {len(results)}\n")
        return 0
    if code == 1:
        result.update(status="rejected", diagnostic=reason)
        checkpoint()
        passed = sum(1 for r in results if r["status"] == "passed")
        return verify.reject(work, sha, "journeys", passed, reason)
    return infra(reason)
