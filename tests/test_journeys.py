"""Regressions for the release acceptance journeys profile."""
from contextlib import nullcontext, redirect_stdout
import hashlib
import io
import json
import os
from pathlib import Path
import runpy
import shutil
import subprocess
import sys
import tarfile
import tempfile
from textwrap import dedent
import types
import unittest
import zipfile
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import journeys
import verify
from infrastructure import build_bog_8_1, build_loghub_6_0, prepare_bog84_density

LOGHUB_BUNDLE = ROOT / "infrastructure" / "loghub-fixtures.tar.gz"


def script(body):
    return "import sys\n" + body + "\n"


class JourneysTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name) / "journeys"
        (self.dir / "0.1").mkdir(parents=True)
        files = {
            "pass.py": script("print('passed'); sys.exit(0)"),
            "fail.py": script("print('expected 204; observed 500'); sys.exit(1)"),
            "broken.py": script("print('harness error: boom'); sys.exit(2)"),
            "slow.py": script("import time; time.sleep(5)"),
        }
        for name, body in files.items():
            (self.dir / "0.1" / name).write_text(body)
        self.registry = {
            "bog/0.1/O1/J1": "0.1/pass.py",
            "bog/0.1/O1/J2": "0.1/fail.py",
            "bog/0.1/O2/J1": "0.1/broken.py",
            "bog/0.1/O2/J2": "0.1/slow.py",
            "bog/0.1/O3/J1": "../escape.py",
        }
        (self.dir / "index.json").write_text(json.dumps(self.registry))
        self.binary = Path(self.tmp.name) / "bog"
        self.binary.write_text("")

    def tearDown(self):
        self.tmp.cleanup()

    def run_ids(self, ids, timeout=3):
        return journeys.run_journeys(ids, self.registry, self.binary, timeout=timeout, directory=self.dir)

    def test_requested_journeys_parses_and_rejects_malformed_ids(self):
        ids, bad = journeys.requested_journeys(" bog/0.1/O1/J1, bog/0.1/O1/J1,,bog/O1/J1 ")
        self.assertEqual(ids, ["bog/0.1/O1/J1", "bog/O1/J1"])
        self.assertEqual(bad, ["bog/O1/J1"])

    def test_bog84_frozen_entry_points_reach_workload_setup_with_four_cpus(self):
        self.check_bog84_workload_setup((("100000", 4), ("400000", 3), ("400000", 4), ("400000", 5)))

    def test_bog84_managed_o4_without_ext4_reports_both_journeys_before_build(self):
        self.check_bog84_overlay_preflight(sorted(journeys.BOG84_O4_JOURNEYS))

    def test_bog84_direct_o4_job_without_run_uid_still_requires_ext4(self):
        self.check_bog84_overlay_preflight(
            sorted(journeys.BOG84_O4_JOURNEYS), {"KSLIP_PARAM_MODE": "journeys"},
        )

    def test_bog84_local_intake_without_ext4_reports_infrastructure_before_build(self):
        self.check_bog84_overlay_preflight([journeys.BOG84_INTAKE])

    def check_bog84_overlay_preflight(self, ids, job_env=None, *, expected_overlay=None):
        work = Path(self.tmp.name).resolve()
        env = {**(job_env or {"KSLIP_RUN_UID": "stock-job"}),
               "SLIPWAY_PARAM_JOURNEYS": ",".join(ids)}
        with patch.dict(os.environ, env, clear=True), \
             patch.object(journeys, "BOG84_WORKLOAD_MOUNT", work / "unmounted"), \
             patch.object(journeys.subprocess, "check_output", return_value="overlay\n"), \
             patch.object(journeys.subprocess, "run") as launch, \
             patch.object(verify, "build") as build, patch("sys.stderr", new_callable=io.StringIO):
            self.assertEqual(journeys.main(work, work, "a" * 40, verify), 2)
        build.assert_not_called()
        launch.assert_not_called()
        report = json.loads((work / "artifacts" / "result.json").read_text())
        self.assertEqual(report["status"], "infra_error")
        self.assertEqual([(entry["name"], entry["status"]) for entry in report["suites"]],
                         [(journey_id, "infra_error") for journey_id in ids])
        for entry in report["suites"]:
            self.assertIn("bog-84-workload claim", entry["diagnostic"])
            self.assertIn(f"{expected_overlay or work} is overlay", entry["diagnostic"])
            if entry["name"] in journeys.BOG84_O4_JOURNEYS:
                self.assertIn("infrastructure/check_bog84_o4_job.sh", entry["diagnostic"])
            if entry["name"] == journeys.BOG84_INTAKE:
                self.assertIn("--prepare-o1-run and --preflight-o1", entry["diagnostic"][:journeys.MESSAGE_LIMIT])
        self.assertFalse((work / "passed").exists())

    def test_bog84_local_intake_preflight_proceeds_to_frozen_entrypoint_on_ext4(self):
        self.check_bog84_workload_setup(
            (("400000", 4),), selected_ids=[journeys.BOG84_INTAKE], standard_mount=True,
            job_env={"BOG84_O4_WORKLOAD": "", "TMPDIR": "", "TMP": "", "TEMP": ""},
        )

    def test_bog84_local_intake_discovers_relocated_claim_from_mountinfo(self):
        root = Path(self.tmp.name).resolve()
        mountinfo = root / "mountinfo"
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        for full_claim, stale_override in ((False, False), (False, True), (True, False), (True, True)):
            with self.subTest(full_claim=full_claim, stale_override=stale_override):
                source = journeys.BOG84_WORKER_SCRATCH
                if full_claim:
                    source = source.parent
                target = str(root / "workload").replace(" ", r"\040")
                mountinfo.write_text(f"31 22 8:1 {source} {target} rw - ext4 /dev/sda1 rw\n")
                with patch.object(journeys, "LINUX_MOUNTINFO", mountinfo):
                    self.check_bog84_workload_setup(
                        (("native", 0),) if native else (("400000", 4),), native=native,
                        selected_ids=[journeys.BOG84_INTAKE], worker_layout=full_claim, worker_root_env=None,
                        job_env={"BOG84_O4_WORKLOAD": "", "BOG84_WORKLOAD_ROOT": "", "TMPDIR": "",
                                 "KSLIP_PARAM_BOG84_WORKDIR": str(root / "retired") if stale_override else "",
                                 "SLIPWAY_PARAM_BOG84_WORKLOAD_ROOT": "", "KSLIP_PARAM_BOG84_WORKLOAD_ROOT": ""},
                    )

    def test_bog84_mountinfo_ignores_unrelated_and_overlay_mounts(self):
        mountinfo = Path(self.tmp.name) / "mountinfo"
        mountinfo.write_text(
            "30 22 8:1 / /whole-filesystem rw - ext4 /dev/sda1 rw\n"
            "31 22 8:1 /unrelated/scratch /other rw - ext4 /dev/sda1 rw\n"
            "34 22 8:1 /scratch /unidentified-scratch rw - ext4 /dev/sda2 rw\n"
            "32 22 0:6 /srv/bog-84-workload/scratch /wrong-fs rw - overlay overlay rw\n"
            r"33 22 8:1 /srv/bog-84-workload/scratch /with\040space rw - ext4 /dev/sda1 rw" "\n"
        )
        with patch.object(journeys, "LINUX_MOUNTINFO", mountinfo):
            self.assertEqual(list(journeys.bog84_mounted_workload({}, "scratch")),
                             [Path("/with space")])

    def test_bog84_local_intake_uses_named_kubelet_scratch_subpath(self):
        root = Path(self.tmp.name).resolve()
        target = root / "volume-subpaths" / "bog-84-workload" / "verify" / "0"
        mountinfo = root / "mountinfo"
        unrelated = root / "volume-subpaths" / "other-volume" / "verify" / "0"
        mountinfo.write_text(
            f"31 22 8:1 /scratch {unrelated} rw - ext4 /dev/sda1 rw\n"
            f"32 22 8:2 /scratch {target} rw - ext4 /dev/sda2 rw\n"
        )
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        with patch.object(journeys, "LINUX_MOUNTINFO", mountinfo):
            self.assertEqual(list(journeys.bog84_mounted_workload({}, "scratch")), [target])
            self.check_bog84_workload_setup(
                (("native", 0),) if native else (("400000", 4),), native=native,
                selected_ids=[journeys.BOG84_INTAKE], default_mount=root / "absent",
                worker_root_env=None, workload=target, job_env={"BOG84_O4_WORKLOAD": ""},
            )

    def test_bog84_o4_launches_from_separate_kubelet_scratch_and_tools_binds(self):
        root = Path(self.tmp.name).resolve()
        mounts = root / "volume-subpaths" / "bog-84-workload" / "verify"
        scratch, tools = mounts / "0", mounts / "1"
        tools.mkdir(parents=True)
        clickhouse = tools / "clickhouse"
        clickhouse.touch(mode=0o755)
        mountinfo = root / "mountinfo"
        mountinfo.write_text(
            f"31 22 8:1 /scratch {scratch} rw - ext4 /dev/sda1 rw\n"
            f"32 22 8:1 /tools {tools} ro - ext4 /dev/sda1 rw\n"
        )
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        with patch.object(journeys, "LINUX_MOUNTINFO", mountinfo):
            self.check_bog84_workload_setup(
                (("native", 0),) if native else (("400000", 4),), native=native,
                selected_ids=sorted(journeys.BOG84_O4_JOURNEYS), workload=scratch,
                job_env={"BOG84_O4_WORKLOAD": "", "KSLIP_PARAM_BOG84_WORKDIR": "/bog-workload/retired",
                         "EXPECTED_CLICKHOUSE": str(clickhouse)},
            )

    def test_bog84_o4_launches_from_full_claim_at_kubelet_subpath(self):
        root = Path(self.tmp.name).resolve()
        subpaths = root / "volume-subpaths"
        claim = subpaths / "bog-84-workload" / "verify" / "0"
        unrelated = subpaths / "other-volume" / "verify" / "0"
        scratch = claim / "scratch"
        clickhouse = claim / "tools" / "clickhouse"
        for target in (unrelated, claim):
            (target / "scratch").mkdir(parents=True)
            (target / "tools").mkdir()
            (target / "tools" / "clickhouse").touch(mode=0o755)
        mountinfo = root / "mountinfo"
        mountinfo.write_text(
            f"31 22 8:1 / {unrelated} rw - ext4 /dev/sda1 rw\n"
            f"32 22 8:2 / {claim} rw - ext4 /dev/sda2 rw\n"
        )
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        with patch.object(journeys, "LINUX_MOUNTINFO", mountinfo):
            self.check_bog84_workload_setup(
                (("native", 0),) if native else (("400000", 4),), native=native,
                selected_ids=sorted(journeys.BOG84_O4_JOURNEYS), workload=scratch,
                default_mount=root / "unmounted", worker_root_env=None,
                job_env={"BOG84_O4_WORKLOAD": "", "KSLIP_PARAM_BOG84_WORKDIR": "/bog-workload/retired",
                         "EXPECTED_CLICKHOUSE": str(clickhouse)},
            )

    def test_bog84_local_intake_uses_claim_below_separate_ext4_ancestor(self):
        root = Path(self.tmp.name).resolve()
        mountinfo = root / "mountinfo"
        target = str(root / "workload").replace(" ", r"\040")
        mountinfo.write_text(
            f"31 22 8:1 /qualified/archive-bench/scratch {target} rw - ext4 /dev/sdb1 rw\n"
        )
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        with patch.object(journeys, "LINUX_MOUNTINFO", mountinfo):
            self.check_bog84_workload_setup(
                (("native", 0),) if native else (("400000", 4),), native=native,
                selected_ids=[journeys.BOG84_INTAKE],
                job_env={"KSLIP_PARAM_BOG84_WORKLOAD_ROOT": "/data/qualified/archive-bench",
                         "KSLIP_PARAM_BOG84_WORKDIR": str(root / "retired"),
                         "BOG84_O4_WORKLOAD": "", "TMPDIR": ""},
            )

    def test_bog84_local_intake_uses_relocated_filesystem_root_claim(self):
        root = Path(self.tmp.name).resolve()
        mountinfo = root / "mountinfo"
        target = str(root / "workload").replace(" ", r"\040")
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        for full_claim in (False, True):
            with self.subTest(full_claim=full_claim), patch.object(journeys, "LINUX_MOUNTINFO", mountinfo):
                source = "/" if full_claim else "/scratch"
                mountinfo.write_text(f"31 22 8:1 {source} {target} rw - ext4 /dev/sdb1 rw\n")
                self.check_bog84_workload_setup(
                    (("native", 0),) if native else (("400000", 4),), native=native,
                    selected_ids=[journeys.BOG84_INTAKE], worker_layout=full_claim, worker_root_env=None,
                    job_env={"KSLIP_PARAM_BOG84_WORKLOAD_ROOT": "/srv/benchmark/workload",
                             "BOG84_O4_WORKLOAD": "", "TMPDIR": ""},
                )

    def test_bog84_o4_executes_from_remounted_claim_on_separate_srv_filesystem(self):
        root = Path(self.tmp.name).resolve()
        old_mount = root / "unmounted"
        mountinfo = root / "mountinfo"
        target = str(root / "workload").replace(" ", r"\040")
        mountinfo.write_text(
            f"31 22 8:1 /bog-84-workload {target} rw - ext4 /dev/sdb1 rw\n"
        )
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        with patch.object(journeys, "LINUX_MOUNTINFO", mountinfo):
            self.check_bog84_workload_setup(
                (("native", 0),) if native else (("400000", 4),), native=native,
                selected_ids=sorted(journeys.BOG84_O4_JOURNEYS),
                worker_layout=True, worker_root_env=None, default_mount=old_mount,
                job_env={"BOG84_WORKLOAD_ROOT": "", "SLIPWAY_PARAM_BOG84_WORKLOAD_ROOT": "",
                         "KSLIP_PARAM_BOG84_WORKLOAD_ROOT": "",
                         "KSLIP_PARAM_BOG84_WORKDIR": str(old_mount / "old-scratch"),
                         "KSLIP_PARAM_BOG84_CLICKHOUSE": "/bog-tools/clickhouse"},
            )

    def test_bog84_o4_executes_from_remounted_custom_claim_on_separate_filesystem(self):
        root = Path(self.tmp.name).resolve()
        mountinfo = root / "mountinfo"
        target = str(root / "workload").replace(" ", r"\040")
        mountinfo.write_text(f"31 22 8:1 /archive-bench {target} rw - ext4 /dev/sdb1 rw\n")
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        stale_mount = root / "previous-worker" / "scratch"
        with patch.object(journeys, "LINUX_MOUNTINFO", mountinfo):
            self.check_bog84_workload_setup(
                (("native", 0),) if native else (("400000", 4),), native=native,
                selected_ids=sorted(journeys.BOG84_O4_JOURNEYS), worker_layout=True,
                worker_root_env=None,
                job_env={"KSLIP_PARAM_BOG84_WORKLOAD_ROOT": "/data/qualified/archive-bench",
                         "KSLIP_PARAM_BOG84_WORKDIR": str(stale_mount),
                         "KSLIP_PARAM_BOG84_CLICKHOUSE": "/bog-tools/clickhouse"},
            )

    def test_bog84_o2_j2_uses_relocated_claim_after_cpu_qualification(self):
        root = Path(self.tmp.name).resolve()
        mountinfo = root / "mountinfo"
        worker = journeys.BOG84_WORKER_SCRATCH.parent
        target = str(root / "workload").replace(" ", r"\040")
        mountinfo.write_text(f"31 22 8:1 {worker} {target} rw - ext4 /dev/sda1 rw\n")
        with patch.object(journeys, "LINUX_MOUNTINFO", mountinfo):
            self.check_bog84_workload_setup(
                (("100000", 4), ("400000", 3), ("400000", 4)),
                selected_ids=[journeys.BOG84_RAW_SEARCH], worker_layout=True, worker_root_env=None,
                job_env={"BOG84_WORKLOAD_ROOT": "", "KSLIP_PARAM_BOG84_WORKLOAD_ROOT": "",
                         "SLIPWAY_PARAM_BOG84_WORKLOAD_ROOT": "",
                         "KSLIP_PARAM_BOG84_CLICKHOUSE": "/bog-tools/clickhouse"},
            )

    def test_bog84_local_intake_enters_frozen_journey_with_configured_workload_root(self):
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        workload = Path(self.tmp.name).resolve() / "workload"
        unmounted = workload / "absent"
        for full_claim in (False, True):
            with self.subTest(full_claim=full_claim):
                self.check_bog84_workload_setup(
                    (("native", 0),) if native else (("400000", 4),), native=native,
                    selected_ids=[journeys.BOG84_INTAKE], worker_layout=full_claim,
                    worker_root_env="KSLIP_PARAM_BOG84_WORKLOAD_ROOT", default_mount=unmounted,
                    job_env={"BOG84_O4_WORKLOAD": "", "KSLIP_PARAM_BOG84_WORKLOAD_ROOT": str(workload),
                             "KSLIP_PARAM_BOG84_WORKDIR": str(workload if full_claim else unmounted)},
                )

    def test_bog84_local_intake_discovers_scratch_inside_explicit_workdir(self):
        mount = Path(self.tmp.name).resolve() / "workload"
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        self.check_bog84_workload_setup(
            (("native", 0),) if native else (("400000", 4),), native=native,
            selected_ids=[journeys.BOG84_INTAKE], worker_layout=True, worker_root_env=None,
            job_env={"KSLIP_PARAM_BOG84_WORKDIR": str(mount),
                     "BOG84_WORKLOAD_ROOT": "", "KSLIP_PARAM_BOG84_WORKLOAD_ROOT": "",
                     "SLIPWAY_PARAM_BOG84_WORKLOAD_ROOT": ""},
        )

    def test_bog84_local_intake_uses_qualified_claim_when_configured_child_is_gone(self):
        mount = Path(self.tmp.name).resolve() / "workload"
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        self.check_bog84_workload_setup(
            (("native", 0),) if native else (("400000", 4),), native=native,
            selected_ids=[journeys.BOG84_INTAKE], standard_mount=True,
            job_env={"KSLIP_PARAM_BOG84_WORKDIR": str(mount / "old-scratch")},
        )

    def test_bog84_local_intake_runs_with_controller_claim_and_stale_external_workdir(self):
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        stale = Path(self.tmp.name).resolve() / "old-worker" / "scratch"
        self.check_bog84_workload_setup(
            (("native", 0),) if native else (("400000", 4),), native=native,
            selected_ids=[journeys.BOG84_INTAKE],
            job_env={"KSLIP_PARAM_BOG84_WORKDIR": str(stale)},
        )
        stale.parent.mkdir()
        self.check_bog84_overlay_preflight([journeys.BOG84_INTAKE], {
            "KSLIP_PARAM_MODE": "journeys",
            "KSLIP_PARAM_BOG84_WORKDIR": str(stale),
            "BOG84_O4_WORKLOAD": str(stale.parent),
        }, expected_overlay=stale.parent)

    def test_bog84_local_intake_uses_mounted_claim_with_only_a_stale_workdir_alias(self):
        base = Path(self.tmp.name).resolve()
        stale = base / "previous-worker" / "scratch"
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        # A retained Job may have only the old override. The claim mounted by
        # the retry must still reach the frozen entrypoint, including CPU checks.
        self.check_bog84_workload_setup(
            (("native", 0),) if native else (("400000", 4),),
            native=native, selected_ids=[journeys.BOG84_INTAKE], standard_mount=True,
            job_env={"BOG84_O4_WORKLOAD": "", "KSLIP_PARAM_BOG84_WORKDIR": str(stale)},
        )
        self.assertFalse(stale.exists())

    def test_bog84_local_intake_stale_child_does_not_allow_overlay(self):
        work = Path(self.tmp.name).resolve()
        mount = work / "unmounted"
        mount.mkdir()
        self.check_bog84_overlay_preflight([journeys.BOG84_INTAKE], {
            "KSLIP_PARAM_MODE": "journeys",
            "KSLIP_PARAM_BOG84_WORKDIR": str(mount / "old-scratch"),
        }, expected_overlay=mount)

    def test_bog84_local_intake_uses_claim_instead_of_retained_native_path(self):
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        worker_scratch = Path(self.tmp.name).resolve() / "unmounted-worker" / "scratch"
        env = {"KSLIP_PARAM_BOG84_WORKDIR": str(worker_scratch),
               "BOG84_O4_WORKLOAD": "", "BOG84_WORKLOAD_ROOT": "",
               "SLIPWAY_PARAM_BOG84_WORKLOAD_ROOT": "", "KSLIP_PARAM_BOG84_WORKLOAD_ROOT": ""}
        with patch.object(journeys, "BOG84_WORKER_SCRATCH", worker_scratch):
            self.check_bog84_workload_setup(
                (("native", 0),) if native else (("400000", 4),), native=native,
                selected_ids=[journeys.BOG84_INTAKE], standard_mount=True, job_env=env,
            )
            overlay_mount = Path(self.tmp.name).resolve() / "unmounted"
            overlay_mount.mkdir()
            self.check_bog84_overlay_preflight(
                [journeys.BOG84_INTAKE], env, expected_overlay=overlay_mount,
            )

    def test_bog84_o2_j2_uses_mounted_scratch_without_workspace_aliases(self):
        self.check_bog84_workload_setup(
            (("100000", 4), ("400000", 4)), selected_ids=[journeys.BOG84_RAW_SEARCH],
            job_env={"BOG84_O4_WORKLOAD": "", "TMPDIR": ""}, standard_mount=True,
        )

    def test_bog84_o2_j2_uses_provisioned_worker_scratch_and_clickhouse(self):
        with patch.object(journeys, "BOG84_WORKLOAD_MOUNT", Path(self.tmp.name) / "unmounted"):
            self.check_bog84_workload_setup(
                (("100000", 4), ("400000", 4)), selected_ids=[journeys.BOG84_RAW_SEARCH], worker_layout=True,
            )

    def test_bog84_o2_j2_reaches_comparison_from_full_workload_mount(self):
        self.check_bog84_workload_setup(
            (("100000", 4), ("400000", 4)), selected_ids=[journeys.BOG84_RAW_SEARCH],
            worker_layout=True, worker_root_env="BOG84_O4_WORKLOAD",
        )

    def test_bog84_o2_j2_reaches_comparison_with_stale_controller_paths(self):
        unmounted = Path(self.tmp.name).resolve() / "unmounted"
        self.check_bog84_workload_setup(
            (("100000", 4), ("400000", 4)), selected_ids=[journeys.BOG84_RAW_SEARCH],
            worker_layout=True, worker_root_env="BOG84_O4_WORKLOAD", default_mount=unmounted,
            job_env={"KSLIP_PARAM_BOG84_WORKDIR": str(unmounted),
                     "KSLIP_PARAM_BOG84_CLICKHOUSE": "/bog-tools/clickhouse"},
        )

    @unittest.skipUnless(os.environ.get("BOG84_O1_JOB_SPEC"), "requires the patched kslip Job builder output")
    def test_bog84_managed_o1_job_launches_frozen_entrypoint(self):
        source = Path(os.environ["BOG84_O1_JOB_SPEC"])
        job = json.loads(source.read_text())
        checker = ROOT / "infrastructure/check_bog84_o4_job.sh"
        checked = subprocess.run([checker, "--manifest", source], capture_output=True, text=True, timeout=5)
        self.assertEqual(checked.returncode, 0, checked.stdout + checked.stderr)

        [container] = job["spec"]["template"]["spec"]["containers"]
        env = {item["name"]: item.get("value", "") for item in container["env"]}
        ids, malformed = journeys.requested_journeys(env["KSLIP_PARAM_JOURNEYS"])
        self.assertEqual(malformed, [])
        self.assertEqual(ids, ["bog/8.4/O1/J1", "bog/8.4/O1/J2", journeys.BOG84_INTAKE])
        self.assertEqual(env["KSLIP_PARAM_BOG84_WORKDIR"], "/bog-workload")
        self.assertEqual(env["KSLIP_PARAM_ARTIFACT_DIR"], "/bog-workload")
        self.assertEqual(env["TMPDIR"], "/bog-workload")
        quota = str(int(container["resources"]["limits"]["cpu"]) * 100000)
        self.check_bog84_workload_setup(((quota, 4),), selected_ids=[journeys.BOG84_INTAKE], job_env=env)

        container["volumeMounts"] = []
        invalid = Path(self.tmp.name) / "missing-scratch-mount.json"
        invalid.write_text(json.dumps(job))
        rejected = subprocess.run([checker, "--manifest", invalid], capture_output=True, text=True, timeout=5)
        self.assertEqual(rejected.returncode, 2, rejected.stdout + rejected.stderr)
        self.assertIn("lacks Bog 8.4 benchmark provisioning", rejected.stderr)

    @unittest.skipUnless(os.environ.get("BOG84_O2_JOB_SPEC"), "requires the patched kslip Job builder output")
    def test_bog84_managed_o2_job_launches_frozen_entrypoints(self):
        source = Path(os.environ["BOG84_O2_JOB_SPEC"])
        job = json.loads(source.read_text())
        checker = ROOT / "infrastructure/check_bog84_o4_job.sh"
        command = [checker, "--manifest", source]
        checked = subprocess.run(command, capture_output=True, text=True, timeout=5)
        self.assertEqual(checked.returncode, 0, checked.stdout + checked.stderr)

        [container] = job["spec"]["template"]["spec"]["containers"]
        env = {item["name"]: item.get("value", "") for item in container["env"]}
        ids, malformed = journeys.requested_journeys(env["KSLIP_PARAM_JOURNEYS"])
        self.assertEqual(malformed, [])
        self.assertEqual(ids, ["bog/8.4/O2/J1", journeys.BOG84_RAW_SEARCH, journeys.BOG84_DENSITY])
        self.assertEqual(env["KSLIP_PARAM_BOG84_WORKDIR"], "/bog-workload")
        self.assertEqual(env["KSLIP_PARAM_BOG84_CLICKHOUSE"], "/bog-tools/clickhouse")
        self.assertEqual(env["KSLIP_PARAM_BOG84_DENSITY"], "/fixtures/density")
        quota = str(int(container["resources"]["limits"]["cpu"]) * 100000)
        self.check_bog84_workload_setup((("100000", 4), (quota, 4)),
                                        selected_ids=[journeys.BOG84_RAW_SEARCH], job_env=env)
        density, = (mount for mount in container["volumeMounts"] if mount["mountPath"] == "/fixtures/density")
        self.check_bog84_density_launch(job_env=env, bundle_subpath=density["subPath"])

        # The reported failure loses both requirements in a single Job.
        cpu_limit = container["resources"]["limits"]["cpu"]
        container["resources"]["limits"]["cpu"] = "1"
        container["volumeMounts"].remove(density)
        invalid = Path(self.tmp.name) / "unprovisioned-o2.json"
        invalid.write_text(json.dumps(job))
        rejected = subprocess.run([checker, "--manifest", invalid], capture_output=True, text=True, timeout=5)
        self.assertEqual(rejected.returncode, 2, rejected.stdout + rejected.stderr)
        self.assertIn("cpuLimit=1", rejected.stderr)
        self.assertIn("O2/J3 requires the density bundle at /fixtures/density", rejected.stderr)
        container["resources"]["limits"]["cpu"] = cpu_limit
        container["volumeMounts"].append(density)

        # O2 benchmark workspace checks still apply when a release Job selects other objectives.
        next(item for item in container["env"] if item["name"] == "KSLIP_PARAM_JOURNEYS")["value"] += ",bog/8.4/O3/J1"
        next(item for item in container["env"] if item["name"] == "KSLIP_PARAM_BOG84_WORKDIR")["value"] = "/unmounted"
        invalid = Path(self.tmp.name) / "mixed-job.json"
        invalid.write_text(json.dumps(job))
        rejected = subprocess.run([checker, "--manifest", invalid], capture_output=True, text=True, timeout=5)
        self.assertEqual(rejected.returncode, 2, rejected.stdout + rejected.stderr)
        self.assertIn("O2 workspace override /unmounted", rejected.stderr)

    @unittest.skipUnless(os.environ.get("BOG84_O4_JOB_SPEC"), "requires the patched kslip Job builder output")
    def test_bog84_managed_o4_job_launches_frozen_entrypoints(self):
        source = Path(os.environ["BOG84_O4_JOB_SPEC"])
        job = json.loads(source.read_text())
        checker = ROOT / "infrastructure/check_bog84_o4_job.sh"
        checked = subprocess.run([checker, "--manifest", source], capture_output=True, text=True, timeout=5)
        self.assertEqual(checked.returncode, 0, checked.stdout + checked.stderr)

        pod = job["spec"]["template"]["spec"]
        [container] = pod["containers"]
        env = {item["name"]: item.get("value", "") for item in container["env"]}
        ids, malformed = journeys.requested_journeys(env["KSLIP_PARAM_JOURNEYS"])
        self.assertEqual(malformed, [])
        self.assertEqual(ids, sorted(journeys.BOG84_O4_JOURNEYS))
        quota = str(int(container["resources"]["limits"]["cpu"]) * 100000)
        self.check_bog84_workload_setup((("100000", 4), (quota, 4)), selected_ids=ids, job_env=env)

        container["volumeMounts"] = [
            mount for mount in container["volumeMounts"] if mount["mountPath"] != "/bog-workload"
        ]
        invalid = Path(self.tmp.name) / "missing-scratch-mount.json"
        invalid.write_text(json.dumps(job))
        rejected = subprocess.run([checker, "--manifest", invalid], capture_output=True, text=True, timeout=5)
        self.assertEqual(rejected.returncode, 2, rejected.stdout + rejected.stderr)
        self.assertIn("lacks Bog 8.4 benchmark provisioning", rejected.stderr)

    def test_bog84_capture_retries_incomplete_du_and_reports_other_errors(self):
        registry = journeys.load_registry(ROOT / "journeys")
        smoke = dedent("""\
            from contextlib import nullcontext
            from pathlib import Path
            import runpy
            import subprocess
            import sys
            from unittest.mock import patch

            error, wrapper, script, *args = sys.argv[1:]
            sys.path.insert(0, str(Path(script).parent))
            import archive

            directory = Path(args[args.index('--workdir') + 1]) / 'data'
            directory.mkdir()
            command = ['du', '-s', '-B1', str(directory)]
            failed = subprocess.CompletedProcess(command, 1, b'10 data',
                f'du: cannot access {directory}/reclaimed: {error}'.encode())
            complete = subprocess.CompletedProcess(command, 0, b'4096 data', b'')
            with (patch.object(archive, 'installation', return_value=nullcontext()),
                  patch.object(archive, 'ingest'), patch.object(archive, 'checkpoint'),
                  patch.object(subprocess, 'run', side_effect=[failed, complete]) as du):
                def query_page(*args, **kwargs):
                    assert [call.args[0] for call in du.call_args_list] == [command, command]
                    archive.expect(False, 'query after complete allocation sample', 'smoke boundary')

                with patch.object(archive, 'query_page', side_effect=query_page):
                    sys.argv = [wrapper, script, *args]
                    runpy.run_path(wrapper, run_name='__main__')
            """)
        run = subprocess.run
        for error, status, diagnostic in (
            ("No such file or directory", "rejected", "query after complete allocation sample"),
            ("Permission denied", "infra_error", "Permission denied"),
        ):
            with self.subTest(error=error), patch.object(journeys.subprocess, "run", side_effect=
                    lambda command, **kwargs: run([*command[:2], "-c", smoke, error, *command[2:]], **kwargs)):
                [result] = journeys.run_journeys([journeys.BOG84_CAPTURE], registry, self.binary, timeout=5)
            self.assertEqual(result["status"], status, result)
            self.assertIn(diagnostic, result["diagnostic"])

    @unittest.skipUnless(shutil.which("timeout"), "requires GNU timeout for verify.sh")
    def test_kslip_job_inputs_reach_journeys_profile(self):
        base = Path(self.tmp.name).resolve()
        repo = base / "source"
        subprocess.run(["git", "init", "-q", "-b", "main", str(repo)], check=True)
        subprocess.run(
            ["git", "-C", str(repo), "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
             "commit", "-qm", "fixture", "--allow-empty"], check=True,
        )
        commit = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
        shutil.copy2(ROOT / "verify.sh", base)
        shutil.copy2(ROOT / "journeys.py", base)
        (base / "infrastructure").mkdir()
        shutil.copy2(ROOT / "infrastructure/bog83_j1.py", base / "infrastructure")
        (base / "verify.py").write_text(dedent("""\
            import os
            import sys
            from pathlib import Path

            if sys.argv[1] == "--report":
                if os.environ.get("KSLIP_PARAM_ARTIFACT_DIR"):
                    assert os.environ["SLIPWAY_PARAM_ARTIFACT_DIR"] == os.environ["KSLIP_PARAM_ARTIFACT_DIR"]
                    artifacts = Path(sys.argv[2]) / "artifacts"
                    artifacts.mkdir()
                    (artifacts / "result.json").write_text(os.environ["SLIPWAY_PARAM_JOURNEYS"])
            else:
                _, checkout, work, sha, profile = sys.argv
                assert profile == "journeys"
                assert sha == (os.environ.get("KSLIP_CANDIDATE_COMMIT") or os.environ["KSLIP_PARAM_COMMIT"])
                assert os.environ["SLIPWAY_PARAM_JOURNEYS"] == os.environ["KSLIP_PARAM_JOURNEYS"]
                assert (Path(checkout) / ".git").is_dir()
                if expected_root := os.environ.get("EXPECTED_VERIFIER_ROOT"):
                    assert Path(work).parent == Path(expected_root), work
                if os.environ.get("EXPECTED_VERIFIER_TMP"):
                    assert os.environ["TMPDIR"] == os.environ["GOTMPDIR"] == work
                (Path(work) / "passed").write_text("smoke passed")
            """))
        env = {name: value for name, value in os.environ.items()
               if not name.startswith(("SLIPWAY_", "KSLIP_"))}
        env.update(KSLIP_PARAM_MODE="journeys", KSLIP_PARAM_REPOSITORY=str(repo),
                   KSLIP_PARAM_COMMIT=commit)
        workload = base / "workload"
        workload.mkdir()
        findmnt = base / "findmnt"
        findmnt.write_text('#!/bin/sh\n'
                           'if [ "$5" = "$TEST_WORKLOAD" ]; then printf "%s\\n" "$TEST_FILESYSTEM"\n'
                           'elif [ "$5" = "${TEST_TMPFS:-}" ]; then printf "tmpfs\\n"\n'
                           'elif [ "$5" = "${TEST_OVERLAY:-}" ]; then printf "overlay\\n"\n'
                           'else exit 1; fi\n')
        findmnt.chmod(0o755)
        env["PATH"] = f"{base}{os.pathsep}{env['PATH']}"
        env["TEST_WORKLOAD"] = str(workload)
        worker_root = base / "native-worker"
        worker_scratch = worker_root / "scratch"
        worker_scratch.mkdir(parents=True)
        artifact_dir = base / "reports"
        artifact_dir.mkdir()
        cases = [
            ([journeys.BOG84_INTAKE], {}),
            ([journeys.BOG84_INTAKE], {
                "KSLIP_PARAM_BOG84_WORKDIR": str(workload), "TEST_FILESYSTEM": "ext4",
                "EXPECTED_VERIFIER_ROOT": str(workload),
            }),
            ([journeys.BOG84_INTAKE], {
                "BOG84_WORKLOAD_ROOT": str(worker_root), "TMPDIR": str(workload),
                "TEST_WORKLOAD": str(worker_scratch), "TEST_FILESYSTEM": "ext4",
                "EXPECTED_VERIFIER_ROOT": str(worker_scratch), "EXPECTED_VERIFIER_TMP": "1",
            }),
            ([journeys.BOG84_INTAKE], {
                "KSLIP_PARAM_BOG84_WORKLOAD_ROOT": str(worker_root),
                "KSLIP_PARAM_BOG84_WORKDIR": str(worker_root),
                "TEST_WORKLOAD": str(worker_scratch), "TEST_FILESYSTEM": "ext4",
                "EXPECTED_VERIFIER_ROOT": str(worker_scratch), "EXPECTED_VERIFIER_TMP": "1",
            }),
            ([journeys.BOG84_INTAKE], {
                "BOG84_WORKLOAD_ROOT": str(worker_root), "KSLIP_PARAM_BOG84_WORKDIR": str(workload),
                "TEST_WORKLOAD": str(worker_scratch), "TEST_FILESYSTEM": "ext4",
                "EXPECTED_VERIFIER_ROOT": str(worker_scratch), "EXPECTED_VERIFIER_TMP": "1",
            }),
            ([journeys.BOG84_INTAKE], {
                "KSLIP_PARAM_BOG84_WORKDIR": str(worker_root), "KSLIP_PARAM_ARTIFACT_DIR": str(workload),
                "TEST_FILESYSTEM": "ext4", "TEST_OVERLAY": str(worker_root), "EXPECTED_VERIFIER_ROOT": str(workload),
                "EXPECTED_VERIFIER_TMP": "1", "EXPECTED_ARTIFACT_ROOT": str(workload),
            }),
            ([journeys.BOG84_INTAKE], {
                "KSLIP_PARAM_BOG84_WORKDIR": str(worker_root), "TMPDIR": str(workload),
                "TEST_FILESYSTEM": "ext4", "TEST_TMPFS": str(worker_root),
                "EXPECTED_VERIFIER_ROOT": str(workload), "EXPECTED_VERIFIER_TMP": "1",
            }),
            ([journeys.BOG84_INTAKE], {
                "KSLIP_PARAM_BOG84_HOST": "gcp-us-central1", "KSLIP_PARAM_BOG84_WORKDIR": str(workload),
                "TEST_FILESYSTEM": "ext4", "EXPECTED_VERIFIER_ROOT": "/tmp",
            }),
            ([journeys.BOG84_RAW_SEARCH, journeys.BOG84_DENSITY], {}),
            ([journeys.BOG84_RAW_SEARCH], {
                "KSLIP_PARAM_BOG84_WORKDIR": str(workload), "TEST_FILESYSTEM": "ext4",
                "EXPECTED_VERIFIER_ROOT": str(workload), "EXPECTED_VERIFIER_TMP": "1",
            }),
            ([journeys.BOG84_DENSITY], {
                "BOG84_WORKLOAD_ROOT": str(worker_root), "TEST_WORKLOAD": str(worker_scratch),
                "TEST_FILESYSTEM": "ext4", "EXPECTED_VERIFIER_ROOT": str(worker_scratch),
                "EXPECTED_VERIFIER_TMP": "1",
            }),
            ([journeys.BOG84_RAW_SEARCH, journeys.BOG84_DENSITY],
             {"KSLIP_REPOSITORY": str(repo), "KSLIP_CANDIDATE_BRANCH": "main",
              "KSLIP_CANDIDATE_COMMIT": commit, "KSLIP_PARAM_REPOSITORY": str(base / "absent"),
              "KSLIP_PARAM_BRANCH": "wrong", "KSLIP_PARAM_COMMIT": "0" * 40}),
            (sorted(journeys.BOG84_O4_JOURNEYS), {
                "BOG84_O4_WORKLOAD": str(workload), "TEST_FILESYSTEM": "ext4",
                "EXPECTED_VERIFIER_ROOT": str(workload), "KSLIP_PARAM_ARTIFACT_DIR": str(artifact_dir),
            }),
            (sorted(journeys.BOG84_O4_JOURNEYS), {
                "BOG84_O4_WORKLOAD": str(workload), "TEST_FILESYSTEM": "overlay",
                "EXPECTED_VERIFIER_ROOT": "/tmp", "TMPDIR": "",
            }),
            (sorted(journeys.BOG84_O4_JOURNEYS), {
                "KSLIP_PARAM_BOG84_WORKDIR": str(workload), "TEST_FILESYSTEM": "ext4",
                "EXPECTED_VERIFIER_ROOT": str(workload),
            }),
            (sorted(journeys.BOG84_O4_JOURNEYS), {
                "TMPDIR": str(workload), "TEST_FILESYSTEM": "ext4",
                "EXPECTED_VERIFIER_ROOT": str(workload),
            }),
            (sorted(journeys.BOG84_O4_JOURNEYS), {
                "KSLIP_PARAM_BOG84_WORKLOAD_ROOT": str(worker_root),
                "TMPDIR": str(artifact_dir), "TEST_WORKLOAD": str(worker_scratch),
                "TEST_FILESYSTEM": "ext4", "EXPECTED_VERIFIER_ROOT": str(worker_scratch),
                "EXPECTED_VERIFIER_TMP": "1",
            }),
            (sorted(journeys.BOG84_O4_JOURNEYS), {
                "BOG84_O4_WORKLOAD": str(worker_root), "TEST_WORKLOAD": str(worker_scratch),
                "TEST_FILESYSTEM": "ext4", "EXPECTED_VERIFIER_ROOT": str(worker_scratch),
                "EXPECTED_VERIFIER_TMP": "1",
            }),
            (sorted(journeys.BOG84_O4_JOURNEYS), {
                "KSLIP_PARAM_BOG84_WORKDIR": str(worker_root / "retired-scratch"),
                "BOG84_O4_WORKLOAD": str(worker_root), "TEST_WORKLOAD": str(worker_scratch),
                "TEST_FILESYSTEM": "ext4", "EXPECTED_VERIFIER_ROOT": str(worker_scratch),
                "EXPECTED_VERIFIER_TMP": "1",
            }),
            (sorted(journeys.BOG84_O4_JOURNEYS), {
                "KSLIP_PARAM_BOG84_WORKDIR": str(base / "old-claim"),
                "KSLIP_PARAM_BOG84_WORKLOAD_ROOT": str(worker_root),
                "TEST_WORKLOAD": str(worker_scratch), "TEST_FILESYSTEM": "ext4",
                "EXPECTED_VERIFIER_ROOT": str(worker_scratch), "EXPECTED_VERIFIER_TMP": "1",
            }),
            (sorted(journeys.BOG84_O4_JOURNEYS), {
                "KSLIP_PARAM_BOG84_WORKDIR": "/bog-workload", "KSLIP_PARAM_ARTIFACT_DIR": "/bog-workload",
                "BOG84_O4_WORKLOAD": str(worker_root), "TEST_WORKLOAD": str(worker_scratch),
                "TEST_FILESYSTEM": "ext4", "EXPECTED_VERIFIER_ROOT": str(worker_scratch),
                "EXPECTED_VERIFIER_TMP": "1", "EXPECTED_ARTIFACT_ROOT": str(worker_scratch),
            }),
            (sorted(journeys.BOG84_O4_JOURNEYS), {
                "BOG84_O4_WORKLOAD": str(base / "missing"), "TMPDIR": str(artifact_dir),
                "GOTMPDIR": str(workload), "TEST_FILESYSTEM": "ext4",
                "EXPECTED_VERIFIER_ROOT": str(workload), "EXPECTED_VERIFIER_TMP": "1",
            }),
        ]
        if not Path("/bog-workload").exists():
            cases.append(([journeys.BOG84_INTAKE], {
                "KSLIP_PARAM_BOG84_WORKDIR": "/bog-workload/old-scratch", "BOG84_O4_WORKLOAD": str(workload),
                "TEST_FILESYSTEM": "ext4", "EXPECTED_VERIFIER_ROOT": str(workload), "EXPECTED_VERIFIER_TMP": "1",
            }))
            cases.append((sorted(journeys.BOG84_O4_JOURNEYS), {
                "KSLIP_PARAM_BOG84_WORKDIR": "/bog-workload", "KSLIP_PARAM_ARTIFACT_DIR": "/bog-workload",
                "KSLIP_PARAM_BOG84_WORKLOAD_ROOT": str(worker_root), "TEST_WORKLOAD": str(worker_scratch),
                "TEST_FILESYSTEM": "ext4", "EXPECTED_VERIFIER_ROOT": str(worker_scratch),
                "EXPECTED_VERIFIER_TMP": "1", "EXPECTED_ARTIFACT_ROOT": str(worker_scratch),
            }))
            cases.append((sorted(journeys.BOG84_O4_JOURNEYS), {
                "KSLIP_PARAM_BOG84_WORKDIR": "/bog-workload/old-scratch",
                "KSLIP_PARAM_ARTIFACT_DIR": "/bog-workload",
                "TMPDIR": str(artifact_dir), "GOTMPDIR": str(workload), "TEST_FILESYSTEM": "ext4",
                "EXPECTED_VERIFIER_ROOT": str(workload), "EXPECTED_VERIFIER_TMP": "1",
                "EXPECTED_ARTIFACT_ROOT": str(workload),
            }))
        for ids, extra in cases:
            with self.subTest(ids=ids, env=extra):
                selected = ",".join(ids)
                proc = subprocess.run([str(base / "verify.sh")],
                                      env={**env, "KSLIP_PARAM_JOURNEYS": selected, **extra},
                                      capture_output=True, text=True, timeout=10)
                self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
                if "KSLIP_PARAM_ARTIFACT_DIR" in extra:
                    report_root = Path(extra.get("EXPECTED_ARTIFACT_ROOT", artifact_dir))
                    [report] = report_root.glob("bog-verify-*/result.json")
                    self.assertEqual(report.read_text(), selected)
                    shutil.rmtree(report.parent)
                self.assertEqual(list(workload.iterdir()), [])
                self.assertEqual(list(worker_scratch.iterdir()), [])

    @unittest.skipUnless(shutil.which("kubectl") and shutil.which("jq"), "requires kubectl and jq")
    def test_bog84_o1_intake_job_patch_provisions_the_frozen_entry_point(self):
        base = Path(self.tmp.name)
        manifest = base / "job.json"
        inputs = [{"name": "KSLIP_PARAM_MODE", "value": "journeys"},
                  {"name": "KSLIP_PARAM_JOURNEYS", "value": "bog/8.4/O1/J1,bog/8.4/O1/J2,bog/8.4/O1/J3"},
                  {"name": "KSLIP_PARAM_BRANCH", "value": "main"},
                  {"name": "KSLIP_PARAM_COMMIT", "value": "1" * 40}]
        security = {"seccompProfile": {"type": "RuntimeDefault"}}
        digest = "sha256:" + "a" * 64
        container = {"name": "verify", "image": f"docker.io/library/bog-verifier@{digest}",
                     "env": inputs, "resources": {"requests": {"cpu": "100m", "memory": "64Mi"},
                                                  "limits": {"cpu": "1", "memory": "1Gi"}}}
        init = {"name": "source-fetch", "image": "example.invalid/source-fetch",
                "resources": {"requests": {"cpu": "100m", "memory": "64Mi"},
                              "limits": {"cpu": "1", "memory": "256Mi"}}}
        labels = {"batch.kubernetes.io/controller-uid": "old-uid"}
        failed_job = {
            "apiVersion": "batch/v1", "kind": "Job",
            "metadata": {"name": "local-intake", "namespace": "kagent", "uid": "old-uid",
                         "ownerReferences": [{"uid": "old-workflow"}]},
            "spec": {"selector": {"matchLabels": labels},
                     "template": {"metadata": {"labels": labels},
                                  "spec": {"containers": [container], "initContainers": [init],
                                           "nodeName": "source-worker",
                                           "securityContext": security, "restartPolicy": "Never"}}},
            "status": {"failed": 1},
        }
        manifest.write_text(json.dumps(failed_job))
        # The standalone strategic patch must also repair stale workspace
        # aliases when applied without the retry helper.
        stale_job = json.loads(manifest.read_text())
        [stale_container] = stale_job["spec"]["template"]["spec"]["containers"]
        stale_container["env"].extend([
            {"name": "SLIPWAY_PARAM_BOG84_WORKDIR", "value": "/tmp/overlay"},
            {"name": "KSLIP_PARAM_BOG84_WORKDIR", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}},
        ])
        applied = subprocess.run(
            ["kubectl", "patch", "--local", "--type=strategic", "-f", "-",
             "--patch-file", str(ROOT / "infrastructure/bog-8.4-o1-j3-job.patch.yaml"), "-o", "json"],
            input=json.dumps(stale_job), capture_output=True, check=True, text=True, timeout=5,
        )
        [patched_container] = json.loads(applied.stdout)["spec"]["template"]["spec"]["containers"]
        self.assertFalse(any(item.get("valueFrom") for item in patched_container["env"]))
        aliases = {item["name"]: item["value"] for item in patched_container["env"]}
        for alias in ("SLIPWAY_PARAM_BOG84_WORKDIR", "KSLIP_PARAM_BOG84_WORKDIR"):
            self.assertEqual(aliases[alias], "/bog-workload")
        self.check_bog84_workload_setup((("400000", 4),), selected_ids=[journeys.BOG84_INTAKE], job_env=aliases)
        check = ROOT / "infrastructure/check_bog84_o4_job.sh"
        proc = subprocess.run(
            [str(check), "--prepare-o1", str(manifest)],
            check=True, capture_output=True, text=True, timeout=5,
        )
        kubectl = base / "kubectl"
        kubectl.write_text(dedent("""\
            #!/bin/sh
            case "$*" in
                "--request-timeout=5s -n kagent get job -o json -- local-intake")
                    [ "${KUBECONFIG:-}" != "${BOG84_RETRY_KUBECONFIG:-destination-config}" ] || exit 98
                    cat "$FAILED_JOB"
                    ;;
                "--request-timeout=5s -n kagent get job -o json -- missing") exit 1 ;;
                "--request-timeout=5s -n kagent get workflowrun -o json -- expired")
                    [ "${KUBECONFIG:-}" != "${BOG84_RETRY_KUBECONFIG:-destination-config}" ] || exit 98
                    cat "$WORKFLOW_RUN"
                    ;;
                *" get nodes "*)
                    if [ "${NO_QUALIFIED_NODE:-0}" = 1 ]; then echo '{"items":[]}'; else
                        printf '%s' '{"items":[{"metadata":{"name":"qualified-node"},"status":{"conditions":[{"type":"Ready","status":"True"}],"allocatable":{"cpu":"4"}}}]}'
                    fi ;;
                *" get job bog84-o1-retry-test -o json") cat "$ADMITTED_JOB" ;;
                *" get pods -l batch.kubernetes.io/controller-uid=admitted-job-uid -o json") cat "$LIVE_PODS" ;;
                *" exec live-intake -c verify -- python3 -B -c "*)
                    printf '%s' "$*" > "$RUNTIME_PROBE"
                    ;;
                *" -n benchmarks get pvc bog-84-workload --ignore-not-found -o json")
                    [ -z "${BOG84_RETRY_KUBECONFIG:-}" ] || [ "$KUBECONFIG" = "$BOG84_RETRY_KUBECONFIG" ] || exit 98
                    [ "${CLAIM_LOOKUP_ERROR:-0}" != 1 ] || exit 95
                    if [ -n "${PENDING_CLAIM:-}" ] && [ ! -s "$STORAGE_APPLIED" ]; then
                        printf '%s' "$PENDING_CLAIM"
                    elif [ "${BOOTSTRAP_CLAIM:-0}" != 1 ] || [ -s "$STORAGE_APPLIED" ]; then
                        echo '{"status":{"phase":"Bound"}}'
                    fi ;;
                *" -n benchmarks get pvc "*)
                    [ "${BOOTSTRAP_CLAIM:-0}" != 1 ] || [ -s "$STORAGE_APPLIED" ] || exit 96
                    printf '%s' '{"status":{"phase":"Bound"},"spec":{"volumeName":"workload"}}' ;;
                *" get pv bog-84-workload --ignore-not-found "*) printf '%s' "${EXISTING_PV:-}" ;;
                *" get pv "*) printf '%s' "$WORKLOAD_PV" ;;
                *" apply --dry-run=server -f -") cat > "$STORAGE_ADMISSION" ;;
                *" apply -f -") cat > "$STORAGE_APPLIED" ;;
                *" wait --for=jsonpath="*" pvc/bog-84-workload") test -s "$STORAGE_APPLIED" ;;
                *" -n benchmarks create --dry-run=server -f - -o json")
                    cat > "$POD_REQUEST"
                    cat "$ADMITTED_POD"
                    ;;
                *" -n benchmarks create --dry-run=server -f "*" -o json") cat "$ADMITTED_JOB" ;;
                "--request-timeout=10s -n benchmarks create -f "*" -o name")
                    [ "$KUBECONFIG" = "$BOG84_RETRY_KUBECONFIG" ] || exit 98
                    cat "$6" > "$SUBMITTED_FILE" && echo job.batch/bog84-o1-retry-test
                    ;;
                "patch --local "*) exec "$REAL_KUBECTL" "$@" ;;
                *) exit 99 ;;
            esac
            """))
        kubectl.chmod(0o755)
        kube_env = dict(os.environ, PATH=f"{base}{os.pathsep}{os.environ['PATH']}",
                        FAILED_JOB=str(manifest), REAL_KUBECTL=shutil.which("kubectl"))
        command = [str(check), "--prepare-o1", "kagent"]
        live = subprocess.run([*command, "local-intake"], env=kube_env, check=True,
                              capture_output=True, text=True, timeout=5)
        retry = json.loads(live.stdout)
        self.assertEqual(retry, json.loads(proc.stdout))
        missing = subprocess.run([*command, "missing"], env=kube_env,
                                 capture_output=True, text=True, timeout=5)
        self.assertEqual((missing.returncode, missing.stdout), (2, ""))
        self.assertEqual(retry["metadata"], {"generateName": "bog84-o1-retry-", "namespace": "kagent", "labels": {}})
        self.assertNotIn("status", retry)
        self.assertNotIn("selector", retry["spec"])
        self.assertEqual(retry["spec"]["template"]["metadata"]["labels"], {})
        pod = retry["spec"]["template"]["spec"]
        self.assertEqual(pod["initContainers"], [dict(init, resources={
            "requests": init["resources"]["limits"], "limits": init["resources"]["limits"],
        })])
        [verify_container] = pod["containers"]
        self.assertEqual(pod["securityContext"],
                         dict(security, runAsNonRoot=True, runAsUser=65532, runAsGroup=65532))
        self.assertEqual(verify_container["image"], container["image"])
        self.assertEqual(pod["nodeSelector"], {"kubernetes.io/hostname": "bog-linux-01"})
        self.assertNotIn("nodeName", pod)
        self.assertEqual(pod["volumes"], [
            {"name": "bog-84-workload", "persistentVolumeClaim": {"claimName": "bog-84-workload", "readOnly": False}},
        ])
        self.assertEqual(verify_container["resources"],
                         {key: {"cpu": "4", "memory": "1Gi"} for key in ("requests", "limits")})
        self.assertCountEqual(verify_container["env"], [
            *inputs, *(dict(item, name=item["name"].replace("KSLIP_", "SLIPWAY_", 1)) for item in inputs),
            {"name": journeys.BOG84_O4_WORKLOAD_ENV, "value": "/bog-workload"},
            {"name": "TMPDIR", "value": "/bog-workload"},
            {"name": "KSLIP_PARAM_BOG84_WORKDIR", "value": "/bog-workload"},
            {"name": "SLIPWAY_PARAM_BOG84_WORKDIR", "value": "/bog-workload"},
            {"name": "KSLIP_PARAM_ARTIFACT_DIR", "value": "/bog-workload"},
            {"name": "SLIPWAY_PARAM_ARTIFACT_DIR", "value": "/bog-workload"},
        ])
        self.assertEqual(verify_container["volumeMounts"], [
            {"name": "bog-84-workload", "mountPath": "/bog-workload", "subPath": "scratch", "readOnly": False},
        ])
        command = [str(check), "--manifest", str(manifest)]
        unpatched = subprocess.run(command, capture_output=True, text=True, timeout=5)
        self.assertEqual(unpatched.returncode, 2, unpatched.stdout + unpatched.stderr)
        self.assertIn("workloadClaim=unset cpuRequest=100m cpuLimit=1", unpatched.stderr)
        manifest.write_text(proc.stdout)
        patched = subprocess.run(command, capture_output=True, text=True, timeout=5)
        self.assertEqual(patched.returncode, 0, patched.stdout + patched.stderr)
        self.check_bog84_workload_setup((("400000", 4),), selected_ids=[journeys.BOG84_INTAKE],
                                       job_env={item["name"]: item["value"] for item in verify_container["env"]})

        # The WorkflowRun survives Job garbage collection and records the exact image.
        params = {item["name"].removeprefix("KSLIP_PARAM_").lower(): item["value"] for item in inputs}
        params["repository"] = "https://git.example/bog.git"
        params["artifact_dir"] = "/old-worker/reports"
        verification = {"image": container["image"], "attempts": [{"outcome": "InfrastructureError"}]}
        workflow = {"kind": "WorkflowRun", "metadata": {"name": "expired", "namespace": "kagent"},
                    "spec": {"steps": [{"name": "o1", "verify": {
                        "verifier": "bog-blackbox", "params": params, "timeoutSeconds": 1800}}]},
                    "status": {"steps": [{"name": "o1", "verification": verification}]}}
        workflow_file = base / "workflow.json"
        workflow_file.write_text(json.dumps(workflow))
        recovered_command = [str(check), "--prepare-o1-run", "kagent", "expired", "o1"]
        workflow_env = dict(kube_env, WORKFLOW_RUN=str(workflow_file))
        recovered = subprocess.run(recovered_command, env=workflow_env, check=True,
                                   capture_output=True, text=True, timeout=5)
        recovered_job = json.loads(recovered.stdout)["spec"]
        self.assertEqual(recovered_job["activeDeadlineSeconds"], 1800)
        recovered_pod = recovered_job["template"]["spec"]
        [recovered_verify] = recovered_pod["containers"]
        self.assertEqual(recovered_verify["image"], container["image"])
        self.assertEqual(recovered_verify["volumeMounts"], verify_container["volumeMounts"])
        recovered_env = {item["name"]: item["value"] for item in recovered_verify["env"]}
        self.assertEqual(recovered_env, {**{item["name"]: item["value"] for item in verify_container["env"]},
                                         "KSLIP_PARAM_REPOSITORY": params["repository"],
                                         "SLIPWAY_PARAM_REPOSITORY": params["repository"]})
        # Keep the full selection in the generated Job and exercise its frozen intake entry point.
        self.check_bog84_workload_setup((("400000", 4),), selected_ids=[journeys.BOG84_INTAKE],
                                       job_env=recovered_env)
        verification["image"] = "bog-verifier:latest"
        workflow_file.write_text(json.dumps(workflow))
        unpinned = subprocess.run(recovered_command, env=workflow_env,
                                  capture_output=True, text=True, timeout=5)
        self.assertEqual((unpinned.returncode, unpinned.stdout), (2, ""))
        self.assertIn("pinned image", unpinned.stderr)

        # A failed factory Job can be retried in the namespace of a qualified
        # cluster even when the source Git service uses cluster-local DNS.
        repository = "https://mirror.example/bog.git"
        container["env"] = [*inputs,
                            {"name": "KSLIP_PARAM_REPOSITORY", "value": "http://bog-git.kagent.svc/bog.git"},
                            {"name": "SLIPWAY_PARAM_REPOSITORY", "value": "http://stale.example/bog.git"}]
        del failed_job["spec"]["template"]["spec"]["initContainers"]
        manifest.write_text(json.dumps(failed_job))
        mirror = f"registry.example/bog-verifier@{digest}"
        worker = "bog-native-worker"
        workload_root = "/mnt/ext4/bog-workload"
        target_env = dict(kube_env, BOG84_RETRY_NAMESPACE="benchmarks", BOG84_RETRY_REPOSITORY=repository,
                          BOG84_RETRY_IMAGE=mirror, BOG84_O1_NODE=worker, BOG84_WORKLOAD_ROOT=workload_root)
        portable_command = [str(check), "--prepare-o1", "kagent", "local-intake"]
        portable = subprocess.run(portable_command, env=target_env,
                                  check=True, capture_output=True, text=True, timeout=5)
        unpinned_job = json.loads(manifest.read_text())
        unpinned_job["spec"]["template"]["spec"]["containers"][0]["image"] = "bog-verifier:latest"
        unpinned_manifest = base / "unpinned.json"
        unpinned_manifest.write_text(json.dumps(unpinned_job))
        unpinned = subprocess.run([str(check), "--prepare-o1", str(unpinned_manifest)], env=kube_env,
                                  capture_output=True, text=True, timeout=5)
        self.assertEqual((unpinned.returncode, unpinned.stdout), (2, ""))
        self.assertIn("O1 retry requires a digest-pinned verifier image", unpinned.stderr)
        target = json.loads(portable.stdout)
        self.assertEqual(target["metadata"]["namespace"], "benchmarks")
        target_pod = target["spec"]["template"]["spec"]
        self.assertEqual(target_pod["nodeSelector"], {"kubernetes.io/hostname": worker})
        self.assertEqual(target_pod["volumes"], pod["volumes"])
        [target_container] = target_pod["containers"]
        self.assertEqual(target_container["image"], mirror)
        target_inputs = {item["name"]: item["value"] for item in target_container["env"]}
        self.assertEqual(target_inputs, {**{item["name"]: item["value"] for item in inputs},
                                         **{item["name"].replace("KSLIP_", "SLIPWAY_", 1): item["value"]
                                            for item in inputs},
                                         "KSLIP_PARAM_REPOSITORY": repository,
                                         "SLIPWAY_PARAM_REPOSITORY": repository,
                                         "KSLIP_PARAM_BOG84_WORKDIR": "/bog-workload",
                                         "SLIPWAY_PARAM_BOG84_WORKDIR": "/bog-workload",
                                         "KSLIP_PARAM_ARTIFACT_DIR": "/bog-workload",
                                         "SLIPWAY_PARAM_ARTIFACT_DIR": "/bog-workload",
                                         "TMPDIR": "/bog-workload",
                                         journeys.BOG84_O4_WORKLOAD_ENV: "/bog-workload"})
        retry_file = base / "o1-retry.json"
        admitted_file = base / "o1-admitted.json"
        pod_request = base / "o1-pod-request.json"
        admitted_pod = base / "o1-admitted-pod.json"
        retry_file.write_text(portable.stdout)
        storage = subprocess.run([str(check), "--storage-o1", "benchmarks"], env=target_env,
                                 check=True, capture_output=True, text=True, timeout=5)
        [destination_volume, destination_claim] = json.loads(storage.stdout)["items"]
        self.assertEqual(destination_volume["spec"]["local"]["path"], workload_root)
        self.assertEqual(destination_volume["spec"]["claimRef"], destination_claim["metadata"])
        self.assertEqual(destination_claim["metadata"], {
            "namespace": target["metadata"]["namespace"],
            "name": target_pod["volumes"][0]["persistentVolumeClaim"]["claimName"],
        })
        self.assertEqual(destination_claim["spec"]["volumeName"], destination_volume["metadata"]["name"])
        affinity = destination_volume["spec"]["nodeAffinity"]["required"]
        host_labels = affinity["nodeSelectorTerms"][0]["matchExpressions"][0]["values"]
        self.assertEqual(host_labels, [worker])
        preflight = [str(check), "--preflight-o1", "benchmarks", str(retry_file)]
        destination_env = dict(target_env, RETRY_FILE=str(retry_file), ADMITTED_JOB=str(admitted_file),
                               POD_REQUEST=str(pod_request), ADMITTED_POD=str(admitted_pod),
                               WORKLOAD_PV=json.dumps(destination_volume))
        target["metadata"].update(name="bog84-o1-retry-test", uid="admitted-job-uid")
        admitted_pod.write_text(json.dumps({"kind": "Pod", "spec": target_pod}))
        artifact_param = next(item for item in target_container["env"]
                              if item["name"] == "SLIPWAY_PARAM_ARTIFACT_DIR")
        artifact_param["value"] = "/old-worker/reports"
        admitted_file.write_text(json.dumps(target))
        stale_artifacts = subprocess.run(preflight, env=destination_env, capture_output=True, text=True, timeout=5)
        self.assertEqual(stale_artifacts.returncode, 2, stale_artifacts.stdout)
        self.assertIn("admission must preserve", stale_artifacts.stderr)
        artifact_param["value"] = "/bog-workload"
        admitted_file.write_text(json.dumps(target))
        host_labels[:] = ["bog-linux-01"]
        wrong_worker = subprocess.run(preflight, env=dict(destination_env, WORKLOAD_PV=json.dumps(destination_volume)),
                                      capture_output=True, text=True, timeout=5)
        self.assertEqual(wrong_worker.returncode, 2, wrong_worker.stdout)
        self.assertIn(f"must bind local storage at {workload_root} on {worker}", wrong_worker.stderr)
        wrong_root = subprocess.run(preflight, env=dict(destination_env, BOG84_WORKLOAD_ROOT="/srv/bog-84-workload"),
                                    capture_output=True, text=True, timeout=5)
        self.assertEqual(wrong_root.returncode, 2, wrong_root.stdout)
        self.assertIn(f"must bind local storage at /srv/bog-84-workload on {worker}", wrong_root.stderr)
        unchecked = subprocess.run(preflight, env=dict(destination_env, BOG84_RETRY_WORKER_SSH=""),
                                   capture_output=True, text=True, timeout=5)
        self.assertEqual((unchecked.returncode, unchecked.stdout), (2, ""))
        self.assertIn("verify O1/J3 ext4 scratch as UID 65532", unchecked.stderr)
        requested_pod = json.loads(pod_request.read_text())
        self.assertEqual(requested_pod["spec"]["containers"][0]["volumeMounts"],
                         target_container["volumeMounts"])
        self.assertEqual(requested_pod["metadata"]["ownerReferences"][0]["uid"], "admitted-job-uid")
        self.check_bog84_workload_setup((("400000", 4),), selected_ids=[journeys.BOG84_INTAKE],
                                       job_env=target_inputs)

        # A retained run can carry a stale workspace override. Submit only
        # after checking the replacement scratch directory on the worker.
        verification["image"] = container["image"]
        params["bog84_workdir"] = "/tmp/stale-overlay"
        rejected = f"Bog {params['commit']} rejected in journeys (suites=1): "
        for diagnostic in (rejected + "bog/8.4/O1/J3: expected intake floor; observed lower throughput",
                           rejected + "bog/8.4/O1/J3: expected intake floor; observed lower throughput"
                           "; 1 journey(s) could not run: bog/8.4/O1/J2\n"):
            verification["attempts"] = [{"outcome": "Rejected", "diagnostic": diagnostic}]
            workflow_file.write_text(json.dumps(workflow))
            rejection = subprocess.run(recovered_command, env=workflow_env,
                                       capture_output=True, text=True, timeout=5)
            self.assertEqual((rejection.returncode, rejection.stdout), (2, ""))

        code, summary = journeys.summarize([
            {"name": "bog/8.4/O1/J1", "status": "rejected", "diagnostic": "allocation " * 38},
            {"name": "bog/8.4/O1/J2", "status": "rejected", "diagnostic": "recovery " * 44},
            {"name": journeys.BOG84_INTAKE, "status": "infra_error", "diagnostic": "workspace is overlay"},
        ])
        self.assertEqual(code, 1)
        self.assertIn("bog/8.4/O1/J2: recovery", summary)
        diagnostic = rejected + summary
        self.assertGreater(len(diagnostic), 600)
        verification["attempts"] = [{"outcome": "Rejected", "diagnostic": diagnostic[:600]}]
        workflow_file.write_text(json.dumps(workflow))
        recovered = subprocess.run(recovered_command, env=workflow_env, check=True,
                                   capture_output=True, text=True, timeout=5)
        [recovered_verify] = json.loads(recovered.stdout)["spec"]["template"]["spec"]["containers"]
        retry_env = {item["name"]: item["value"] for item in recovered_verify["env"]}
        self.assertEqual(retry_env["SLIPWAY_PARAM_JOURNEYS"], params["journeys"])
        self.check_bog84_workload_setup((("400000", 4),), selected_ids=[journeys.BOG84_INTAKE], job_env=retry_env)

        verification["attempts"] = [{
            "outcome": "Rejected",
            "diagnostic": rejected + "bog/8.4/O1/J1: expected at least 25% of baseline local allocation"
            "; 1 journey(s) could not run: bog/8.4/O1/J3\n",
        }]
        workflow_file.write_text(json.dumps(workflow))
        ssh = base / "ssh"
        ssh.write_text(dedent("""\
            #!/bin/sh
            for arg do
                previous=${last:-}
                last=$arg
            done
            [ "$previous" = ops@benchmark-worker ] || exit 91
            case "$last" in
                *"'BOG84_WORKLOAD_NODE=bog-linux-01'"*"'BOG84_O2_NODE=bog-linux-01'"*"'BOG84_WORKLOAD_ROOT=/mnt/ext4/bog-workload'"*"'--check-scratch'")
                    if [ -n "${REPAIRED_SCRATCH:-}" ] && [ ! -e "$REPAIRED_SCRATCH" ]; then
                        echo 'UID 65532 cannot create private scratch' >&2
                        exit 2
                    fi ;;
                *"'BOG84_WORKLOAD_NODE=bog-linux-01'"*"'BOG84_WORKLOAD_ROOT=/mnt/ext4/bog-workload'"*"'--scratch-only'")
                    if [ -n "${REPAIRED_SCRATCH:-}" ]; then
                        test -s "$POD_REQUEST" && test ! -e "$SUBMITTED_FILE" || exit 94
                        test ! -e "$STORAGE_ADMISSION" && test ! -e "$STORAGE_APPLIED" || exit 95
                        test "${WORKER_FILESYSTEM:-ext4}" != ext4 || touch "$REPAIRED_SCRATCH"
                    else
                        test -s "$STORAGE_ADMISSION" && test ! -e "$STORAGE_APPLIED" || exit 94
                    fi ;;
                *) exit 92 ;;
            esac
            grep -q 'UID 65532 cannot create private scratch' || exit 93
            [ "${WORKER_FILESYSTEM:-ext4}" = ext4 ] || {
                echo 'worker scratch is on overlay and requires ext4' >&2
                exit 2
            }
            """))
        ssh.chmod(0o755)
        worker_env = dict(destination_env, BOG84_RETRY_WORKER_SSH="ops@benchmark-worker")
        overlay = subprocess.run(preflight, env=dict(worker_env, WORKER_FILESYSTEM="overlay"),
                                 capture_output=True, text=True, timeout=5)
        self.assertEqual((overlay.returncode, overlay.stdout), (2, ""))
        self.assertIn("worker scratch is on overlay", overlay.stderr)
        checked = subprocess.run(preflight, env=worker_env, check=True,
                                 capture_output=True, text=True, timeout=5)
        self.assertIn("O1 retry admission", checked.stdout)
        provision = [str(check), "--provision-o1", "benchmarks"]
        storage_admission = base / "storage-admission.json"
        storage_applied = base / "storage-applied.json"
        provision_env = dict(destination_env, BOG84_RETRY_WORKER_SSH="ops@benchmark-worker",
                             STORAGE_ADMISSION=str(storage_admission), STORAGE_APPLIED=str(storage_applied))
        for blocked, diagnostic in (
            (dict(NO_QUALIFIED_NODE="1"), "Ready, schedulable worker"),
            (dict(EXISTING_PV='{"spec":{"claimRef":{"namespace":"other"}}}'), "is not reserved"),
            (dict(WORKER_FILESYSTEM="overlay"), "worker scratch is on overlay"),
        ):
            failure = subprocess.run(provision, env=dict(provision_env, **blocked),
                                     capture_output=True, text=True, timeout=5)
            self.assertEqual(failure.returncode, 2, failure.stdout + failure.stderr)
            self.assertIn(diagnostic, failure.stderr)
            self.assertFalse(storage_applied.exists())
        subprocess.run(provision, env=provision_env, check=True, capture_output=True, text=True, timeout=5)
        self.assertEqual(json.loads(storage_applied.read_text()), json.loads(storage.stdout))
        self.assertEqual(storage_applied.read_text(), storage_admission.read_text())
        submitted_file = base / "o1-submitted.json"
        submit = [str(check), "--retry-o1-run", "kagent", "expired", "o1", "benchmarks"]
        submit_env = dict(provision_env, WORKFLOW_RUN=str(workflow_file), SUBMITTED_FILE=str(submitted_file),
                          KUBECONFIG="source-config", BOG84_RETRY_KUBECONFIG="destination-config")
        missing_probe = subprocess.run(submit, env=dict(submit_env, BOG84_RETRY_WORKER_SSH=""),
                                       capture_output=True, text=True, timeout=5)
        self.assertEqual((missing_probe.returncode, missing_probe.stdout), (2, ""))
        self.assertIn("verify O1/J3 ext4 scratch", missing_probe.stderr)
        storage_applied.unlink()
        storage_admission.unlink()
        lookup_error = subprocess.run(submit, env=dict(submit_env, CLAIM_LOOKUP_ERROR="1"),
                                      capture_output=True, text=True, timeout=5)
        self.assertEqual(lookup_error.returncode, 2, lookup_error.stdout + lookup_error.stderr)
        self.assertFalse(storage_admission.exists())
        self.assertFalse(submitted_file.exists())
        overlay = subprocess.run(submit, env=dict(submit_env, WORKER_FILESYSTEM="overlay"),
                                 capture_output=True, text=True, timeout=5)
        self.assertEqual((overlay.returncode, overlay.stdout), (2, ""))
        self.assertIn("worker scratch is on overlay and requires ext4", overlay.stderr)
        self.assertFalse(submitted_file.exists())
        bootstrap_env = dict(submit_env, BOOTSTRAP_CLAIM="1")
        unqualified = subprocess.run(submit, env=dict(bootstrap_env, NO_QUALIFIED_NODE="1"),
                                     capture_output=True, text=True, timeout=5)
        self.assertEqual(unqualified.returncode, 2, unqualified.stdout + unqualified.stderr)
        self.assertFalse(storage_applied.exists())
        self.assertFalse(submitted_file.exists())
        overlay = subprocess.run(submit, env=dict(bootstrap_env, WORKER_FILESYSTEM="overlay"),
                                 capture_output=True, text=True, timeout=5)
        self.assertEqual(overlay.returncode, 2, overlay.stdout + overlay.stderr)
        self.assertIn("worker scratch is on overlay and requires ext4", overlay.stderr)
        self.assertFalse(storage_applied.exists())
        self.assertFalse(submitted_file.exists())
        storage_admission.unlink()
        submitted = subprocess.run(submit, env=bootstrap_env, check=True, capture_output=True, text=True, timeout=5)
        self.assertEqual(submitted.stdout, "job.batch/bog84-o1-retry-test\n")
        self.assertEqual(json.loads(storage_applied.read_text()), json.loads(storage.stdout))
        [submitted_verify] = json.loads(submitted_file.read_text())["spec"]["template"]["spec"]["containers"]
        self.assertEqual(submitted_verify["image"], mirror)
        submitted_env = {item["name"]: item["value"] for item in submitted_verify["env"]}
        self.assertEqual(submitted_env, target_inputs)
        self.check_bog84_workload_setup((("400000", 4),), selected_ids=[journeys.BOG84_INTAKE],
                                       job_env=submitted_env)

        # Recover a static claim left Pending when provisioning stopped before
        # creating its PV. Preserve the claim and launch from the same retry inputs.
        storage_admission.unlink()
        storage_applied.unlink()
        submitted_file.unlink()
        pending_claim = dict(destination_claim, status={"phase": "Pending"})
        unrelated_claim = dict(pending_claim, spec=dict(pending_claim["spec"], volumeName="other"))
        blocked = subprocess.run(submit, env=dict(submit_env, PENDING_CLAIM=json.dumps(unrelated_claim)),
                                 capture_output=True, text=True, timeout=5)
        self.assertEqual(blocked.returncode, 2, blocked.stdout + blocked.stderr)
        self.assertIn("does not match the static workload claim", blocked.stderr)
        self.assertFalse(storage_admission.exists())
        self.assertFalse(submitted_file.exists())
        submitted = subprocess.run(submit, env=dict(submit_env, PENDING_CLAIM=json.dumps(pending_claim)),
                                   check=True, capture_output=True, text=True, timeout=5)
        self.assertEqual(submitted.stdout, "job.batch/bog84-o1-retry-test\n")
        self.assertEqual(json.loads(storage_applied.read_text())["items"], json.loads(storage.stdout)["items"][:1])
        self.assertEqual(storage_applied.read_text(), storage_admission.read_text())
        [submitted_verify] = json.loads(submitted_file.read_text())["spec"]["template"]["spec"]["containers"]
        submitted_env = {item["name"]: item["value"] for item in submitted_verify["env"]}
        self.assertEqual(submitted_env, target_inputs)
        self.check_bog84_workload_setup((("400000", 4),), selected_ids=[journeys.BOG84_INTAKE],
                                       job_env=submitted_env)

        # Retry the live Job even if its old workspace cannot exist at the destination.
        container["env"].append({"name": "KSLIP_PARAM_BOG84_WORKDIR", "value": "/tmp/stale-overlay"})
        manifest.write_text(json.dumps(failed_job))
        submitted_file.unlink()
        submit_job = [str(check), "--retry-o1-job", "kagent", "local-intake", "benchmarks"]
        overlay = subprocess.run(submit_job, env=dict(submit_env, WORKER_FILESYSTEM="overlay"),
                                 capture_output=True, text=True, timeout=5)
        self.assertEqual(overlay.returncode, 2, overlay.stdout + overlay.stderr)
        self.assertIn("worker scratch is on overlay and requires ext4", overlay.stderr)
        self.assertFalse(submitted_file.exists())
        storage_admission.unlink()
        storage_applied.unlink()
        pod_request.unlink()
        repaired_scratch = base / "scratch-repaired"
        repair_env = dict(submit_env, REPAIRED_SCRATCH=str(repaired_scratch))
        blocked = subprocess.run(preflight, env=repair_env, capture_output=True, text=True, timeout=5)
        self.assertEqual(blocked.returncode, 2, blocked.stdout + blocked.stderr)
        self.assertIn("UID 65532 cannot create private scratch", blocked.stderr)
        self.assertFalse(repaired_scratch.exists())
        blocked = subprocess.run(submit_job, env=dict(repair_env, BOG84_WORKLOAD_ROOT="/other/workload"),
                                 capture_output=True, text=True, timeout=5)
        self.assertEqual(blocked.returncode, 2, blocked.stdout + blocked.stderr)
        self.assertIn("must bind local storage", blocked.stderr)
        self.assertFalse(repaired_scratch.exists())
        self.assertFalse(submitted_file.exists())
        pod_request.unlink()
        submitted = subprocess.run(submit_job, env=repair_env, check=True,
                                   capture_output=True, text=True, timeout=5)
        self.assertTrue(repaired_scratch.exists())
        self.assertFalse(storage_applied.exists())
        self.assertEqual(submitted.stdout, "job.batch/bog84-o1-retry-test\n")
        [submitted_verify] = json.loads(submitted_file.read_text())["spec"]["template"]["spec"]["containers"]
        self.assertEqual(submitted_verify["image"], mirror)
        submitted_env = {item["name"]: item["value"] for item in submitted_verify["env"]}
        self.assertEqual(submitted_env, target_inputs)
        self.check_bog84_workload_setup((("400000", 4),), selected_ids=[journeys.BOG84_INTAKE],
                                       job_env=submitted_env)

        # Runtime checks must use the admitted Pod on the qualified node, even when
        # its Kubernetes node name differs from the hostname label.
        live_pods = base / "live-pods.json"
        runtime_probe = base / "runtime-probe"
        runtime = [str(check), "--runtime-o1", "benchmarks", "bog84-o1-retry-test"]
        runtime_env = dict(destination_env, LIVE_PODS=str(live_pods), RUNTIME_PROBE=str(runtime_probe))
        live_spec = dict(target_pod, nodeName="wrong-node")
        live = {
            "kind": "Pod",
            "metadata": {"name": "live-intake", "ownerReferences": [
                {"uid": "admitted-job-uid", "controller": True}]},
            "spec": live_spec,
            "status": {"qosClass": "Guaranteed", "containerStatuses": [
                {"name": "verify", "state": {"running": {}}}]},
        }
        live_pods.write_text(json.dumps({"items": [live]}))
        misplaced = subprocess.run(runtime, env=runtime_env, capture_output=True, text=True, timeout=5)
        self.assertEqual(misplaced.returncode, 2, misplaced.stdout + misplaced.stderr)
        self.assertIn("Running verifier Pod must preserve", misplaced.stderr)
        self.assertFalse(runtime_probe.exists())
        live_spec["nodeName"] = "qualified-node"
        live_verify = dict(target_container, volumeMounts=[])
        live_spec["containers"] = [live_verify]
        live_pods.write_text(json.dumps({"items": [live]}))
        unmounted = subprocess.run(runtime, env=runtime_env, capture_output=True, text=True, timeout=5)
        self.assertEqual(unmounted.returncode, 2, unmounted.stdout + unmounted.stderr)
        self.assertIn("Running verifier Pod must preserve", unmounted.stderr)
        self.assertFalse(runtime_probe.exists())

        live_spec["containers"] = [target_container]
        live_pods.write_text(json.dumps({"items": [live]}))
        running = subprocess.run(runtime, env=runtime_env, check=True, capture_output=True, text=True, timeout=5)
        self.assertIn("Verified effective CPU qualification, workspace and required tools", running.stdout)
        self.assertIn("with bog84_intake_workspace() as work:", runtime_probe.read_text())
        self.assertIn('fixture = FIXTURES /', runtime_probe.read_text())
        for admission, name, value in (
            (stage, name, value)
            for stage in ("Job", "Pod")
            for name, value in (("KSLIP_PARAM_COMMIT", "2" * 40),
                                ("SLIPWAY_PARAM_COMMIT", "2" * 40),
                                ("TMPDIR", "/tmp"),
                                ("KSLIP_PARAM_BOG84_WORKDIR", "/bog-workload/other"),
                                ("SLIPWAY_PARAM_BOG84_WORKDIR", "/bog-workload/other"))
        ):
            with self.subTest(admission=admission, name=name):
                admitted = json.loads(portable.stdout)
                spec = admitted["spec"]["template"]["spec"]
                [verify] = spec["containers"]
                for item in verify["env"]:
                    if item["name"] == name:
                        item["value"] = value
                admitted_file.write_text(json.dumps(admitted if admission == "Job" else target))
                admitted_pod.write_text(json.dumps({"kind": "Pod", "spec": spec}))
                blocked = subprocess.run(preflight, env=destination_env,
                                         capture_output=True, text=True, timeout=5)
                self.assertEqual((blocked.returncode, blocked.stdout), (2, ""))
                self.assertIn(f"O1 retry {admission} admission must preserve", blocked.stderr)
        for admission in ("Job", "Pod"):
            for regression in ("missing", "readonly", "workspace-parameter-removed", "source-node-binding"):
                with self.subTest(admission=admission, regression=regression):
                    admitted = json.loads(portable.stdout)
                    spec = admitted["spec"]["template"]["spec"]
                    [verify] = spec["containers"]
                    if regression == "missing":
                        del verify["volumeMounts"]
                    elif regression == "readonly":
                        verify["volumeMounts"][0]["readOnly"] = True
                    elif regression == "source-node-binding":
                        spec["nodeName"] = "source-worker"
                    else:
                        verify["env"] = [item for item in verify["env"]
                                         if not item["name"].endswith("_PARAM_BOG84_WORKDIR")]
                    if admission == "Job":
                        admitted_file.write_text(json.dumps(admitted))
                    else:
                        admitted_file.write_text(json.dumps(target))
                        admitted_pod.write_text(json.dumps({"kind": "Pod", "spec": spec}))
                    blocked = subprocess.run(preflight, env=destination_env,
                                             capture_output=True, text=True, timeout=5)
                    self.assertEqual((blocked.returncode, blocked.stdout), (2, ""))
                    if admission == "Pod":
                        diagnostic = "O1 retry Pod admission must preserve writable /bog-workload"
                    elif regression == "workspace-parameter-removed":
                        diagnostic = "O1 retry Job admission must preserve"
                    else:
                        diagnostic = "lacks Bog 8.4 benchmark provisioning"
                    self.assertIn(diagnostic, blocked.stderr)

        # Replace stale mount flags and temp configuration when rebuilding a Job.
        [target_mount] = target_container["volumeMounts"]
        target_mount.pop("subPath")
        target_mount.update(subPathExpr="$(OLD_SCRATCH)", readOnly=True)
        target_pod["volumes"][0]["persistentVolumeClaim"]["readOnly"] = True
        tmpdir = next(entry for entry in target_container["env"] if entry["name"] == "TMPDIR")
        tmpdir.pop("value")
        tmpdir["valueFrom"] = {"fieldRef": {"fieldPath": "metadata.name"}}
        admitted_file.write_text(json.dumps(target))
        repaired = subprocess.run([str(check), "--prepare-o1", str(admitted_file)],
                                  check=True, capture_output=True, text=True, timeout=5)
        repaired_pod = json.loads(repaired.stdout)["spec"]["template"]["spec"]
        self.assertEqual(repaired_pod["volumes"], pod["volumes"])
        self.assertEqual(repaired_pod["containers"][0]["volumeMounts"], verify_container["volumeMounts"])
        repaired_tmpdir = next(entry for entry in repaired_pod["containers"][0]["env"] if entry["name"] == "TMPDIR")
        self.assertEqual(repaired_tmpdir, {"name": "TMPDIR", "value": "/bog-workload"})
        for image in (mirror[:-1] + "b", "registry.example/bog-verifier:latest"):
            with self.subTest(image=image):
                invalid = subprocess.run(portable_command,
                                         env=dict(target_env, BOG84_RETRY_IMAGE=image),
                                         capture_output=True, text=True, timeout=5)
                self.assertEqual((invalid.returncode, invalid.stdout), (2, ""))
                self.assertIn("mirror of the original verifier image digest", invalid.stderr)

        for workdir in ("/tmp", "/bog-workload-old", "/bog-workload", "/bog-workload/stale"):
            with self.subTest(workdir=workdir):
                container["env"] = [*inputs,
                                    {"name": "SLIPWAY_PARAM_BOG84_WORKDIR", "value": "/tmp/obsolete"},
                                    {"name": "KSLIP_PARAM_BOG84_WORKDIR", "value": workdir}]
                manifest.write_text(json.dumps(failed_job))
                override = subprocess.run([str(check), "--prepare-o1", str(manifest)],
                                          capture_output=True, text=True, timeout=5)
                self.assertEqual(override.returncode, 0, override.stderr)
                entries = json.loads(override.stdout)["spec"]["template"]["spec"]["containers"][0]["env"]
                env = {item["name"]: item["value"] for item in entries}
                self.assertEqual(env["SLIPWAY_PARAM_BOG84_WORKDIR"], "/bog-workload")
                self.assertEqual(env["KSLIP_PARAM_BOG84_WORKDIR"], "/bog-workload")
                if workdir == "/tmp":
                    self.check_bog84_workload_setup((("400000", 5),), selected_ids=[journeys.BOG84_INTAKE],
                                                   job_env=env)

        container["env"] = [*inputs, {"name": "KSLIP_PARAM_BOG84_HOST", "value": "gcp-us-central1"}]
        manifest.write_text(json.dumps(failed_job))
        cloud = subprocess.run([str(check), "--prepare-o1", "kagent", "local-intake"], env=kube_env,
                               capture_output=True, text=True, timeout=5)
        self.assertEqual(cloud.returncode, 2, cloud.stdout + cloud.stderr)
        self.assertEqual(cloud.stdout, "")

    @unittest.skipUnless(shutil.which("kubectl") and shutil.which("jq"), "requires kubectl and jq")
    def test_bog84_o4_standalone_retry_launches_both_frozen_entry_points(self):
        ids = ["bog/8.4/O4/J1", "bog/8.4/O4/J2"]
        inputs = {"KSLIP_PARAM_MODE": "journeys", "KSLIP_PARAM_JOURNEYS": ",".join(ids),
                  "KSLIP_PARAM_COMMIT": "1" * 40, "KSLIP_PARAM_BRANCH": "main",
                  "KSLIP_PARAM_REPOSITORY": "http://bog-git.kagent.svc.cluster.local/bog.git",
                  "KSLIP_REPOSITORY": "http://bog-git.kagent.svc.cluster.local/leased-bog.git",
                  "KSLIP_CANDIDATE_BRANCH": "slipway/pinned",
                  "KSLIP_CANDIDATE_COMMIT": "2" * 40,
                  "KSLIP_PARAM_BOG84_CLICKHOUSE": "",
                  # The factory entrypoint overwrites even a nonempty Slipway alias.
                  "SLIPWAY_PARAM_MODE": "smoke",
                  "SLIPWAY_PARAM_JOURNEYS": ids[0],
                  "SLIPWAY_PARAM_BOG84_CLICKHOUSE": "/obsolete/clickhouse"}
        original_resources = {"requests": {"cpu": "100m", "memory": "64Mi"},
                              "limits": {"cpu": "1", "memory": "1Gi"}}
        verify_container = {"name": "verify", "image": "example.invalid/pinned-verifier@sha256:" + "a" * 64,
                            "imagePullPolicy": "Never",
                            "env": [{"name": name, "value": value} for name, value in inputs.items()],
                            "resources": original_resources}
        init = {"name": "source-fetch", "image": "example.invalid/source-fetch", "resources": original_resources}
        job = {
            "apiVersion": "batch/v1", "kind": "Job",
            "metadata": {"name": "o4-old", "namespace": "kagent", "uid": "old-job",
                         "ownerReferences": [{"uid": "old-workflow"}]},
            "spec": {"selector": {"matchLabels": {"controller-uid": "old-job"}},
                     "template": {"spec": {"restartPolicy": "Never", "nodeName": "old-worker",
                                           "containers": [verify_container],
                                           "initContainers": [init]}}},
        }
        source = Path(self.tmp.name) / "failed-o4.json"
        source.write_text(json.dumps(job))
        checker = str(ROOT / "infrastructure/check_bog84_o4_job.sh")
        unpatched = subprocess.run([checker, "--manifest", str(source)], capture_output=True, text=True, timeout=5)
        self.assertEqual(unpatched.returncode, 2, unpatched.stdout + unpatched.stderr)
        self.assertIn("cpuRequest=100m cpuLimit=1", unpatched.stderr)
        command = [checker, "--prepare-o4", str(source)]
        proc = subprocess.run(command, check=True, capture_output=True, text=True, timeout=5)
        retry = json.loads(proc.stdout)
        kubectl = source.parent / "kubectl"
        kubectl.write_text(dedent("""\
            #!/bin/sh
            case "$1" in
                --context=source-context)
                    [ "${KUBECONFIG:-}" = source-config ] || exit 94
                    shift
                    case "$*" in *" -n kagent get workflowrun "*) ;; *) exit 94 ;; esac
                    ;;
                --context=benchmark-context)
                    [ "${KUBECONFIG:-}" = shared-config ] || exit 94
                    shift
                    case "$*" in *" -n kagent "*) exit 94 ;; esac
                    KUBECONFIG=destination-config
                    ;;
                --context=*) exit 94 ;;
                *)
                    if [ "${KUBECONFIG:-}" = shared-config ]; then
                        case "$*" in
                            *" -n kagent get workflowrun "*|"patch --local "*) ;;
                            *) exit 94 ;;
                        esac
                    fi
                    ;;
            esac
            case "$*" in
                "--request-timeout=5s -n kagent get job -o json -- o4-old")
                    [ "${KUBECONFIG:-}" != destination-config ] || exit 97
                    cat "$FAILED_JOB"
                    ;;
                "--request-timeout=5s -n kagent get job -o json -- unavailable") exit 1 ;;
                "--request-timeout=5s -n kagent get workflowrun -o json -- o4-expired")
                    [ "${KUBECONFIG:-}" != destination-config ] || exit 97
                    cat "$WORKFLOW_RUN"
                    ;;
                *" get nodes "*)
                    case " $* " in *" kubernetes.io/hostname=benchmark-worker "*) ;; *) exit 95 ;; esac
                    printf '%s' '{"items":[{"metadata":{"name":"workload-node"},"status":{"conditions":[{"type":"Ready","status":"True"}],"allocatable":{"cpu":"4"}}}]}' ;;
                *" -n benchmarks get pvc "*--ignore-not-found*)
                    [ "${KUBECONFIG:-}" = destination-config ] || exit 96
                    if [ -n "${INITIAL_CLAIM_STATE:-}" ] && [ ! -e "$STORAGE_APPLIED" ]; then
                        printf '%s' "${PENDING_CLAIM:-}"
                    else
                        printf '%s' '{"status":{"phase":"Bound"},"spec":{"volumeName":"workload"}}'
                    fi
                    ;;
                *" -n benchmarks get pvc "*)
                    [ -z "${INITIAL_CLAIM_STATE:-}" ] || test -s "$STORAGE_APPLIED" || exit 95
                    printf '%s' '{"status":{"phase":"Bound"},"spec":{"volumeName":"workload"}}'
                    ;;
                *" get pv bog-84-workload --ignore-not-found "*) ;;
                *" get pv "*) printf '%s' "$WORKLOAD_PV" ;;
                *" apply --dry-run=server -f -") cat > "$STORAGE_ADMISSION" ;;
                *" apply -f -") cat > "$STORAGE_APPLIED" ;;
                *" wait "*" pvc/bog-84-workload") test -s "$STORAGE_APPLIED" ;;
                *" -n benchmarks get job o4-retry-test "*) cat "$ADMITTED_JOB" ;;
                *" -n benchmarks get pods "*) cat "$RUNNING_PODS" ;;
                *" -n benchmarks exec running-o4 "*) printf '%s\\n' 'reached runtime probe' ;;
                *" -n benchmarks create --dry-run=server -f - -o json")
                    cat > "$POD_REQUEST"
                    cat "$ADMITTED_POD"
                    ;;
                *" -n benchmarks create --dry-run=server -f "*" -o json")
                    cmp -s "$7" "$RETRY_FILE" || exit 98
                    cat "$ADMITTED_JOB"
                    ;;
                "--request-timeout=10s -n benchmarks create -f "*" -o name")
                    [ "${KUBECONFIG:-}" = destination-config ] && cmp -s "$6" "$RETRY_FILE" || exit 96
                    cp "$6" "$SUBMITTED_FILE"
                    printf '%s\\n' 'job.batch/recovered-o4'
                    ;;
                "patch --local "*) exec "$REAL_KUBECTL" "$@" ;;
                *) exit 99 ;;
            esac
            """))
        kubectl.chmod(0o755)
        kube_env = dict(os.environ, PATH=f"{source.parent}{os.pathsep}{os.environ['PATH']}",
                        FAILED_JOB=str(source), REAL_KUBECTL=shutil.which("kubectl"))
        live_command = [checker, "--prepare-o4", "kagent"]
        live = subprocess.run([*live_command, "o4-old"], env=kube_env, check=True,
                              capture_output=True, text=True, timeout=5)
        self.assertEqual(json.loads(live.stdout), retry)
        missing = subprocess.run([*live_command, "unavailable"], env=kube_env,
                                 capture_output=True, text=True, timeout=5)
        self.assertEqual((missing.returncode, missing.stdout), (2, ""))
        self.assertEqual(retry["metadata"], {"generateName": "bog84-o4-retry-", "namespace": "kagent", "labels": {}})
        self.assertNotIn("selector", retry["spec"])
        pod = json.loads(live.stdout)["spec"]["template"]["spec"]
        self.assertNotIn("nodeName", pod)
        [container] = pod["containers"]
        self.assertEqual(container["image"], verify_container["image"])
        self.assertEqual(container["resources"], {key: {"cpu": "4", "memory": "1Gi"} for key in ("requests", "limits")})
        self.assertEqual(pod["initContainers"], [dict(init, resources={
            "requests": init["resources"]["limits"], "limits": init["resources"]["limits"],
        })])
        env = {item["name"]: item["value"] for item in container["env"]}
        def standalone_env(values):
            return dict(values, **{"SLIPWAY_" + name.removeprefix("KSLIP_"): value
                                   for name, value in values.items() if name.startswith("KSLIP_")})

        self.assertEqual(env, standalone_env(dict(inputs, BOG84_O4_WORKLOAD="/bog-workload",
                                                  TMPDIR="/bog-workload",
                                                  KSLIP_PARAM_BOG84_WORKDIR="/bog-workload",
                                                  KSLIP_PARAM_BOG84_CLICKHOUSE="/bog-tools/clickhouse",
                                                  KSLIP_PARAM_ARTIFACT_DIR="/bog-workload")))
        old_limit = int(original_resources["limits"]["cpu"])
        retry_limit = int(container["resources"]["limits"]["cpu"])
        self.check_bog84_workload_setup(
            ((str(old_limit * 100000), retry_limit), (str(retry_limit * 100000), retry_limit)),
            selected_ids=ids, job_env=env,
        )

        # The destination needs both the original verifier bytes and access to
        # the pinned source even when each was local to the source cluster.
        repository = "https://git.example/bog.git"
        mirror = "benchmarks.example/verifier@sha256:" + "a" * 64
        portable_env = dict(kube_env, BOG84_RETRY_NAMESPACE="benchmarks",
                            BOG84_RETRY_REPOSITORY=repository, BOG84_RETRY_IMAGE=mirror,
                            BOG84_WORKLOAD_NODE="benchmark-worker", BOG84_WORKLOAD_ROOT="/data/bog-84")
        portable = subprocess.run([*live_command, "o4-old"], env=portable_env, check=True,
                                  capture_output=True, text=True, timeout=5)
        original_job = source.read_text()
        retry = json.loads(portable.stdout)
        self.assertEqual(retry["metadata"]["namespace"], "benchmarks")
        [container] = retry["spec"]["template"]["spec"]["containers"]
        self.assertEqual(container["image"], mirror)
        self.assertEqual(container["imagePullPolicy"], "IfNotPresent")
        portable_inputs = {item["name"]: item["value"] for item in container["env"]}
        self.assertEqual(portable_inputs, standalone_env(dict(
            inputs, KSLIP_PARAM_REPOSITORY=repository,
            KSLIP_REPOSITORY=repository,
            BOG84_O4_WORKLOAD="/bog-workload", TMPDIR="/bog-workload",
            KSLIP_PARAM_BOG84_CLICKHOUSE="/bog-tools/clickhouse", KSLIP_PARAM_BOG84_WORKDIR="/bog-workload",
            KSLIP_PARAM_ARTIFACT_DIR="/bog-workload",
        )))
        retry_file = source.parent / "o4-retry.json"
        admitted_job = source.parent / "admitted-job.json"
        admitted_pod = source.parent / "admitted-pod.json"
        pod_request = source.parent / "pod-request.json"
        retry_file.write_text(portable.stdout)
        retry["metadata"].update(name="o4-retry-test", uid="admitted-o4-uid")
        admitted_job.write_text(json.dumps(retry))
        destination_volume = self.bog84_local_volume()
        destination_volume["spec"]["claimRef"]["namespace"] = "benchmarks"
        destination_volume["spec"]["local"]["path"] = "/data/bog-84"
        affinity = destination_volume["spec"]["nodeAffinity"]["required"]
        affinity["nodeSelectorTerms"][0]["matchExpressions"][0]["values"] = ["benchmark-worker"]
        preflight = [checker, "--preflight-o4", "benchmarks", str(retry_file)]
        destination_env = dict(portable_env, WORKLOAD_PV=json.dumps(destination_volume),
                               RETRY_FILE=str(retry_file), ADMITTED_JOB=str(admitted_job),
                               ADMITTED_POD=str(admitted_pod), POD_REQUEST=str(pod_request))
        pod_spec = retry["spec"]["template"]["spec"]
        self.assertEqual(pod_spec["nodeSelector"]["kubernetes.io/hostname"], "benchmark-worker")
        admitted_pod.write_text(json.dumps({"kind": "Pod", "spec": pod_spec}))
        ssh = source.parent / "ssh"
        ssh.write_text(dedent("""\
            #!/bin/sh
            for arg do
                previous=${last:-}
                last=$arg
            done
            [ "$previous" = ops@benchmark-worker ] || exit 91
            case "$last" in
                *"'BOG84_WORKLOAD_NODE=bog-linux-01'"*"'BOG84_O2_NODE=bog-linux-01'"*"'BOG84_WORKLOAD_ROOT=/data/bog-84'"*) ;;
                *) exit 92 ;;
            esac
            grep -q 'UID 65532 cannot create private scratch' || exit 93
            [ "${WORKER_FILESYSTEM:-ext4}" = ext4 ] || {
                echo '/data/bog-84/scratch is on overlay and requires ext4' >&2
                exit 2
            }
            case "$last" in
                *"'--scratch-only'")
                    if [ -n "${INITIAL_CLAIM_STATE:-}" ]; then
                        test -s "$STORAGE_ADMISSION" && test ! -e "$STORAGE_APPLIED" || exit 94
                    elif [ -n "${REPAIRED_SCRATCH:-}" ]; then
                        test -s "$POD_REQUEST" && test ! -e "$SUBMITTED_FILE" || exit 95
                        touch "$REPAIRED_SCRATCH"
                    fi ;;
                *"'--check-scratch'") test -z "${REPAIRED_SCRATCH:-}" || test -e "$REPAIRED_SCRATCH" ;;
                *"'/opt/benchmark tools/clickhouse'")
                    test -s "$POD_REQUEST" && test ! -e "$SUBMITTED_FILE" || exit 95
                    [ "${SOURCE_VERSION_OK:-yes}" = yes ] || exit 2
                    touch "$INSTALLED_CLICKHOUSE" ;;
                *"'--check-o4'")
                    [ "${CLICKHOUSE_OK:-yes}" = yes ] ||
                        { [ -n "${INSTALLED_CLICKHOUSE:-}" ] && test -e "$INSTALLED_CLICKHOUSE"; } || exit 2
                    echo 'worker scratch and comparator verified' ;;
                *) exit 92 ;;
            esac
            """))
        ssh.chmod(0o755)
        for worker_env, diagnostic in (
            ({"BOG84_RETRY_WORKER_SSH": ""}, "verify O4 ext4 scratch as UID 65532"),
            ({"BOG84_RETRY_WORKER_SSH": "ops@benchmark-worker", "WORKER_FILESYSTEM": "overlay"},
             "scratch is on overlay and requires ext4"),
        ):
            with self.subTest(worker_env=worker_env):
                blocked = subprocess.run(preflight, env=dict(destination_env, **worker_env),
                                         capture_output=True, text=True, timeout=5)
                self.assertEqual((blocked.returncode, blocked.stdout), (2, ""))
                self.assertIn(diagnostic, blocked.stderr)
        destination_env["BOG84_RETRY_WORKER_SSH"] = "ops@benchmark-worker"
        checked = subprocess.run(preflight, env=destination_env, check=True,
                                 capture_output=True, text=True, timeout=5)
        self.assertIn("O4 retry admission", checked.stdout)
        self.assertIn("worker scratch and comparator verified", checked.stdout)
        requested_pod = json.loads(pod_request.read_text())
        self.assertEqual(requested_pod["spec"], pod_spec)
        self.assertEqual(requested_pod["metadata"]["ownerReferences"][0]["uid"], "admitted-o4-uid")
        admitted = json.loads(admitted_pod.read_text())["spec"]["containers"][0]
        env = {item["name"]: item["value"] for item in admitted["env"]}
        self.check_bog84_workload_setup((("400000", 4),), selected_ids=ids, job_env=env)

        storage = subprocess.run([checker, "--storage-o4", "benchmarks"], env=destination_env,
                                 check=True, capture_output=True, text=True, timeout=5)
        volume, claim = json.loads(storage.stdout)["items"]
        self.assertEqual(volume["spec"]["claimRef"], {"namespace": "benchmarks", "name": "bog-84-workload"})
        self.assertEqual(volume["spec"]["local"], {"path": "/data/bog-84"})
        self.assertEqual(volume["spec"]["nodeAffinity"], destination_volume["spec"]["nodeAffinity"])
        self.assertEqual(claim["metadata"]["namespace"], "benchmarks")
        self.assertEqual(claim["spec"]["volumeName"], volume["metadata"]["name"])

        running_pods = source.parent / "running-pods.json"
        runtime_env = dict(destination_env, RUNNING_PODS=str(running_pods))
        runtime = [checker, "--runtime-o4", "benchmarks", "o4-retry-test"]
        for change in ("none", "wrong node", "unbound", "one CPU", "missing mount"):
            with self.subTest(running_pod=change):
                effective = json.loads(json.dumps(pod_spec))
                if change != "unbound":
                    effective["nodeName"] = "old-worker" if change == "wrong node" else "workload-node"
                if change == "one CPU":
                    effective["containers"][0]["resources"]["limits"]["cpu"] = "1"
                if change == "missing mount":
                    effective["containers"][0]["volumeMounts"] = []
                running_pods.write_text(json.dumps({"items": [{
                    "kind": "Pod",
                    "metadata": {"name": "running-o4", "ownerReferences": [
                        {"uid": "admitted-o4-uid", "controller": True},
                    ]},
                    "spec": effective,
                    "status": {"qosClass": "Guaranteed", "containerStatuses": [
                        {"name": "verify", "state": {"running": {}}},
                    ]},
                }]}))
                probe = subprocess.run(runtime, env=runtime_env, capture_output=True, text=True, timeout=5)
                if change == "none":
                    self.assertEqual(probe.returncode, 0, probe.stdout + probe.stderr)
                    self.assertIn("reached runtime probe", probe.stdout)
                else:
                    self.assertEqual(probe.returncode, 2, probe.stdout + probe.stderr)
                    self.assertIn("Running verifier Pod must preserve", probe.stderr)
                    self.assertNotIn("reached runtime probe", probe.stdout)

        # Dropping either journey during admission can still yield a qualified
        # Job for the remaining journey. Reject it before inspecting the Pod.
        for remaining in ids:
            with self.subTest(admission_selects=remaining):
                mutated = json.loads(admitted_job.read_text())
                verify_env = mutated["spec"]["template"]["spec"]["containers"][0]["env"]
                next(entry for entry in verify_env if entry["name"] == "KSLIP_PARAM_JOURNEYS")["value"] = remaining
                admitted_job.write_text(json.dumps(mutated))
                pod_request.unlink(missing_ok=True)
                blocked = subprocess.run(preflight, env=destination_env, capture_output=True, text=True, timeout=5)
                self.assertEqual((blocked.returncode, blocked.stdout), (2, ""))
                self.assertIn("O4 retry Job admission must preserve the selected journeys", blocked.stderr)
                self.assertFalse(pod_request.exists())
        admitted_job.write_text(json.dumps(retry))

        for alias in ("SLIPWAY_CANDIDATE_COMMIT", "SLIPWAY_PARAM_JOURNEYS",
                      "SLIPWAY_PARAM_BOG84_WORKDIR", "SLIPWAY_PARAM_BOG84_CLICKHOUSE"):
            with self.subTest(admission_removes_alias=alias):
                verify_env = [entry for entry in container["env"] if entry["name"] != alias]
                rejected = dict(pod_spec, containers=[dict(container, env=verify_env)])
                admitted_pod.write_text(json.dumps({"kind": "Pod", "spec": rejected}))
                blocked = subprocess.run(preflight, env=destination_env, capture_output=True, text=True, timeout=5)
                self.assertEqual((blocked.returncode, blocked.stdout), (2, ""))
                self.assertIn("O4 retry Pod admission", blocked.stderr)

        admitted_pod.write_text(json.dumps({"kind": "Pod", "spec": dict(pod_spec, nodeName="old-worker")}))
        blocked = subprocess.run(preflight, env=destination_env, capture_output=True, text=True, timeout=5)
        self.assertEqual((blocked.returncode, blocked.stdout), (2, ""))
        self.assertIn("O4 retry Pod admission", blocked.stderr)

        for field, value in (("volumeMounts", []), ("resources", original_resources)):
            with self.subTest(admission_removes=field):
                rejected = dict(pod_spec, containers=[dict(container, **{field: value})])
                admitted_pod.write_text(json.dumps({"kind": "Pod", "spec": rejected}))
                blocked = subprocess.run(preflight, env=destination_env, capture_output=True, text=True, timeout=5)
                self.assertEqual((blocked.returncode, blocked.stdout), (2, ""))
                self.assertIn("O4 retry Pod admission must preserve writable /bog-workload", blocked.stderr)

        # A previous retry can carry stale mount flags from the original Job.
        scratch = next(mount for mount in container["volumeMounts"] if mount["mountPath"] == "/bog-workload")
        scratch.pop("subPath")
        scratch.update(readOnly=True, subPathExpr="$(OLD_SCRATCH)")
        pod_spec["volumes"][0]["persistentVolumeClaim"]["readOnly"] = True
        admitted_job.write_text(json.dumps(retry))
        repaired = subprocess.run([checker, "--prepare-o4", str(admitted_job)], check=True,
                                  capture_output=True, text=True, timeout=5)
        repaired_spec = json.loads(repaired.stdout)["spec"]["template"]["spec"]
        [scratch] = [mount for mount in repaired_spec["containers"][0]["volumeMounts"]
                     if mount["mountPath"] == "/bog-workload"]
        self.assertEqual(scratch, {"name": "bog-84-workload", "mountPath": "/bog-workload",
                                   "subPath": "scratch", "readOnly": False})
        self.assertFalse(repaired_spec["volumes"][0]["persistentVolumeClaim"]["readOnly"])

        for bad_mirror in ("benchmarks.example/verifier:latest", "benchmarks.example/verifier@sha256:" + "b" * 64):
            with self.subTest(mirror=bad_mirror):
                blocked = subprocess.run([*live_command, "o4-old"],
                                         env=dict(portable_env, BOG84_RETRY_IMAGE=bad_mirror),
                                         capture_output=True, text=True, timeout=5)
                self.assertEqual((blocked.returncode, blocked.stdout), (2, ""))
                self.assertIn("mirror of the original verifier image digest", blocked.stderr)

        for selected in ([ids[0]], [ids[1]], ids):
            with self.subTest(unmounted_workspace=selected):
                params = dict(inputs, KSLIP_PARAM_JOURNEYS=",".join(selected),
                              KSLIP_PARAM_BOG84_WORKDIR="/tmp/overlay",
                              SLIPWAY_PARAM_BOG84_WORKDIR="/srv/bog-84-workload/scratch")
                verify_container["env"] = [{"name": name, "value": value} for name, value in params.items()]
                source.write_text(json.dumps(job))
                repaired = subprocess.run(command, check=True, capture_output=True, text=True, timeout=5)
                [verifier] = json.loads(repaired.stdout)["spec"]["template"]["spec"]["containers"]
                env = {item["name"]: item["value"] for item in verifier["env"]}
                self.assertEqual(env["KSLIP_PARAM_BOG84_WORKDIR"], "/bog-workload")
                self.assertEqual(env["SLIPWAY_PARAM_BOG84_WORKDIR"], "/bog-workload")
                self.check_bog84_workload_setup((("400000", 4),), selected_ids=selected, job_env=env)

        params = dict(inputs, KSLIP_PARAM_BOG84_WORKDIR="/bog-workload/private")
        verify_container["env"] = [{"name": name, "value": value} for name, value in params.items()]
        source.write_text(json.dumps(job))
        repaired = subprocess.run(command, check=True, capture_output=True, text=True, timeout=5)
        [verifier] = json.loads(repaired.stdout)["spec"]["template"]["spec"]["containers"]
        env = {item["name"]: item["value"] for item in verifier["env"]}
        self.assertEqual(env["KSLIP_PARAM_BOG84_WORKDIR"], "/bog-workload")
        self.assertEqual(env["SLIPWAY_PARAM_BOG84_WORKDIR"], "/bog-workload")
        self.check_bog84_workload_setup((("400000", 4),), selected_ids=ids, job_env=env)

        params = dict(inputs, KSLIP_PARAM_BOG84_HOST="benchmark-worker")
        verify_container["env"] = [{"name": name, "value": value} for name, value in params.items()]
        source.write_text(json.dumps(job))
        blocked = subprocess.run(command, capture_output=True, text=True, timeout=5)
        self.assertEqual((blocked.returncode, blocked.stdout), (2, ""))
        self.assertIn("O4/J1 requires BOG84_HOST=bog-linux-01", blocked.stderr)

        source_workload = "/data/source-claim"
        for selected, tool_override, expected_tool_mount in (
            (ids[0], "", False), (ids[1], "/custom/clickhouse", False), (ids[1], "", True),
            (",".join(ids), "/srv/bog-84-workload/tools/clickhouse", True),
            (",".join(ids), f"{source_workload}/tools/clickhouse", True),
        ):
            with self.subTest(journey=selected, tool_override=tool_override):
                params = dict(inputs, KSLIP_PARAM_JOURNEYS=selected, KSLIP_PARAM_BOG84_CLICKHOUSE=tool_override,
                              BOG84_WORKLOAD_ROOT=source_workload)
                verify_container["env"] = [{"name": name, "value": value} for name, value in params.items()]
                source.write_text(json.dumps(job))
                proc = subprocess.run(command, check=True, capture_output=True, text=True, timeout=5)
                [container] = json.loads(proc.stdout)["spec"]["template"]["spec"]["containers"]
                self.assertEqual(any(mount["mountPath"] == "/bog-tools" for mount in container["volumeMounts"]),
                                 expected_tool_mount)
                env = {item["name"]: item["value"] for item in container["env"]}
                self.assertNotIn("BOG84_WORKLOAD_ROOT", env)
                self.assertEqual(env["KSLIP_PARAM_BOG84_WORKDIR"], "/bog-workload")
                self.assertEqual(env["SLIPWAY_PARAM_BOG84_WORKDIR"], "/bog-workload")
                self.assertEqual(env["KSLIP_PARAM_BOG84_CLICKHOUSE"],
                                 "/bog-tools/clickhouse" if expected_tool_mount else tool_override)
                self.assertEqual(env["SLIPWAY_PARAM_BOG84_CLICKHOUSE"], env["KSLIP_PARAM_BOG84_CLICKHOUSE"])
                if expected_tool_mount or not tool_override:
                    quota = str(int(container["resources"]["limits"]["cpu"]) * 100000)
                    self.check_bog84_workload_setup(((quota, 4),), selected_ids=selected.split(","), job_env=env)

        # Managed O4 Jobs can be collected before QA gets the failure report.
        # Recover directly from the retained step and launch the frozen scripts
        # using the resources and environment carried in the rebuilt manifest.
        params = {"mode": "journeys", "journeys": ",".join(ids), "branch": "main",
                  "repository": inputs["KSLIP_PARAM_REPOSITORY"], "commit": inputs["KSLIP_PARAM_COMMIT"],
                  "bog84_workload_root": source_workload,
                  "bog84_workdir": f"{source_workload}/scratch",
                  "bog84_clickhouse": f"{source_workload}/tools/clickhouse"}
        verification = {"image": verify_container["image"], "attempts": [{"outcome": "InfrastructureError"}]}
        workflow = {
            "kind": "WorkflowRun", "metadata": {"name": "o4-expired", "namespace": "kagent"},
            "spec": {"steps": [{"name": "o4", "verify": {
                "verifier": "bog-blackbox", "params": params, "timeoutSeconds": 1800}}]},
            "status": {"steps": [{"name": "o4", "verification": verification}]},
        }
        workflow_file = source.parent / "workflow-o4.json"
        workflow_file.write_text(json.dumps(workflow))
        recover = [checker, "--prepare-o4-run", "kagent", "o4-expired", "o4"]
        recover_env = dict(portable_env, WORKFLOW_RUN=str(workflow_file))
        proc = subprocess.run(recover, env=recover_env, check=True, capture_output=True, text=True, timeout=5)
        recovered = json.loads(proc.stdout)
        self.assertEqual(recovered["metadata"]["namespace"], "benchmarks")
        self.assertEqual(recovered["spec"]["activeDeadlineSeconds"], 1800)
        recovered["metadata"].update(name="recovered-o4", uid="recovered-o4-uid")
        pod_spec = recovered["spec"]["template"]["spec"]
        [container] = pod_spec["containers"]
        self.assertEqual(container["image"], mirror)
        self.assertEqual(container["resources"]["requests"], container["resources"]["limits"])
        retry_file.write_text(proc.stdout)
        admitted_job.write_text(json.dumps(recovered))
        admitted_pod.write_text(json.dumps({"kind": "Pod", "spec": pod_spec}))
        subprocess.run(preflight, env=destination_env, check=True, capture_output=True, text=True, timeout=5)
        submit = [checker, "--retry-o4-run", "kagent", "o4-expired", "o4", "benchmarks"]
        submitted_file = source.parent / "submitted.json"
        submit_env = dict(destination_env, WORKFLOW_RUN=str(workflow_file), SUBMITTED_FILE=str(submitted_file),
                          BOG84_RETRY_KUBECONFIG="destination-config", KUBECONFIG="source-config",
                          BOG84_RETRY_WORKER_SSH="ops@benchmark-worker")
        unchecked = subprocess.run(submit, env=dict(submit_env, BOG84_RETRY_WORKER_SSH=""),
                                   capture_output=True, text=True, timeout=5)
        self.assertEqual((unchecked.returncode, unchecked.stdout), (2, ""))
        self.assertIn("BOG84_RETRY_WORKER_SSH to verify O4 scratch", unchecked.stderr)
        self.assertFalse(submitted_file.exists())
        overlay = subprocess.run(submit, env=dict(submit_env, WORKER_FILESYSTEM="overlay"),
                                 capture_output=True, text=True, timeout=5)
        self.assertEqual((overlay.returncode, overlay.stdout), (2, ""))
        self.assertIn("scratch is on overlay and requires ext4", overlay.stderr)
        self.assertFalse(submitted_file.exists())
        submitted = subprocess.run(submit, env=submit_env, check=True, capture_output=True, text=True, timeout=5)
        self.assertEqual(submitted.stdout, "job.batch/recovered-o4\n")
        self.assertIn("O4 retry admission", submitted.stderr)
        self.assertIn("worker scratch and comparator verified", submitted.stderr)
        [container] = json.loads(submitted_file.read_text())["spec"]["template"]["spec"]["containers"]
        submitted_file.unlink()
        env = {entry["name"]: entry["value"] for entry in container["env"]}
        self.assertEqual(env["KSLIP_PARAM_COMMIT"], params["commit"])
        self.assertEqual(env["KSLIP_PARAM_BRANCH"], params["branch"])
        self.assertEqual(env["KSLIP_PARAM_REPOSITORY"], repository)
        self.assertEqual(env["KSLIP_PARAM_BOG84_CLICKHOUSE"], "/bog-tools/clickhouse")
        self.assertNotIn("KSLIP_PARAM_BOG84_WORKLOAD_ROOT", env)
        self.assertEqual(env, standalone_env(env))
        quota = str(int(container["resources"]["limits"]["cpu"]) * 100000)
        self.check_bog84_workload_setup((("100000", 4), (quota, 4)), selected_ids=ids, job_env=env)

        # The aggregate can reject when one journey fails and its sibling
        # cannot start. Recovery must rerun both with the same pinned inputs.
        for unavailable in ids:
            with self.subTest(unavailable=unavailable):
                verification["attempts"] = [{
                    "outcome": "Rejected",
                    "diagnostic": f"candidate rejected; 1 journey(s) could not run: {unavailable}",
                }]
                workflow_file.write_text(json.dumps(workflow))
                repaired = subprocess.run(recover, env=recover_env, check=True,
                                          capture_output=True, text=True, timeout=5)
                self.assertEqual(json.loads(repaired.stdout), json.loads(proc.stdout))
                [verifier] = json.loads(repaired.stdout)["spec"]["template"]["spec"]["containers"]
                repaired_env = {item["name"]: item["value"] for item in verifier["env"]}
                self.check_bog84_workload_setup(((quota, 4),), selected_ids=ids, job_env=repaired_env)
        verification["attempts"] = [{"outcome": "Rejected", "diagnostic": "candidate rejected"}]
        workflow_file.write_text(json.dumps(workflow))
        rejected = subprocess.run(recover, env=recover_env, capture_output=True, text=True, timeout=5)
        self.assertEqual((rejected.returncode, rejected.stdout), (2, ""))
        verification["attempts"] = [{"outcome": "InfrastructureError"}]
        workflow_file.write_text(json.dumps(workflow))

        storage_admission = source.parent / "storage-admission.json"
        storage_applied = source.parent / "storage-applied.json"
        pending_claim = dict(claim, status={"phase": "Pending"})
        for state, initial, expected in (
            ("missing", "", [volume, claim]),
            ("pending", json.dumps(pending_claim), [volume]),
        ):
            with self.subTest(destination_claim=state):
                bootstrap = dict(submit_env, INITIAL_CLAIM_STATE=state, PENDING_CLAIM=initial,
                                 STORAGE_ADMISSION=str(storage_admission), STORAGE_APPLIED=str(storage_applied))
                if state == "missing":
                    # Recover from the source context, then perform every API
                    # operation through a second context in the same kubeconfig.
                    bootstrap.update(KUBECONFIG="shared-config", BOG84_RETRY_KUBECONFIG="",
                                     BOG84_RETRY_CONTEXT="benchmark-context")
                    wrong_context = subprocess.run(
                        submit, env=dict(bootstrap, BOG84_RETRY_CONTEXT="unknown"),
                        capture_output=True, text=True, timeout=5,
                    )
                    self.assertEqual(wrong_context.returncode, 2)
                    self.assertFalse(storage_applied.exists())
                    self.assertFalse(submitted_file.exists())
                else:
                    # An explicit source context may not exist in the separate
                    # destination kubeconfig, whose current context is qualified.
                    bootstrap.update(KUBECONFIG="source-config", BOG84_KUBE_CONTEXT="source-context",
                                     BOG84_RETRY_KUBECONFIG="destination-config", BOG84_RETRY_CONTEXT="")
                submitted = subprocess.run(submit, env=bootstrap, check=True,
                                           capture_output=True, text=True, timeout=5)
                self.assertEqual(submitted.stdout, "job.batch/recovered-o4\n")
                self.assertEqual(json.loads(storage_applied.read_text())["items"], expected)
                self.assertEqual(storage_applied.read_text(), storage_admission.read_text())
                submitted_pod = json.loads(submitted_file.read_text())["spec"]["template"]["spec"]
                self.assertEqual(submitted_pod["nodeSelector"]["kubernetes.io/hostname"], "benchmark-worker")
                [verifier] = submitted_pod["containers"]
                self.check_bog84_workload_setup(
                    (("400000", 4),), selected_ids=ids,
                    job_env={entry["name"]: entry["value"] for entry in verifier["env"]},
                )
                for file in (submitted_file, storage_applied, storage_admission):
                    file.unlink()

        repaired_scratch = source.parent / "scratch-repaired"
        pod_request.unlink()
        repair_env = dict(submit_env, REPAIRED_SCRATCH=str(repaired_scratch))
        bad_tool = subprocess.run(submit, env=dict(repair_env, CLICKHOUSE_OK="no"),
                                  capture_output=True, text=True, timeout=5)
        self.assertEqual((bad_tool.returncode, bad_tool.stdout), (2, ""))
        self.assertIn("could not verify worker inputs", bad_tool.stderr)
        self.assertTrue(repaired_scratch.exists())
        self.assertFalse(submitted_file.exists())

        installed = source.parent / "clickhouse-installed"
        install_env = dict(repair_env, CLICKHOUSE_OK="no", INSTALLED_CLICKHOUSE=str(installed),
                           BOG84_RETRY_CLICKHOUSE_SOURCE="/opt/benchmark tools/clickhouse")
        invalid_tool = subprocess.run(submit, env=dict(install_env, SOURCE_VERSION_OK="no"),
                                      capture_output=True, text=True, timeout=5)
        self.assertEqual((invalid_tool.returncode, invalid_tool.stdout), (2, ""))
        self.assertFalse(installed.exists())
        self.assertFalse(submitted_file.exists())
        submitted = subprocess.run(submit, env=install_env, check=True, capture_output=True, text=True, timeout=5)
        self.assertEqual(submitted.stdout, "job.batch/recovered-o4\n")
        self.assertTrue(installed.exists())
        [verifier] = json.loads(submitted_file.read_text())["spec"]["template"]["spec"]["containers"]
        self.check_bog84_workload_setup(
            (("400000", 4),), selected_ids=ids,
            job_env={entry["name"]: entry["value"] for entry in verifier["env"]},
        )
        submitted_file.unlink()

        for layer, file, changed in (
            ("Job", admitted_job, ("KSLIP_PARAM_COMMIT", "3" * 40)),
            ("Pod", admitted_pod, ("KSLIP_PARAM_BOG84_CLICKHOUSE", "/other/clickhouse")),
            ("Pod", admitted_pod, ("SLIPWAY_PARAM_JOURNEYS", ids[0])),
            ("Pod", admitted_pod, ("TMPDIR", "/tmp")),
        ):
            with self.subTest(admission_layer=layer):
                original = file.read_text()
                mutated = json.loads(original)
                owner = mutated["spec"]["template"] if layer == "Job" else mutated
                [verify_container] = owner["spec"]["containers"]
                next(entry for entry in verify_container["env"] if entry["name"] == changed[0])["value"] = changed[1]
                file.write_text(json.dumps(mutated))
                blocked = subprocess.run(preflight, env=destination_env, capture_output=True, text=True, timeout=5)
                self.assertEqual(blocked.returncode, 2, blocked.stdout + blocked.stderr)
                self.assertIn(f"O4 retry {layer} admission must preserve", blocked.stderr)
                submission = subprocess.run(submit, env=submit_env, capture_output=True, text=True, timeout=5)
                self.assertEqual((submission.returncode, submission.stdout), (2, ""))
                self.assertIn(f"O4 retry {layer} admission must preserve", submission.stderr)
                self.assertFalse(submitted_file.exists())
                file.write_text(original)

        # Use the retained stock-controller Job directly. Keep its source lease
        # and init container while moving the verifier to the qualified worker.
        source.write_text(original_job)
        retry_file.write_text(portable.stdout)
        admitted = json.loads(portable.stdout)
        admitted["metadata"].update(name="recovered-o4", uid="recovered-o4-uid")
        admitted_job.write_text(json.dumps(admitted))
        admitted_pod.write_text(json.dumps({"kind": "Pod", "spec": admitted["spec"]["template"]["spec"]}))
        retry_job = [checker, "--retry-o4-job", "kagent", "o4-old", "benchmarks"]
        blocked = subprocess.run(retry_job, env=dict(submit_env, WORKER_FILESYSTEM="overlay"),
                                 capture_output=True, text=True, timeout=5)
        self.assertEqual((blocked.returncode, blocked.stdout), (2, ""))
        self.assertIn("scratch is on overlay and requires ext4", blocked.stderr)
        self.assertFalse(submitted_file.exists())
        submitted = subprocess.run(retry_job, env=submit_env, check=True, capture_output=True, text=True, timeout=5)
        self.assertEqual(submitted.stdout, "job.batch/recovered-o4\n")
        self.assertIn("worker scratch and comparator verified", submitted.stderr)
        self.assertEqual(submitted_file.read_text(), portable.stdout)
        pod = json.loads(submitted_file.read_text())["spec"]["template"]["spec"]
        self.assertEqual(pod["initContainers"][0]["name"], "source-fetch")
        env = {entry["name"]: entry["value"] for entry in pod["containers"][0]["env"]}
        self.assertEqual(env["SLIPWAY_CANDIDATE_COMMIT"], inputs["KSLIP_CANDIDATE_COMMIT"])
        self.check_bog84_workload_setup((("400000", 4),), selected_ids=ids, job_env=env)

        verification["attempts"].append({"outcome": "Passed"})
        workflow_file.write_text(json.dumps(workflow))
        blocked = subprocess.run(recover, env=recover_env, capture_output=True, text=True, timeout=5)
        self.assertEqual((blocked.returncode, blocked.stdout), (2, ""))
        self.assertIn("expected a Bog 8.4 verifier step with an infrastructure error", blocked.stderr)

    @unittest.skipUnless(shutil.which("kubectl") and shutil.which("jq"), "requires kubectl and jq")
    def test_bog84_o2_standalone_job_preserves_inputs_and_provisions_both_journeys(self):
        inputs = {"KSLIP_PARAM_MODE": "journeys",
                  "KSLIP_PARAM_JOURNEYS": f"bog/8.4/O2/J1,{journeys.BOG84_RAW_SEARCH},{journeys.BOG84_DENSITY}",
                  "KSLIP_PARAM_REPOSITORY": "http://bog-git.kagent.svc.cluster.local/bog.git",
                  "KSLIP_PARAM_BRANCH": "main",
                  "KSLIP_PARAM_COMMIT": "1" * 40}
        digest = "sha256:" + "a" * 64
        container = {"name": "verify", "image": f"docker.io/library/bog-verifier@{digest}",
                     "imagePullPolicy": "Never",
                     "env": [{"name": name, "value": value} for name, value in inputs.items()] + [
                         {"name": "SLIPWAY_PARAM_JOURNEYS", "value": journeys.BOG84_RAW_SEARCH},
                         {"name": "SLIPWAY_PARAM_COMMIT", "value": "0" * 40},
                         {"name": "KSLIP_PARAM_BOG84_WORKDIR", "value": "/srv/bog-84-workload/scratch"},
                     ],
                     "resources": {"requests": {"cpu": "100m", "memory": "64Mi"},
                                   "limits": {"cpu": "1", "memory": "1Gi"}}}
        labels = {"batch.kubernetes.io/controller-uid": "old-uid", "keep": "true"}
        init = {"name": "source-fetch", "image": "example.invalid/source-fetch",
                "resources": {"requests": {"cpu": "100m", "memory": "64Mi"},
                              "limits": {"cpu": "1", "memory": "256Mi"}}}
        manifest = {
            "apiVersion": "batch/v1", "kind": "Job",
            "metadata": {"name": "archive-o2", "namespace": "kagent", "uid": "old-uid",
                         "ownerReferences": [{"uid": "old-workflow"}]},
            "spec": {"selector": {"matchLabels": labels},
                     "template": {"metadata": {"labels": labels},
                                  "spec": {"containers": [container], "initContainers": [init],
                                           "nodeName": "source-cluster-worker",
                                           "restartPolicy": "Never"}}},
            "status": {"failed": 1},
        }
        source = Path(self.tmp.name) / "failed.json"
        source.write_text(json.dumps(manifest))
        checker = str(ROOT / "infrastructure" / "check_bog84_o4_job.sh")
        failed = subprocess.run([checker, "--manifest", str(source)], capture_output=True, text=True, timeout=5)
        self.assertEqual(failed.returncode, 2, failed.stdout + failed.stderr)
        self.assertIn("cpuRequest=100m cpuLimit=1", failed.stderr)
        self.assertIn("O2/J3 requires the density bundle at /fixtures/density", failed.stderr)
        # A source worker's paths do not exist in the destination container.
        source_root = "/srv/relocated-bog-workload"
        source_params = {"BOG84_WORKLOAD_ROOT": source_root,
                         "BOG84_CLICKHOUSE": f"{source_root}/tools/clickhouse",
                         "BOG84_DENSITY": f"{source_root}/density"}
        next(item for item in container["env"] if item["name"] == "KSLIP_PARAM_BOG84_WORKDIR")["value"] = (
            f"{source_root}/scratch"
        )
        container["env"].extend({"name": f"KSLIP_PARAM_{name}", "value": value}
                                for name, value in source_params.items())
        source.write_text(json.dumps(manifest))
        proc = subprocess.run(
            [checker, "--prepare-o2", str(source)], check=True, capture_output=True, text=True, timeout=5,
        )
        for image, commit in (("example.invalid/verifier:latest", inputs["KSLIP_PARAM_COMMIT"]),
                              (container["image"], "main")):
            unpinned = json.loads(json.dumps(manifest))
            [verify_container] = unpinned["spec"]["template"]["spec"]["containers"]
            verify_container["image"] = image
            next(item for item in verify_container["env"] if item["name"] == "KSLIP_PARAM_COMMIT")["value"] = commit
            source.write_text(json.dumps(unpinned))
            rejected = subprocess.run([checker, "--prepare-o2", str(source)],
                                      capture_output=True, text=True, timeout=5)
            self.assertEqual((rejected.returncode, rejected.stdout), (2, ""))
            self.assertIn("O2 retry requires a digest-pinned verifier image and a full Bog commit SHA", rejected.stderr)
        source.write_text(json.dumps(manifest))
        kubectl = source.parent / "kubectl"
        kubectl.write_text(dedent("""\
            #!/bin/sh
            case "$*" in
                "--request-timeout=5s -n kagent get job -o json -- archive-o2"|"--request-timeout=5s -n kagent get job archive-o2 -o json")
                    [ "$KUBECONFIG" != destination-config ] || exit 93
                    cat "$FAILED_JOB"
                    ;;
                "--request-timeout=5s -n kagent get job -o json -- missing") exit 1 ;;
                "--request-timeout=5s -n kagent get workflowrun -o json -- expired-o2") cat "$WORKFLOW_RUN" ;;
                *" get nodes "*) printf '%s' '{"items":[{"metadata":{"name":"qualified-node"},"status":{"conditions":[{"type":"Ready","status":"True"}],"allocatable":{"cpu":"4"}}}]}' ;;
                *" get pvc bog-84-workload --ignore-not-found "*)
                    case "${CLAIM_STATE:-bound}" in
                        missing) ;;
                        pending) cat "$PENDING_CLAIM" ;;
                        *) printf '%s' '{"status":{"phase":"Bound"}}' ;;
                    esac
                    ;;
                *" get pvc "*)
                    if [ "${CLAIM_STATE:-bound}" != bound ]; then test -s "$APPLIED_STORAGE" || exit 94; fi
                    printf '%s' '{"status":{"phase":"Bound"},"spec":{"volumeName":"workload"}}'
                    ;;
                *" get pv bog-84-workload --ignore-not-found "*) ;;
                *" get pv "*) printf '%s' "$WORKLOAD_PV" ;;
                *" apply --dry-run=server -f -") cat > "$STORAGE_PLAN" ;;
                *" apply -f -")
                    cat > "$APPLIED_STORAGE"
                    cmp "$STORAGE_PLAN" "$APPLIED_STORAGE"
                    ;;
                *" wait "*) test -s "$APPLIED_STORAGE" ;;
                *" -n benchmarks create --dry-run=server -f - -o json")
                    cat > "$POD_REQUEST"
                    cat "$ADMITTED_POD"
                    ;;
                *" -n benchmarks create --dry-run=server "*) cat "$ADMITTED_JOB" ;;
                "--request-timeout=10s -n benchmarks create -f "*)
                    [ "$KUBECONFIG" = destination-config ] || exit 92
                    cp "$6" "$SUBMITTED_JOB"
                    echo job.batch/recovered-o2
                    ;;
                *" -n benchmarks get job admitted-o2 "*) cat "$ADMITTED_JOB" ;;
                *" -n benchmarks get pods "*) cat "$RUNNING_PODS" ;;
                *" -n benchmarks exec running-o2 -c verify -- "*) echo "reached runtime probe" ;;
                "patch --local "*) exec "$REAL_KUBECTL" "$@" ;;
                *) exit 99 ;;
            esac
            """))
        kubectl.chmod(0o755)
        kube_env = dict(os.environ, PATH=f"{source.parent}{os.pathsep}{os.environ['PATH']}",
                        FAILED_JOB=str(source), REAL_KUBECTL=shutil.which("kubectl"),
                        WORKLOAD_PV=json.dumps(self.bog84_local_volume()))
        live = subprocess.run([checker, "--prepare-o2", "kagent", "archive-o2"], env=kube_env,
                              check=True, capture_output=True, text=True, timeout=5)
        job = json.loads(live.stdout)
        self.assertEqual(job, json.loads(proc.stdout))
        missing = subprocess.run([checker, "--prepare-o2", "kagent", "missing"], env=kube_env,
                                 capture_output=True, text=True, timeout=5)
        self.assertEqual((missing.returncode, missing.stdout), (2, ""))
        live_check = subprocess.run([checker, "--standalone", "kagent", "archive-o2"], env=kube_env,
                                    capture_output=True, text=True, timeout=5)
        self.assertEqual(live_check.returncode, 2, live_check.stdout + live_check.stderr)
        self.assertIn(f"{checker} --prepare-o2 kagent archive-o2", live_check.stderr)
        self.assertEqual(job["metadata"], {"generateName": "bog84-o2-retry-", "namespace": "kagent", "labels": {}})
        self.assertNotIn("status", job)
        self.assertNotIn("selector", job["spec"])
        self.assertEqual(job["spec"]["template"]["metadata"]["labels"], {"keep": "true"})
        pod = job["spec"]["template"]["spec"]
        self.assertEqual(pod["initContainers"], [dict(init, resources={
            "requests": init["resources"]["limits"], "limits": init["resources"]["limits"],
        })])
        [result] = pod["containers"]
        self.assertEqual(result["image"], container["image"])
        self.assertEqual(result["imagePullPolicy"], "Never")
        self.assertEqual(pod["securityContext"], {"runAsNonRoot": True, "runAsUser": 65532, "runAsGroup": 65532})
        self.assertEqual(pod["nodeSelector"], {"kubernetes.io/hostname": "bog-linux-01"})
        self.assertNotIn("nodeName", pod)
        self.assertEqual(result["resources"],
                         {key: {"cpu": "4", "memory": "1Gi"} for key in ("requests", "limits")})
        self.assertEqual(pod["volumes"], [
            {"name": "bog-84-workload", "persistentVolumeClaim": {"claimName": "bog-84-workload", "readOnly": False}},
        ])
        job_env = {item["name"]: item["value"] for item in result["env"]}
        scratch_params = dict(KSLIP_PARAM_BOG84_WORKDIR="/bog-workload",
                              SLIPWAY_PARAM_BOG84_WORKDIR="/bog-workload")
        self.assertEqual(job_env, dict(
            inputs, BOG84_O4_WORKLOAD="/bog-workload", KSLIP_PARAM_BOG84_CLICKHOUSE="/bog-tools/clickhouse",
            KSLIP_PARAM_BOG84_DENSITY="/fixtures/density", SLIPWAY_PARAM_BOG84_DENSITY="/fixtures/density",
            SLIPWAY_PARAM_BOG84_CLICKHOUSE="/bog-tools/clickhouse", **scratch_params,
            **{name.replace("KSLIP_", "SLIPWAY_", 1): value for name, value in inputs.items()},
        ))
        self.assertCountEqual(result["volumeMounts"], [
            {"name": "bog-84-workload", "mountPath": "/bog-workload", "subPath": "scratch", "readOnly": False},
            {"name": "bog-84-workload", "mountPath": "/bog-tools", "subPath": "tools", "readOnly": True},
            {"name": "bog-84-workload", "mountPath": "/fixtures/density", "subPath": "density", "readOnly": True},
        ])
        # Recover from the retained WorkflowRun after the source Job is collected.
        params = {name.removeprefix("KSLIP_PARAM_"): value for name, value in inputs.items()}
        params["repository"] = params.pop("REPOSITORY")
        params["bog84_workdir"] = f"{source_root}/scratch"
        params.update(source_params)
        attempts = [{"outcome": "InfrastructureError"}]
        workflow = {"kind": "WorkflowRun", "metadata": {"name": "expired-o2", "namespace": "kagent"},
                    "spec": {"steps": [{"name": "o2", "verify": {
                        "verifier": "bog-blackbox", "params": params, "timeoutSeconds": 1800}}]},
                    "status": {"steps": [{"name": "o2", "verification": {
                        "image": container["image"], "attempts": attempts}}]}}
        workflow_file = source.parent / "workflow.json"
        workflow_file.write_text(json.dumps(workflow))
        mirror = f"registry.example/bog-verifier@{digest}"
        repository = "https://git.example/bog.git"
        portable_env = dict(kube_env, BOG84_RETRY_NAMESPACE="benchmarks", BOG84_O2_NODE="bench-worker",
                            BOG84_RETRY_REPOSITORY=repository, BOG84_RETRY_IMAGE=mirror,
                            WORKFLOW_RUN=str(workflow_file))
        portable_command = [checker, "--prepare-o2-run", "kagent", "expired-o2", "o2"]
        portable = subprocess.run(portable_command, env=portable_env, check=True,
                                  capture_output=True, text=True, timeout=5)
        params["journeys"] = journeys.BOG84_RAW_SEARCH
        workflow_file.write_text(json.dumps(workflow))
        ambiguous = subprocess.run(portable_command, env=portable_env, capture_output=True, text=True, timeout=5)
        self.assertEqual((ambiguous.returncode, ambiguous.stdout), (2, ""))
        del params["journeys"]
        workflow_file.write_text(json.dumps(workflow))
        retry = json.loads(portable.stdout)
        self.assertEqual(retry["metadata"]["namespace"], "benchmarks")
        self.assertEqual(retry["spec"]["activeDeadlineSeconds"], 1800)
        self.assertFalse(retry["spec"]["template"]["spec"]["automountServiceAccountToken"])
        [portable_verify] = retry["spec"]["template"]["spec"]["containers"]
        self.assertEqual(portable_verify["image"], mirror)
        self.assertEqual(portable_verify["imagePullPolicy"], "IfNotPresent")
        portable_inputs = {item["name"]: item["value"] for item in portable_verify["env"]}
        self.assertEqual(portable_inputs, dict(job_env, KSLIP_PARAM_REPOSITORY=repository,
                                               SLIPWAY_PARAM_REPOSITORY=repository))
        retry_file = source.parent / "retry.json"
        retry_file.write_text(portable.stdout)
        admitted_file = source.parent / "admitted.json"
        admitted_pod = source.parent / "admitted-pod.json"
        pod_request = source.parent / "pod-request.json"
        preflight = [checker, "--preflight-o2", "benchmarks", str(retry_file)]
        destination_volume = self.bog84_local_volume()
        destination_volume["spec"]["claimRef"]["namespace"] = "benchmarks"
        default_volume = json.dumps(destination_volume)
        expression = destination_volume["spec"]["nodeAffinity"]["required"]["nodeSelectorTerms"][0]["matchExpressions"][0]
        storage = subprocess.run([checker, "--storage-o2", "benchmarks"], env=portable_env,
                                 check=True, capture_output=True, text=True, timeout=5)
        volume, claim = json.loads(storage.stdout)["items"]
        self.assertEqual(volume["spec"]["local"]["path"], destination_volume["spec"]["local"]["path"])
        self.assertEqual(volume["spec"]["claimRef"], claim["metadata"])
        self.assertEqual(claim["metadata"], {"namespace": "benchmarks", "name": "bog-84-workload"})
        self.assertEqual(claim["spec"]["volumeName"], volume["metadata"]["name"])
        expression["values"] = ["bench-worker"]
        self.assertEqual(volume["spec"]["nodeAffinity"], destination_volume["spec"]["nodeAffinity"])
        destination_env = dict(portable_env, ADMITTED_JOB=str(admitted_file),
                               ADMITTED_POD=str(admitted_pod), POD_REQUEST=str(pod_request),
                               WORKLOAD_PV=json.dumps(volume))
        retry["metadata"].update(name="admitted-o2", uid="admitted-o2-uid")
        admitted_file.write_text(json.dumps(retry))
        pod_spec = retry["spec"]["template"]["spec"]
        admitted_pod.write_text(json.dumps({"kind": "Pod", "spec": pod_spec}))
        checked = subprocess.run(preflight, env=destination_env, check=True,
                                 capture_output=True, text=True, timeout=5)
        self.assertIn("O2 retry admission", checked.stdout)
        self.assertEqual(pod_spec["nodeSelector"], {"kubernetes.io/hostname": "bench-worker"})
        wrong_worker = subprocess.run(preflight, env=dict(destination_env, WORKLOAD_PV=default_volume),
                                      capture_output=True, text=True, timeout=5)
        self.assertEqual(wrong_worker.returncode, 2, wrong_worker.stdout + wrong_worker.stderr)
        self.assertIn("on bench-worker", wrong_worker.stderr)
        requested_pod = json.loads(pod_request.read_text())
        self.assertEqual(requested_pod["kind"], "Pod")
        self.assertEqual(requested_pod["metadata"]["ownerReferences"][0]["uid"], "admitted-o2-uid")
        self.assertEqual(requested_pod["spec"], pod_spec)
        for regression, diagnostic in (("cpu", "cpuRequest=4 cpuLimit=1"),
                                       ("density", "O2/J3 requires the density bundle"),
                                       ("node binding", "lacks Bog 8.4 benchmark provisioning"),
                                       ("node selector", "Expected node=bench-worker"),
                                       ("image", "O2 retry Job admission must preserve"),
                                       ("branch", "O2 retry Job admission must preserve"),
                                       ("journey selection", "O2 retry Job admission must preserve")):
            with self.subTest(admission_regression=regression):
                admitted = json.loads(portable.stdout)
                [verify_container] = admitted["spec"]["template"]["spec"]["containers"]
                if regression == "cpu":
                    verify_container["resources"]["limits"]["cpu"] = "1"
                elif regression == "density":
                    verify_container["volumeMounts"] = [
                        mount for mount in verify_container["volumeMounts"]
                        if mount["mountPath"] != "/fixtures/density"
                    ]
                elif regression == "node binding":
                    admitted["spec"]["template"]["spec"]["nodeName"] = "source-cluster-worker"
                elif regression == "node selector":
                    admitted["spec"]["template"]["spec"]["nodeSelector"]["kubernetes.io/hostname"] = "bog-linux-01"
                elif regression == "image":
                    verify_container["image"] = mirror[:-1] + "b"
                elif regression == "branch":
                    next(item for item in verify_container["env"]
                         if item["name"] == "KSLIP_PARAM_BRANCH")["value"] = "other"
                else:
                    next(item for item in verify_container["env"]
                         if item["name"] == "KSLIP_PARAM_JOURNEYS")["value"] = journeys.BOG84_RAW_SEARCH
                admitted_file.write_text(json.dumps(admitted))
                blocked = subprocess.run(preflight, env=destination_env, capture_output=True,
                                         text=True, timeout=5)
                self.assertEqual((blocked.returncode, blocked.stdout), (2, ""))
                self.assertIn(diagnostic, blocked.stderr)
        admitted_file.write_text(json.dumps(retry))
        for regression in ("cpu", "density", "node binding", "density path", "clickhouse alias", "scratch alias",
                           "journey selection", "direct journey selection", "direct candidate lease"):
            with self.subTest(pod_admission_regression=regression):
                admitted = json.loads(json.dumps(pod_spec))
                [verify_container] = admitted["containers"]
                if regression == "cpu":
                    verify_container["resources"]["limits"]["cpu"] = "1"
                elif regression == "density":
                    verify_container["volumeMounts"] = [
                        mount for mount in verify_container["volumeMounts"]
                        if mount["mountPath"] != "/fixtures/density"
                    ]
                elif regression == "node binding":
                    admitted["nodeName"] = "source-cluster-worker"
                elif regression in ("density path", "clickhouse alias", "scratch alias"):
                    # An injected native alias still affects the direct entrypoint.
                    alias = {
                        "density path": "SLIPWAY_PARAM_BOG84_DENSITY",
                        "clickhouse alias": "SLIPWAY_PARAM_BOG84_CLICKHOUSE",
                        "scratch alias": "SLIPWAY_PARAM_BOG84_WORKDIR",
                    }[regression]
                    next(item for item in verify_container["env"]
                         if item["name"] == alias)["value"] = "/obsolete/input"
                elif regression == "direct journey selection":
                    next(item for item in verify_container["env"]
                         if item["name"] == "SLIPWAY_PARAM_JOURNEYS")["value"] = journeys.BOG84_RAW_SEARCH
                elif regression == "direct candidate lease":
                    verify_container["env"].append({"name": "SLIPWAY_CANDIDATE_COMMIT", "value": "0" * 40})
                else:
                    next(item for item in verify_container["env"]
                         if item["name"] == "KSLIP_PARAM_JOURNEYS")["value"] = journeys.BOG84_RAW_SEARCH
                admitted_pod.write_text(json.dumps({"kind": "Pod", "spec": admitted}))
                blocked = subprocess.run(preflight, env=destination_env, capture_output=True, text=True, timeout=5)
                self.assertEqual((blocked.returncode, blocked.stdout), (2, ""))
                self.assertIn("O2 retry Pod admission", blocked.stderr)
        invalid = subprocess.run(portable_command, env=dict(portable_env, BOG84_RETRY_IMAGE=mirror[:-1] + "b"),
                                 capture_output=True, text=True, timeout=5)
        self.assertEqual((invalid.returncode, invalid.stdout), (2, ""))
        self.assertIn("mirror of the original verifier image digest", invalid.stderr)
        # Submit through the retry entrypoint only after Pod admission and the
        # destination worker check have both succeeded.
        submit = [checker, "--retry-o2-run", "kagent", "expired-o2", "o2", "benchmarks"]
        submitted_file = source.parent / "submitted.json"
        worker_input = source.parent / "worker-probe.sh"
        ssh = source.parent / "ssh"
        ssh.write_text(dedent("""\
            #!/bin/sh
            for arg do last=$arg; done
            cat > "$WORKER_INPUT"
            case "$last" in
                *"'--check-scratch'")
                    [ "${SCRATCH_MISSING:-no}" = no ] || [ -f "$REPAIRED_SCRATCH" ]
                    exit
                    ;;
                *"'--scratch-only'") touch "$REPAIRED_SCRATCH"; exit ;;
                *"'--publish-density' '/srv/bog-84-workload/staged density'")
                    [ "${PUBLISH_OK:-no}" = yes ] || exit 2
                    touch "$PUBLISHED_DENSITY"
                    exit
                    ;;
                *"'--check-o2'"|*"'--check-o2-j3'") ;;
                *) exit 91 ;;
            esac
            [ "${SCRATCH_MISSING:-no}" = no ] || [ -f "$REPAIRED_SCRATCH" ] || exit 2
            if [ "$DENSITY_READY" != yes ] && [ ! -f "$PUBLISHED_DENSITY" ]; then
                echo "O2/J3 density bundle missing on worker" >&2
                exit 2
            fi
            """))
        ssh.chmod(0o755)
        submit_env = dict(destination_env, SUBMITTED_JOB=str(submitted_file), WORKER_INPUT=str(worker_input),
                          BOG84_RETRY_KUBECONFIG="destination-config", KUBECONFIG="source-config",
                          BOG84_RETRY_WORKER_SSH="ops@bench-worker", DENSITY_READY="yes",
                          PUBLISHED_DENSITY=str(source.parent / "published-density"),
                          REPAIRED_SCRATCH=str(source.parent / "repaired-scratch"))
        unchecked = subprocess.run(submit, env=dict(submit_env, BOG84_RETRY_WORKER_SSH=""),
                                   capture_output=True, text=True, timeout=5)
        self.assertEqual((unchecked.returncode, unchecked.stdout), (2, ""))
        self.assertIn("Set BOG84_RETRY_WORKER_SSH", unchecked.stderr)
        self.assertFalse(submitted_file.exists())
        blocked = subprocess.run(submit, env=submit_env, capture_output=True, text=True, timeout=5)
        self.assertEqual((blocked.returncode, blocked.stdout), (2, ""))
        self.assertIn("O2 retry Pod admission", blocked.stderr)
        self.assertFalse(worker_input.exists())
        self.assertFalse(submitted_file.exists())
        admitted_pod.write_text(json.dumps({"kind": "Pod", "spec": pod_spec}))
        missing = subprocess.run(submit, env=dict(submit_env, DENSITY_READY="no"),
                                 capture_output=True, text=True, timeout=5)
        self.assertEqual((missing.returncode, missing.stdout), (2, ""))
        self.assertIn("O2/J3 density bundle missing on worker", missing.stderr)
        self.assertFalse(submitted_file.exists())
        self.assertIn("bog84_check_density()", worker_input.read_text())
        staged = dict(submit_env, DENSITY_READY="no",
                      BOG84_RETRY_DENSITY_SOURCE="/srv/bog-84-workload/staged density")
        failed_publish = subprocess.run(submit, env=staged, capture_output=True, text=True, timeout=5)
        self.assertEqual((failed_publish.returncode, failed_publish.stdout), (2, ""))
        self.assertFalse(submitted_file.exists())
        submitted = subprocess.run(submit, env=dict(staged, PUBLISH_OK="yes"), check=True,
                                   capture_output=True, text=True, timeout=5)
        self.assertEqual(submitted.stdout, "job.batch/recovered-o2\n")
        Path(submit_env["PUBLISHED_DENSITY"]).unlink()
        submitted_job = json.loads(submitted_file.read_text())
        self.assertEqual(submitted_job, json.loads(portable.stdout))

        # Exercise the retry on a fresh destination and with an interrupted static binding.
        plan = source.parent / "storage-plan.json"
        applied = source.parent / "applied-storage.json"
        pending = source.parent / "pending-claim.json"
        pending.write_text(json.dumps(dict(claim, status={"phase": "Pending"})))
        for state, kinds in (("missing", ["PersistentVolume", "PersistentVolumeClaim"]),
                             ("pending", ["PersistentVolume"]), ("bound", [])):
            with self.subTest(destination_claim=state):
                submitted_file.unlink(missing_ok=True)
                applied.unlink(missing_ok=True)
                repaired = Path(submit_env["REPAIRED_SCRATCH"])
                repaired.unlink(missing_ok=True)
                recovery_env = dict(submit_env, CLAIM_STATE=state, STORAGE_PLAN=str(plan),
                                    APPLIED_STORAGE=str(applied), PENDING_CLAIM=str(pending),
                                    SCRATCH_MISSING="yes")
                recovered = subprocess.run(submit, env=recovery_env, check=True,
                                           capture_output=True, text=True, timeout=5)
                self.assertEqual(recovered.stdout, "job.batch/recovered-o2\n")
                self.assertTrue(repaired.exists())
                if kinds:
                    self.assertEqual([item["kind"] for item in json.loads(applied.read_text())["items"]], kinds)
                else:
                    self.assertFalse(applied.exists())
                self.assertEqual(json.loads(submitted_file.read_text()), submitted_job)

        retry_job = [checker, "--retry-o2-job", "kagent", "archive-o2", "benchmarks"]
        submitted_file.unlink()
        missing = subprocess.run(retry_job, env=dict(submit_env, DENSITY_READY="no"),
                                 capture_output=True, text=True, timeout=5)
        self.assertEqual((missing.returncode, missing.stdout), (2, ""))
        self.assertIn("O2/J3 density bundle missing on worker", missing.stderr)
        self.assertFalse(submitted_file.exists())
        throttled = json.loads(admitted_pod.read_text())
        throttled["spec"]["containers"][0]["resources"]["limits"]["cpu"] = "1"
        admitted_pod.write_text(json.dumps(throttled))
        blocked = subprocess.run(retry_job, env=submit_env, capture_output=True, text=True, timeout=5)
        self.assertEqual((blocked.returncode, blocked.stdout), (2, ""))
        self.assertIn("O2 retry Pod admission", blocked.stderr)
        self.assertFalse(submitted_file.exists())
        admitted_pod.write_text(json.dumps({"kind": "Pod", "spec": pod_spec}))
        submitted = subprocess.run(retry_job, env=submit_env, check=True, capture_output=True, text=True, timeout=5)
        self.assertEqual(submitted.stdout, "job.batch/recovered-o2\n")
        recovered = json.loads(submitted_file.read_text())
        recovered_pod = recovered["spec"]["template"]["spec"]
        [recovered_verify] = recovered_pod["containers"]
        recovered_env = {item["name"]: item["value"] for item in recovered_verify["env"]}
        self.assertEqual(recovered_env, portable_inputs)
        self.assertEqual(recovered_verify["image"], mirror)
        self.assertEqual(recovered_pod["initContainers"], pod["initContainers"])
        self.assertEqual(recovered["spec"]["template"]["metadata"]["labels"], {"keep": "true"})

        attempts[0]["outcome"] = "Rejected"
        workflow_file.write_text(json.dumps(workflow))
        rejected = subprocess.run(portable_command, env=portable_env, capture_output=True, text=True, timeout=5)
        self.assertEqual((rejected.returncode, rejected.stdout), (2, ""))
        self.assertIn("expected a Bog 8.4 verifier step with an infrastructure error", rejected.stderr)
        for failed_ids, recoverable in (
            ("bog/8.4/O2/J2, bog/8.4/O2/J3", True),
            ("bog/8.4/O2/J1", False),
            ("bog/8.4/O2/J30", False),
        ):
            with self.subTest(failed_ids=failed_ids):
                attempts[0]["diagnostic"] = (
                    f"O2 rejected; {len(failed_ids.split(','))} journey(s) could not run: {failed_ids}"
                )
                workflow_file.write_text(json.dumps(workflow))
                recovered_run = subprocess.run(portable_command, env=portable_env, capture_output=True,
                                               text=True, timeout=5)
                self.assertEqual(recovered_run.returncode, 0 if recoverable else 2, recovered_run.stderr)
                self.assertEqual(recovered_run.stdout, portable.stdout if recoverable else "")

        # Check the running Pod as well as the Job. An admission webhook can
        # change what runs without changing the persisted Job template.
        running_file = source.parent / "running-pods.json"
        runtime_env = dict(destination_env, RUNNING_PODS=str(running_file))
        runtime = [checker, "--runtime-o2", "benchmarks", "admitted-o2"]
        for change in ("none", "cpu", "density", "selection", "wrong node", "unbound"):
            with self.subTest(running_pod=change):
                effective_spec = json.loads(json.dumps(pod_spec))
                [actual] = effective_spec["containers"]
                if change != "unbound":
                    effective_spec["nodeName"] = "wrong-node" if change == "wrong node" else "qualified-node"
                if change == "cpu":
                    actual["resources"]["limits"]["cpu"] = "1"
                elif change == "density":
                    actual["volumeMounts"] = [
                        mount for mount in actual["volumeMounts"] if mount["subPath"] != "density"
                    ]
                elif change == "selection":
                    next(item for item in actual["env"] if item["name"] == "KSLIP_PARAM_JOURNEYS")["value"] = (
                        journeys.BOG84_RAW_SEARCH
                    )
                running_file.write_text(json.dumps({"items": [{
                    "kind": "Pod",
                    "metadata": {"name": "running-o2", "ownerReferences": [
                        {"uid": "admitted-o2-uid", "controller": True},
                    ]},
                    "spec": effective_spec,
                    "status": {"qosClass": "Guaranteed", "containerStatuses": [
                        {"name": "verify", "state": {"running": {}}},
                    ]},
                }]}))
                probe = subprocess.run(runtime, env=runtime_env, capture_output=True, text=True, timeout=5)
                if change == "none":
                    self.assertEqual(probe.returncode, 0, probe.stdout + probe.stderr)
                    self.assertIn("reached runtime probe", probe.stdout)
                else:
                    self.assertEqual(probe.returncode, 2, probe.stdout + probe.stderr)
                    self.assertIn("Running verifier Pod must preserve", probe.stderr)
                    self.assertNotIn("reached runtime probe", probe.stdout)

        # Launch both frozen entry points using the Job submitted after staged
        # density recovery, stopping at each workload's setup boundary.
        # Managed Jobs supply kslip inputs. Exercise launches without relying
        # on the extra aliases written by the standalone retry tool.
        [submitted_verify] = submitted_job["spec"]["template"]["spec"]["containers"]
        effective_env = {item["name"]: item["value"] for item in submitted_verify["env"]
                         if not item["name"].startswith("SLIPWAY_")}
        old_limit = int(container["resources"]["limits"]["cpu"])
        cpu_limit = int(submitted_verify["resources"]["limits"]["cpu"])
        self.check_bog84_workload_setup(((str(old_limit * 100000), cpu_limit),
                                         (str(cpu_limit * 100000), cpu_limit)),
                                        selected_ids=[journeys.BOG84_RAW_SEARCH], job_env=effective_env)
        density_mount, = (mount for mount in submitted_verify["volumeMounts"]
                          if mount["mountPath"] == "/fixtures/density")
        self.check_bog84_density_launch(job_env=effective_env, bundle_subpath=density_mount["subPath"],
                                        provision=True)

        result["volumeMounts"] = [mount for mount in result["volumeMounts"]
                                  if mount["mountPath"] != "/fixtures/density"]
        source.write_text(json.dumps(job))
        missing_density = subprocess.run([checker, "--manifest", str(source)],
                                         capture_output=True, text=True, timeout=5)
        self.assertEqual(missing_density.returncode, 2, missing_density.stdout + missing_density.stderr)
        self.assertIn("cpuRequest=4 cpuLimit=4", missing_density.stderr)
        self.assertIn("O2/J3 requires the density bundle at /fixtures/density", missing_density.stderr)

        for journey_id, parameter, path, expected_mounts in (
            (journeys.BOG84_RAW_SEARCH, "BOG84_CLICKHOUSE", "/custom/clickhouse", {"/bog-workload", "/custom"}),
            (journeys.BOG84_DENSITY, "BOG84_DENSITY", "/custom/density", {"/bog-workload", "/custom"}),
            (journeys.BOG84_DENSITY, "BOG84_DENSITY", "/fixtures/density", {"/bog-workload", "/fixtures/density"}),
        ):
            with self.subTest(journey=journey_id, path=path):
                env = dict(inputs, KSLIP_PARAM_JOURNEYS=journey_id,
                           **{f"KSLIP_PARAM_{parameter}": path, f"SLIPWAY_PARAM_{parameter}": "/obsolete/input"})
                container["env"] = [{"name": name, "value": value} for name, value in env.items()]
                source_pod = manifest["spec"]["template"]["spec"]
                if "/custom" in expected_mounts:
                    source_pod["volumes"] = [{"name": "custom", "persistentVolumeClaim": {"claimName": "custom"}}]
                    container["volumeMounts"] = [{"name": "custom", "mountPath": "/custom", "readOnly": True}]
                else:
                    source_pod.pop("volumes", None)
                    container.pop("volumeMounts", None)
                source.write_text(json.dumps(manifest))
                prepared = subprocess.run([checker, "--prepare-o2", str(source)],
                                          check=True, capture_output=True, text=True, timeout=5)
                [retry] = json.loads(prepared.stdout)["spec"]["template"]["spec"]["containers"]
                aliases = {name.replace("KSLIP_", "SLIPWAY_", 1): value
                           for name, value in env.items() if name.startswith("KSLIP_")}
                self.assertEqual({item["name"]: item["value"] for item in retry["env"]},
                                 {**env, **aliases, **scratch_params, "BOG84_O4_WORKLOAD": "/bog-workload"})
                self.assertEqual({mount["mountPath"] for mount in retry["volumeMounts"]}, expected_mounts)
                if journey_id == journeys.BOG84_DENSITY and path == "/custom/density":
                    source_pod.pop("volumes")
                    source.write_text(json.dumps(manifest))
                    unmounted = subprocess.run([checker, "--prepare-o2", str(source)],
                                               capture_output=True, text=True, timeout=5)
                    self.assertEqual(unmounted.returncode, 2, unmounted.stdout + unmounted.stderr)
                    self.assertEqual(unmounted.stdout, "")
                    self.assertIn("O2/J3 requires the density bundle at /custom/density", unmounted.stderr)

    @unittest.skipUnless(shutil.which("kubectl") and shutil.which("jq"), "requires kubectl and jq")
    def test_bog84_o4_standalone_patch_provisions_the_requested_journeys(self):
        ids = sorted(journeys.BOG84_O4_JOURNEYS)
        container = {
            "name": "verify", "image": "example.invalid/pinned-verifier@sha256:" + "a" * 64,
            "env": [{"name": "SLIPWAY_PARAM_MODE", "value": "journeys"},
                    {"name": "SLIPWAY_PARAM_JOURNEYS", "value": ", ".join(ids)},
                    {"name": "SLIPWAY_PARAM_COMMIT", "value": "1" * 40}],
            "resources": {"requests": {"cpu": "100m", "memory": "64Mi"},
                          "limits": {"cpu": "1", "memory": "1Gi"}},
        }
        manifest = {"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": "archive-o4"},
                    "spec": {"template": {"spec": {"containers": [container], "restartPolicy": "Never"}}}}
        infrastructure = ROOT / "infrastructure"
        patched = subprocess.run(
            ["kubectl", "patch", "--local", "--type=strategic", "-f", "-", "-o", "json",
             "--patch-file", str(infrastructure / "bog-8.4-o4-job.patch.yaml")],
            input=json.dumps(manifest), check=True, capture_output=True, text=True, timeout=5,
        )
        [result] = json.loads(patched.stdout)["spec"]["template"]["spec"]["containers"]
        self.assertEqual(result["image"], container["image"])
        self.assertTrue(all(item in result["env"] for item in container["env"]))
        patched_env = {item["name"]: item["value"] for item in result["env"]}
        for prefix in ("SLIPWAY_PARAM_", "KSLIP_PARAM_"):
            self.assertEqual(patched_env[prefix + "BOG84_WORKDIR"], "/bog-workload")
            self.assertEqual(patched_env[prefix + "BOG84_CLICKHOUSE"], "/bog-tools/clickhouse")
        self.assertNotIn("/fixtures/density", {mount["mountPath"] for mount in result["volumeMounts"]})

        base = Path(self.tmp.name)
        kubectl = base / "kubectl"
        kubectl.write_text(dedent("""\
            #!/bin/sh
            case " $* " in
                *" get nodes "*) printf '%s' '{"items":[{"status":{"conditions":[{"type":"Ready","status":"True"}],"allocatable":{"cpu":"4"}}}]}' ;;
                *" get pvc "*) printf '%s' '{"status":{"phase":"Bound"},"spec":{"volumeName":"workload"}}' ;;
                *" get pv "*) printf '%s' "$WORKLOAD_PV" ;;
                *" get job "*) cat "$JOB_SPEC" ;;
                *) echo "unexpected kubectl call: $*" >&2; exit 1 ;;
            esac
            """))
        kubectl.chmod(0o755)
        job_spec = base / "job.json"
        local_volume = self.bog84_local_volume()
        env = dict(os.environ, PATH=f"{base}{os.pathsep}{os.environ['PATH']}", JOB_SPEC=str(job_spec),
                   WORKLOAD_PV=json.dumps(local_volume))
        checker = str(infrastructure / "check_bog84_o4_job.sh")
        command = [checker, "--standalone", "kagent", "archive-o4"]
        for spec, code in ((json.dumps(manifest), 2), (patched.stdout, 0)):
            with self.subTest(code=code):
                job_spec.write_text(spec)
                proc = subprocess.run(command, env=env, capture_output=True, text=True, timeout=5)
                self.assertEqual(proc.returncode, code, proc.stdout + proc.stderr)
                if code == 2:
                    self.assertIn("cpuRequest=100m cpuLimit=1", proc.stderr)
                    self.assertIn(f"{checker} --prepare-o4 kagent archive-o4", proc.stderr)
                self.assertNotIn("unexpected kubectl call", proc.stderr)

        preflight = [checker, "--standalone", "--preflight", "kagent"]
        subprocess.run(preflight, env=env, check=True, capture_output=True, text=True, timeout=5)
        wrong_volume = dict(env, WORKLOAD_PV='{"spec":{"hostPath":{"path":"/tmp/overlay"}}}')
        for check in (preflight, command):
            proc = subprocess.run(check, env=wrong_volume, capture_output=True, text=True, timeout=5)
            self.assertEqual(proc.returncode, 2, proc.stdout + proc.stderr)
            self.assertIn("must bind local storage at /srv/bog-84-workload", proc.stderr)

        readonly_job = json.loads(patched.stdout)
        [volume] = readonly_job["spec"]["template"]["spec"]["volumes"]
        volume["persistentVolumeClaim"]["readOnly"] = True
        job_spec.write_text(json.dumps(readonly_job))
        proc = subprocess.run(command, env=env, capture_output=True, text=True, timeout=5)
        self.assertEqual(proc.returncode, 2, proc.stdout + proc.stderr)
        self.assertIn("lacks Bog 8.4 benchmark provisioning", proc.stderr)

        overlay_tmp_job = json.loads(patched.stdout)
        [verifier] = overlay_tmp_job["spec"]["template"]["spec"]["containers"]
        next(item for item in verifier["env"] if item["name"] == "TMPDIR")["value"] = "/tmp"
        job_spec.write_text(json.dumps(overlay_tmp_job))
        proc = subprocess.run(command, env=env, capture_output=True, text=True, timeout=5)
        self.assertEqual(proc.returncode, 2, proc.stdout + proc.stderr)
        self.assertIn("artifact_dir and TMPDIR set to /bog-workload", proc.stderr)

        self.check_bog84_workload_setup((("400000", 4),), selected_ids=ids, job_env={
            item["name"]: item["value"] for item in result["env"]
        })

    @staticmethod
    def bog84_local_volume():
        return {"spec": {
            "local": {"path": "/srv/bog-84-workload"},
            "claimRef": {"namespace": "kagent", "name": "bog-84-workload"},
            "nodeAffinity": {"required": {"nodeSelectorTerms": [{"matchExpressions": [{
                "key": "kubernetes.io/hostname", "operator": "In", "values": ["bog-linux-01"],
            }]}]}},
        }}

    @unittest.skipUnless(shutil.which("jq"), "requires jq for the Kubernetes Job checker")
    def test_bog84_controller_rollout_requires_worker_claim_and_matching_digest(self):
        base = Path(self.tmp.name)
        kubectl = base / "kubectl"
        kubectl.write_text(dedent("""\
            #!/bin/sh
            printf '%s\\n' "$*" >> "$KUBE_CALLS"
            case " $* " in
                *" get nodes "*)
                    if [ -n "$EXPECTED_WORKER" ]; then
                        case " $* " in *" kubernetes.io/hostname=$EXPECTED_WORKER "*) ;; *) exit 3 ;; esac
                    fi
                    case "$KUBE_WORKER" in
                        absent) exit 1 ;;
                        wrong-hostname-label) printf '%s' '{"items":[]}' ;;
                        *) printf '%s' '{"items":[{"metadata":{"name":"worker-27"},"status":{"conditions":[{"type":"Ready","status":"True"}],"allocatable":{"cpu":"4000m"}}}]}' ;;
                    esac
                    ;;
                *" get pvc "*)
                    if [ -n "${BOOTSTRAP_STATE:-}" ]; then
                        if [ -s "$APPLIED" ]; then
                            printf '%s' '{"status":{"phase":"Bound"},"spec":{"volumeName":"bog-84-workload"}}'
                        elif [ "$BOOTSTRAP_STATE" = Pending ]; then
                            printf '%s' "$PENDING_CLAIM"
                        fi
                        exit 0
                    fi
                    [ "$KUBE_CLAIM" != absent ] || exit 1
                    phase=$KUBE_CLAIM
                    if [ "$phase" = wrong-volume ]; then phase=Bound; fi
                    printf '{"status":{"phase":"%s"},"spec":{"volumeName":"workload"}}\\n' "$phase"
                    ;;
                *" get pv "*" --ignore-not-found "*) ;;
                *" get pv "*)
                    if [ "$KUBE_CLAIM" = wrong-volume ]; then
                        printf '%s' '{"spec":{"hostPath":{"path":"/tmp/empty"}}}'
                    else
                        printf '%s' \
                        '{"spec":{"local":{"path":"/srv/bog-84-workload"},"claimRef":{"namespace":"kagent","name":"bog-84-workload"},"nodeAffinity":{"required":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"kubernetes.io/hostname","operator":"In","values":["'"${EXPECTED_WORKER:-bog-linux-01}"'"]}]}]}}}}'
                    fi
                    ;;
                *" get deployment "*" -o json "*)
                    printf '{"spec":{"template":{"spec":{"containers":[{"name":"controller","image":"%s","env":[{"name":"BOG84_WORKLOAD_NODE","value":"%s"}]}]}}}}\\n' "$KUBE_CONTROLLER" "$DEPLOYED_WORKER"
                    ;;
                *" patch --local "*) exec "$REAL_KUBECTL" "$@" ;;
                *" apply --dry-run=server -f - "*) cat > "$STORAGE_DRY_RUN" ;;
                *" apply -f - "*) cat > "$APPLIED" ;;
                *" wait "*) test -s "$APPLIED" ;;
            esac
            """))
        kubectl.chmod(0o755)
        calls = base / "calls"
        digest = "registry.example/kslip@sha256:" + "a" * 64
        command = [str(ROOT / "infrastructure" / "check_bog84_o4_job.sh"), "--rollout", "kagent"]
        for worker, claim, target, controller, expected, patches_controller in (
            ("bog-linux-01", "Bound", "registry.example/kslip:latest", digest, 2, False),
            ("absent", "Bound", digest, digest, 2, False),
            ("wrong-hostname-label", "Bound", digest, digest, 2, False),
            ("bog-linux-01", "absent", digest, digest, 2, False),
            ("bog-linux-01", "Pending", digest, digest, 2, False),
            ("bog-linux-01", "wrong-volume", digest, digest, 2, False),
            ("bog-linux-01", "Bound", digest, "ghcr.io/kslip-dev/kslip:v0.3.1", 2, True),
            ("bog-linux-01", "Bound", digest, digest, 0, True),
        ):
            with self.subTest(worker=worker, claim=claim, target=target, controller=controller):
                calls.write_text("")
                env = dict(os.environ, PATH=f"{base}{os.pathsep}{os.environ['PATH']}",
                           BOG84_KSLIP_IMAGE=target, KUBE_CALLS=str(calls),
                           KUBE_WORKER=worker, KUBE_CLAIM=claim, KUBE_CONTROLLER=controller,
                           DEPLOYED_WORKER="bog-linux-01")
                proc = subprocess.run(command, env=env, capture_output=True, text=True, timeout=5)
                self.assertEqual(proc.returncode, expected, proc.stderr)
                trace = calls.read_text()
                self.assertEqual("patch deployment" in trace, patches_controller, trace)
                if claim == "wrong-volume":
                    self.assertIn("must bind local storage", proc.stderr)
                if patches_controller:
                    self.assertIn(f'"image": "{digest}"', trace)
                    self.assertIn('"value": "bog-linux-01"', trace)
                    self.assertLess(trace.index("get pv "), trace.index("patch deployment"))
                    self.assertLess(trace.index("patch deployment"), trace.index("rollout status"))
                    self.assertLess(trace.index("rollout status"), trace.index("get deployment"))

        stale_worker = subprocess.run(
            [command[0], "--preflight", "kagent"], env=dict(env, DEPLOYED_WORKER="old-worker"),
            capture_output=True, text=True, timeout=5,
        )
        self.assertEqual(stale_worker.returncode, 2, stale_worker.stdout + stale_worker.stderr)
        self.assertIn("Controller workload hostname old-worker differs from expected bog-linux-01", stale_worker.stderr)

        ssh = base / "ssh"
        ssh.write_text(dedent("""\
            #!/bin/sh
            printf 'worker probe %s\\n' "$*" >> "$KUBE_CALLS"
            script=$(cat)
            case "$script" in *bog84_check_density*check_clickhouse*) ;; *) exit 3 ;; esac
            case "$*" in
                *"'--scratch-only'") if [ -n "${REPAIRED:-}" ]; then touch "$REPAIRED"; fi; exit 0 ;;
                *"'--check-scratch'")
                    if [ -n "${REPAIRED:-}" ]; then test -e "$REPAIRED"; exit $?; fi
                    if [ "${SCRATCH_READY:-}" = yes ]; then exit 0; fi ;;
                *"'/opt/tools/clickhouse'")
                    touch "$INSTALLED_COMPARATOR"; exit 0 ;;
                *"'--check-o2'")
                    if [ -n "${INSTALLED_COMPARATOR:-}" ]; then
                        test -e "$INSTALLED_COMPARATOR" && test "$DENSITY_READY" = yes
                        exit $?
                    fi ;;
            esac
            exit "$PROBE_STATUS"
            """))
        ssh.chmod(0o755)
        for image in ("", "registry.example/kslip:latest"):
            for objective in ("o1", "o2", "o4"):
                with self.subTest(managed_preflight=objective, image=image):
                    calls.write_text("")
                    preflight = subprocess.run(
                        [command[0], f"--preflight-{objective}-managed", "kagent"],
                        env=dict(env, BOG84_KSLIP_IMAGE=image, BOG84_RETRY_WORKER_SSH="bench@example.test"),
                        capture_output=True, text=True, timeout=5,
                    )
                    self.assertEqual(preflight.returncode, 2, preflight.stdout + preflight.stderr)
                    self.assertIn("published patched controller image by digest", preflight.stderr)
                    self.assertEqual(calls.read_text(), "")
        for ready, expected in (("0", 0), ("2", 2)):
            with self.subTest(managed_o2_preflight=ready):
                calls.write_text("")
                preflight_env = dict(env, BOG84_RETRY_WORKER_SSH="bench@example.test",
                                     KUBE_CLAIM="Bound", PROBE_STATUS=ready)
                preflight = subprocess.run([command[0], "--preflight-o2-managed", "kagent"],
                                           env=preflight_env, capture_output=True, text=True, timeout=5)
                self.assertEqual(preflight.returncode, expected, preflight.stdout + preflight.stderr)
                trace = calls.read_text()
                self.assertIn("'--check-o2'", trace)
                self.assertIn("get deployment", trace)
                self.assertNotIn("patch deployment", trace)
                if expected:
                    self.assertIn("O2 preflight could not verify worker inputs", preflight.stderr)

        for destination, claim, probe_status, expected in (
            ("", "Bound", 0, 2),
            ("bench@example.test", "Bound", 2, 2),
            ("bench@example.test", "Bound", 0, 0),
        ):
            with self.subTest(destination=destination, claim=claim, probe_status=probe_status):
                calls.write_text("")
                rollout_env = dict(env, BOG84_RETRY_WORKER_SSH=destination, KUBE_CLAIM=claim,
                                   SCRATCH_READY="yes", PROBE_STATUS=str(probe_status))
                proc = subprocess.run([command[0], "--rollout-o2", "kagent"], env=rollout_env,
                                      capture_output=True, text=True, timeout=5)
                self.assertEqual(proc.returncode, expected, proc.stdout + proc.stderr)
                trace = calls.read_text()
                probed = bool(destination) and claim == "Bound"
                self.assertEqual("worker probe" in trace, probed, trace)
                self.assertEqual("patch deployment" in trace, expected == 0, trace)
                if probed:
                    self.assertIn("'BOG84_WORKLOAD_ROOT=/srv/bog-84-workload'", trace)
                    self.assertIn("'--check-o2'", trace)
                    self.assertLess(trace.index("get pv "), trace.index("worker probe"))
                    if expected == 0:
                        self.assertLess(trace.index("worker probe"), trace.index("patch deployment"))
                    else:
                        self.assertIn("O2 rollout could not verify worker inputs", proc.stderr)

        for action, worker_check, ready, expected in (
            ("rollout-o1", "--check-scratch", 2, 2),
            ("rollout-o1", "--check-scratch", 0, 0),
            ("preflight-o1-managed", "--check-scratch", 0, 0),
            ("rollout-o4", "--check-o4", 2, 2),
            ("rollout-o4", "--check-o4", 0, 0),
            ("preflight-o4-managed", "--check-o4", 0, 0),
        ):
            with self.subTest(action=action, probe_status=ready):
                calls.write_text("")
                proc = subprocess.run([command[0], "--" + action, "kagent"],
                                      env=dict(env, BOG84_RETRY_WORKER_SSH="bench@example.test",
                                               SCRATCH_READY="yes" if action == "rollout-o4" else "",
                                               PROBE_STATUS=str(ready)),
                                      capture_output=True, text=True, timeout=5)
                self.assertEqual(proc.returncode, expected, proc.stdout + proc.stderr)
                trace = calls.read_text()
                self.assertIn(f"'{worker_check}'", trace)
                self.assertLess(trace.index("get pv "), trace.index("worker probe"))
                if action.startswith("rollout-") and not expected:
                    self.assertLess(trace.index("worker probe"), trace.index("patch deployment"))
                else:
                    self.assertNotIn("patch deployment", trace)

        repair_env = dict(env, BOG84_RETRY_WORKER_SSH="bench@example.test", PROBE_STATUS="0",
                          REPAIRED=str(base / "repaired"))
        for objective, check in (("o1", "--check-scratch"), ("o2", "--check-o2"), ("o4", "--check-o4")):
            with self.subTest(repair_managed=objective):
                repaired = Path(repair_env["REPAIRED"])
                repaired.unlink(missing_ok=True)
                calls.write_text("")
                result = subprocess.run([command[0], f"--rollout-{objective}", "kagent"],
                                        env=repair_env, capture_output=True, text=True, timeout=5)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertTrue(repaired.exists())
                trace = calls.read_text()
                self.assertLess(trace.index("get pv "), trace.index("'--scratch-only'"))
                self.assertLess(trace.index("'--scratch-only'"), trace.rindex("'--check-scratch'"))
                if objective != "o1":
                    self.assertLess(trace.rindex("'--check-scratch'"), trace.index(f"'{check}'"))
                self.assertLess(trace.rindex(f"'{check}'"), trace.index("patch deployment"))

        if real_kubectl := shutil.which("kubectl"):
            applied, dry_run = base / "applied", base / "storage-dry-run"
            storage = subprocess.run([command[0], "--storage-o4", "kagent"], check=True,
                                     capture_output=True, text=True, timeout=5)
            volume, claim = json.loads(storage.stdout)["items"]
            pending = dict(claim, status={"phase": "Pending"})
            for objective, check in (("o1", "--check-scratch"), ("o2", "--check-o2"), ("o4", "--check-o4")):
                for state, objects in (("absent", [volume, claim]), ("Pending", [volume])):
                    with self.subTest(managed=objective, claim=state):
                        calls.write_text("")
                        Path(repair_env["REPAIRED"]).unlink(missing_ok=True)
                        result = subprocess.run([command[0], f"--rollout-{objective}", "kagent"], env=dict(
                            repair_env, BOOTSTRAP_STATE=state, PENDING_CLAIM=json.dumps(pending),
                            APPLIED=str(applied), STORAGE_DRY_RUN=str(dry_run), REAL_KUBECTL=real_kubectl,
                        ), capture_output=True, text=True, timeout=5)
                        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                        self.assertEqual(json.loads(applied.read_text())["items"], objects)
                        self.assertEqual(applied.read_text(), dry_run.read_text())
                        trace = calls.read_text()
                        self.assertLess(trace.index("apply --dry-run"), trace.index("'--scratch-only'"))
                        self.assertLess(trace.index("'--scratch-only'"), trace.index("apply -f"))
                        self.assertLess(trace.index("wait --for"), trace.index(f"'{check}'"))
                        self.assertLess(trace.index(f"'{check}'"), trace.index("patch deployment"))
                        applied.unlink()

        installed = base / "installed-clickhouse"
        for density_ready, expected in (("no", 2), ("yes", 0)):
            with self.subTest(density_ready=density_ready):
                installed.unlink(missing_ok=True)
                calls.write_text("")
                result = subprocess.run(
                    [command[0], "--rollout-o2", "kagent"],
                    env=dict(repair_env, KUBE_CLAIM="Bound", INSTALLED_COMPARATOR=str(installed),
                             DENSITY_READY=density_ready, BOG84_RETRY_CLICKHOUSE_SOURCE="/opt/tools/clickhouse"),
                    capture_output=True, text=True, timeout=5,
                )
                self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
                self.assertTrue(installed.exists())
                trace = calls.read_text()
                self.assertLess(trace.index("'--check-o2'"), trace.index("'/opt/tools/clickhouse'"))
                self.assertLess(trace.index("'/opt/tools/clickhouse'"), trace.rindex("'--check-o2'"))
                if expected:
                    self.assertIn("O2 rollout could not verify worker inputs", result.stderr)
                    self.assertNotIn("patch deployment", trace)
                else:
                    self.assertLess(trace.rindex("'--check-o2'"), trace.index("patch deployment"))

        worker = "benchmark-worker"
        for deployed_worker, expected in ((worker, 0), ("wrong-worker", 2)):
            with self.subTest(deployed_worker=deployed_worker):
                calls.write_text("")
                env = dict(os.environ, PATH=f"{base}{os.pathsep}{os.environ['PATH']}",
                           BOG84_KSLIP_IMAGE=digest, BOG84_WORKLOAD_NODE=worker,
                           EXPECTED_WORKER=worker, DEPLOYED_WORKER=deployed_worker,
                           KUBE_CALLS=str(calls), KUBE_WORKER=worker,
                           KUBE_CLAIM="Bound", KUBE_CONTROLLER=digest)
                result = subprocess.run(command, env=env, capture_output=True, text=True, timeout=5)
                self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
                trace = calls.read_text()
                self.assertIn("patch deployment/kslip-controller --type=strategic", trace)
                self.assertIn(f'"value": "{worker}"', trace)
                self.assertIn(f'"image": "{digest}"', trace)
                self.assertLess(trace.index("get pv "), trace.index("patch deployment"))
                if expected:
                    self.assertIn("differs from expected benchmark-worker", result.stderr)

    def test_bog84_o1_intake_workspace_qualification(self):
        registry = journeys.load_registry(ROOT / "journeys")
        base = Path(self.tmp.name).resolve()
        managed = base / "managed"
        managed.mkdir()
        work = base / "work"
        work.mkdir()
        cloud = base / "local-ssd"
        cloud.mkdir()
        smoke = dedent("""
            import runpy
            import sys
            from pathlib import Path
            from unittest.mock import patch

            filesystem, script, *args = sys.argv[1:]
            sys.path.insert(0, str(Path(script).parent))
            import bench

            sys.argv = [script, *args]
            with (
                patch.object(bench, "shell", return_value=filesystem.encode()),
                patch.object(bench, "cpus"),
                patch.object(bench, "mixed", side_effect=RuntimeError("reached intake setup")),
            ):
                runpy.run_path(script, run_name="__main__")
            """)
        run = subprocess.run
        absent = work / "absent"
        for run_uid, host, configured, mount, filesystem, root, expected, tmpdir in (
            ("job", "", "", absent, "ext4", work, "reached intake setup", ""),
            ("job", "", "", absent, "overlay", work, f"{work} is overlay", ""),
            ("job", "", "", absent, "ext4", managed, "reached intake setup", str(managed)),
            ("job", "", "", absent, "overlay", managed, f"{managed} is overlay", str(managed)),
            ("job", "", "", managed, "overlay", managed, f"{managed} is overlay", ""),
            ("job", "", "", managed, "ext4", managed, "reached intake setup", ""),
            ("job", "", str(cloud), absent, "ext4", cloud, "reached intake setup", ""),
            ("", "", "", absent, "ext4", work, "reached intake setup", ""),
            ("", "bog-linux-01", str(cloud), managed, "overlay", cloud, f"{cloud} is overlay", ""),
            ("job", "gcp-us-central1", "", managed, "ext4", None, "requires the provisioned Local SSD workspace", ""),
            ("job", "gcp-us-central1", str(cloud), managed, "xfs", cloud, "reached intake setup", ""),
        ):
            with self.subTest(run_uid=run_uid, host=host, configured=configured, mount=mount, filesystem=filesystem):
                def start_child(command, **kwargs):
                    self.assertEqual(kwargs["env"]["SLIPWAY_PARAM_BOG84_HOST"], host or "bog-linux-01")
                    if root:
                        self.assertEqual(Path(kwargs["cwd"]).parent, root)
                        self.assertEqual(kwargs["env"]["SLIPWAY_PARAM_BOG84_WORKDIR"], kwargs["cwd"])
                    return run([*command[:2], "-c", smoke, filesystem, *command[2:]], **kwargs)

                with patch.dict(os.environ, {"BOG84_O4_WORKLOAD": str(absent) if tmpdir else "", "TMPDIR": tmpdir,
                                             "GOTMPDIR": "", "TMP": "", "TEMP": "",
                                             "SLIPWAY_RUN_UID": "",
                                             "KSLIP_RUN_UID": run_uid,
                                             "SLIPWAY_PARAM_BOG84_HOST": "",
                                             "SLIPWAY_PARAM_BOG84_WORKDIR": "",
                                             "KSLIP_PARAM_BOG84_HOST": host,
                                             "KSLIP_PARAM_BOG84_WORKDIR": configured}), \
                     patch.object(journeys, "BOG84_WORKLOAD_MOUNT", mount), \
                     patch.object(journeys, "BOG84_WORKER_SCRATCH", absent), \
                     patch.object(journeys, "BOG84_DEFAULT_TMP", absent), \
                     patch.object(journeys, "BOG84_VAR_TMP", absent), \
                     patch.object(journeys.subprocess, "check_output", return_value=filesystem) as probe, \
                     patch.object(journeys.subprocess, "run", side_effect=start_child) as child:
                    [result] = journeys.run_journeys([journeys.BOG84_INTAKE], registry, self.binary,
                                                     timeout=3, work=work)
                self.assertEqual(result["status"], "infra_error", result)
                self.assertIn(expected, result["diagnostic"])
                probed = [root] if host != "gcp-us-central1" and root else []
                if filesystem == "overlay":
                    if configured:
                        probed.extend((mount, work))
                    elif root != work:
                        probed.append(work)
                self.assertEqual([Path(call.args[0][-1]) for call in probe.call_args_list], probed)
                if filesystem == "overlay":
                    child.assert_not_called()
                    self.assertIn("bog-84-workload claim", result["diagnostic"])
                    self.assertEqual(journeys.summarize([result])[0], 2)
                else:
                    child.assert_called_once()

    def test_bog84_o1_intake_can_use_default_ext4_tmp_when_managed_temp_is_overlay(self):
        base = Path(self.tmp.name).resolve()
        work = base / "work"
        work.mkdir()
        with patch.dict(os.environ, {"KSLIP_RUN_UID": "benchmark-job", "TMPDIR": str(work)}, clear=True), \
             patch.object(journeys, "BOG84_WORKLOAD_MOUNT", base / "absent"), \
             patch.object(journeys, "BOG84_WORKER_SCRATCH", base / "absent"), \
             patch.object(journeys, "BOG84_DEFAULT_TMP", base), \
             patch.object(journeys.subprocess, "check_output", side_effect=["overlay", "ext4"]) as probe:
            with journeys.bog84_intake_workspace(work) as scratch:
                self.assertEqual(Path(scratch).parent, base)
            self.assertFalse(Path(scratch).exists())
        self.assertEqual([call.args[0][-1] for call in probe.call_args_list], [str(work), str(base)])

    def test_bog84_o1_intake_recovers_from_stale_workload_alias(self):
        mount = Path(self.tmp.name).resolve()
        env = {"KSLIP_RUN_UID": "benchmark-job", "BOG84_O4_WORKLOAD": str(mount / "absent")}
        with patch.dict(os.environ, env, clear=True), \
             patch.object(journeys, "BOG84_WORKLOAD_MOUNT", mount), \
             patch.object(journeys.subprocess, "check_output", return_value="ext4"):
            with journeys.bog84_intake_workspace() as scratch:
                self.assertEqual(Path(scratch).parent, mount)

    def test_bog84_o1_intake_tries_managed_scratch_after_unwritable_mount(self):
        mount = Path(self.tmp.name).resolve() / "mount"
        mount.mkdir()
        create = tempfile.TemporaryDirectory

        def create_scratch(*, prefix, dir):
            if dir == mount:
                raise PermissionError("mount is read-only")
            return create(prefix=prefix, dir=dir)

        env = {"SLIPWAY_RUN_UID": "benchmark-job", "BOG84_O4_WORKLOAD": str(mount), "TMPDIR": str(mount.parent)}
        with patch.dict(os.environ, env, clear=True), \
             patch.object(journeys.tempfile, "TemporaryDirectory", side_effect=create_scratch), \
             patch.object(journeys.subprocess, "check_output", return_value="ext4"):
            with journeys.bog84_intake_workspace() as scratch:
                self.assertEqual(Path(scratch).parent, mount.parent)
            with patch.dict(os.environ, {"SLIPWAY_PARAM_BOG84_WORKDIR": str(mount)}):
                with self.assertRaisesRegex(ValueError, "mount is read-only"):
                    journeys.bog84_intake_workspace()

    @unittest.skipUnless(os.environ.get("BOG84_NATIVE_SMOKE") == "1",
                         "requires the qualified Linux ext4 runner with four CPUs")
    def test_bog84_native_cpu_and_workspace_smoke(self):
        self.check_bog84_workload_setup((("native", 0),), native=True)

    @unittest.skipUnless(os.environ.get("BOG84_NATIVE_SMOKE") == "1",
                         "requires the qualified Linux ext4 runner with four CPUs")
    def test_bog84_native_o4_reaches_intake_and_raw_search_setup(self):
        self.check_bog84_workload_setup((("native", 0),), native=True,
                                       selected_ids=sorted(journeys.BOG84_O4_JOURNEYS),
                                       job_env={"KSLIP_PARAM_BOG84_WORKDIR": "/bog-workload"})

    @unittest.skipUnless(os.environ.get("BOG84_NATIVE_SMOKE") == "1",
                         "requires the qualified Linux ext4 runner with four CPUs")
    def test_bog84_native_o4_uses_ext4_verifier_workspace_without_pvc(self):
        self.check_bog84_workload_setup((("native", 0),), native=True,
                                       selected_ids=sorted(journeys.BOG84_O4_JOURNEYS),
                                       job_env={"TMP": "", "TEMP": ""}, managed_workdir=True)

    @unittest.skipUnless(os.environ.get("BOG84_NATIVE_SMOKE") == "1",
                         "requires the qualified Linux runner with four CPUs")
    def test_bog84_native_o2_journeys_reach_comparison_and_archive_setup(self):
        self.check_bog84_workload_setup((("native", 0),), native=True,
                                       selected_ids=[journeys.BOG84_RAW_SEARCH])
        self.check_bog84_density_launch(provision=True)

    @unittest.skipUnless(os.environ.get("BOG84_NATIVE_SMOKE") == "1",
                         "requires the qualified Linux ext4 runner with four CPUs")
    def test_bog84_native_intake_with_managed_tmpdir(self):
        self.check_bog84_workload_setup((("native", 0),), native=True,
                                       selected_ids=[journeys.BOG84_INTAKE, *sorted(journeys.BOG84_O4_JOURNEYS)],
                                       managed_tmpdir="TMPDIR")

    def test_bog84_o1_j3_reaches_intake_with_managed_tmp(self):
        self.check_bog84_workload_setup((("400000", 4),), selected_ids=[journeys.BOG84_INTAKE],
                                       managed_tmpdir="TMP")

    def test_bog84_o1_j3_reaches_intake_with_unmanaged_tmp(self):
        self.check_bog84_workload_setup((("400000", 4),), selected_ids=[journeys.BOG84_INTAKE],
                                       job_env={"KSLIP_RUN_UID": "", "SLIPWAY_RUN_UID": ""},
                                       managed_tmpdir="TMP")

    def test_bog84_o1_j3_reaches_intake_with_ext4_runner_fallback(self):
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        for fallback in ("BOG84_WORKER_SCRATCH", "BOG84_VAR_TMP"):
            with self.subTest(fallback=fallback):
                self.check_bog84_workload_setup(
                    (("native", 0),) if native else (("400000", 4),),
                    native=native, selected_ids=[journeys.BOG84_INTAKE],
                    job_env={"BOG84_O4_WORKLOAD": "", "TMPDIR": "", "TMP": "", "TEMP": "",
                             "SLIPWAY_PARAM_ARTIFACT_DIR": "", "KSLIP_PARAM_ARTIFACT_DIR": ""},
                    fallback=fallback,
                )

    def test_bog84_o1_j3_uses_ext4_tmpdir_after_stale_workdir(self):
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        self.check_bog84_workload_setup(
            (("native", 0),) if native else (("400000", 4),), native=native,
            selected_ids=[journeys.BOG84_INTAKE], managed_tmpdir="TMPDIR",
            job_env={"KSLIP_PARAM_BOG84_WORKDIR": str(Path(self.tmp.name) / "retired-worker")},
        )

    def test_bog84_o1_j3_uses_standard_worker_scratch_after_custom_root_relocation(self):
        base = Path(self.tmp.name).resolve()
        retired_root = base / "retired-worker"
        mountinfo = base / "mountinfo"
        mountinfo.write_text("31 22 8:1 / / rw - ext4 /dev/sda1 rw\n")
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        with patch.object(journeys, "LINUX_MOUNTINFO", mountinfo):
            self.check_bog84_workload_setup(
                (("native", 0),) if native else (("400000", 4),), native=native,
                selected_ids=[journeys.BOG84_INTAKE], fallback="BOG84_WORKER_SCRATCH",
                job_env={"KSLIP_PARAM_BOG84_WORKLOAD_ROOT": str(retired_root),
                         "KSLIP_PARAM_BOG84_WORKDIR": str(retired_root / "scratch"),
                         "BOG84_O4_WORKLOAD": "", "TMPDIR": "", "GOTMPDIR": "", "TMP": "", "TEMP": "",
                         "SLIPWAY_PARAM_ARTIFACT_DIR": "", "KSLIP_PARAM_ARTIFACT_DIR": ""},
            )

    def test_bog84_o1_j3_reaches_frozen_entrypoint_after_existing_overlay_override(self):
        overlay = Path(self.tmp.name).resolve() / "retained"
        overlay.mkdir()
        for settings in ({"managed_tmpdir": "TMPDIR"}, {"managed_workdir": True}, {"managed_artifact_dir": True}):
            with self.subTest(settings=settings):
                self.check_bog84_workload_setup(
                    (("400000", 4),), selected_ids=[journeys.BOG84_INTAKE],
                    job_env={"KSLIP_PARAM_BOG84_WORKDIR": str(overlay)}, **settings,
                )

    def test_bog84_o1_j3_reaches_frozen_entrypoint_after_tmpfs_override(self):
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        stale = Path("/dev/shm") if native else Path(self.tmp.name).resolve() / "retained"
        if not native:
            stale.mkdir()
        self.check_bog84_workload_setup(
            (("native", 0),) if native else (("400000", 4),), native=native,
            selected_ids=[journeys.BOG84_INTAKE], managed_tmpdir="TMPDIR",
            job_env={"KSLIP_PARAM_BOG84_WORKDIR": str(stale)}, unqualified_filesystem="tmpfs",
        )

    def test_bog84_o1_j3_rejects_overlay_tmpdir_after_stale_workdir(self):
        root = Path(self.tmp.name).resolve()
        tmpdir = root / "overlay"
        tmpdir.mkdir()
        self.check_bog84_overlay_preflight([journeys.BOG84_INTAKE], {
            "KSLIP_PARAM_MODE": "journeys",
            "KSLIP_PARAM_BOG84_WORKDIR": str(root / "retired-worker"),
            "TMPDIR": str(tmpdir),
        }, expected_overlay=tmpdir)

    def test_bog84_o1_j3_reaches_intake_with_custom_worker_scratch(self):
        self.check_bog84_workload_setup(
            (("400000", 4),), selected_ids=[journeys.BOG84_INTAKE], worker_layout=True,
        )

    def test_bog84_local_intake_uses_ext4_artifact_mount_when_workload_mount_is_missing(self):
        self.check_bog84_workload_setup((("400000", 4),),
                                       selected_ids=[journeys.BOG84_INTAKE, "bog/8.4/O4/J1"],
                                       managed_artifact_dir=True)

    def test_bog84_local_intake_rejects_overlay_artifact_mount(self):
        artifact = Path(self.tmp.name).resolve()
        env = {"SLIPWAY_RUN_UID": "benchmark-job", "SLIPWAY_PARAM_ARTIFACT_DIR": str(artifact)}
        with patch.dict(os.environ, env, clear=True), \
             patch.object(journeys, "BOG84_WORKLOAD_MOUNT", artifact / "absent"), \
             patch.object(journeys.subprocess, "check_output", return_value="overlay"):
            with self.assertRaisesRegex(ValueError, "requires writable ext4 workspace") as error:
                journeys.bog84_intake_workspace()
        self.assertIn(f"{artifact} is overlay", str(error.exception))

    @unittest.skipUnless(os.environ.get("BOG84_NATIVE_SMOKE") == "1",
                         "requires the qualified Linux ext4 runner with four CPUs")
    def test_bog84_native_intake_with_managed_tmp(self):
        self.check_bog84_workload_setup((("native", 0),), native=True, selected_ids=[journeys.BOG84_INTAKE],
                                       managed_tmpdir="TMP")

    @unittest.skipUnless(os.environ.get("BOG84_NATIVE_SMOKE") == "1",
                         "requires the qualified Linux ext4 runner with four CPUs")
    def test_bog84_native_intake_with_managed_workdir(self):
        self.check_bog84_workload_setup((("native", 0),), native=True,
                                       selected_ids=[journeys.BOG84_INTAKE], managed_workdir=True)

    def test_bog84_o1_j3_uses_controller_workspace_parameter(self):
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        self.check_bog84_workload_setup(
            (("native", 0),) if native else (("400000", 4),),
            native=native, selected_ids=[journeys.BOG84_INTAKE],
            job_env={"KSLIP_PARAM_BOG84_WORKDIR": "/bog-workload",
                     "BOG84_O4_WORKLOAD": "", "TMPDIR": "", "TMP": "", "TEMP": ""},
        )

    def test_bog84_o1_j3_uses_alternate_claim_mount_when_controller_mount_is_missing(self):
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        mount = Path(self.tmp.name).resolve() / "workload"
        self.check_bog84_workload_setup(
            (("native", 0),) if native else (("400000", 4),),
            native=native, selected_ids=[journeys.BOG84_INTAKE],
            job_env={"KSLIP_PARAM_BOG84_WORKDIR": str(mount / "absent")},
        )

    def test_bog84_o1_j3_rejects_overlay_at_alternate_claim_mount(self):
        root = Path(self.tmp.name).resolve()
        self.check_bog84_overlay_preflight([journeys.BOG84_INTAKE], {
            "KSLIP_PARAM_MODE": "journeys", "KSLIP_PARAM_BOG84_WORKDIR": str(root / "unmounted"),
            "BOG84_O4_WORKLOAD": str(root),
        }, expected_overlay=root)

    def test_bog84_o4_journeys_execute_with_managed_ext4_scratch(self):
        ids = sorted(journeys.BOG84_O4_JOURNEYS)
        self.check_bog84_workload_setup((("100000", 4), ("400000", 4)),
                                       selected_ids=ids, managed_tmpdir="TMPDIR")
        self.check_bog84_workload_setup((("400000", 4),),
                                       selected_ids=ids, managed_artifact_dir=True)

    def test_bog84_o4_journeys_use_ext4_go_scratch_when_tmpdir_is_unqualified(self):
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        self.check_bog84_workload_setup(
            (("native", 0),) if native else (("400000", 4),),
            selected_ids=sorted(journeys.BOG84_O4_JOURNEYS), native=native, managed_tmpdir="GOTMPDIR",
        )

    def test_bog84_o4_uses_ext4_go_scratch_when_controller_mount_is_missing(self):
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        missing = Path(self.tmp.name).resolve() / "missing-controller-mount"
        for workdir in (missing, missing / "old-scratch"):
            with self.subTest(workdir=workdir):
                self.check_bog84_workload_setup(
                    (("native", 0),) if native else (("400000", 4),),
                    selected_ids=sorted(journeys.BOG84_O4_JOURNEYS), native=native, managed_tmpdir="GOTMPDIR",
                    default_mount=missing, job_env={"KSLIP_PARAM_BOG84_WORKDIR": str(workdir)},
                )

    def test_bog84_o4_uses_mounted_workload_with_overlay_verifier_workspace(self):
        self.check_bog84_workload_setup(
            (("400000", 4),), selected_ids=sorted(journeys.BOG84_O4_JOURNEYS),
        )

    def test_bog84_o4_recovers_stale_native_workdir_without_claim_mount(self):
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        stale = Path(self.tmp.name).resolve() / "retired-scratch"
        self.check_bog84_workload_setup(
            (("native", 0),) if native else (("400000", 4),), native=native,
            selected_ids=sorted(journeys.BOG84_O4_JOURNEYS), fallback="BOG84_WORKER_SCRATCH",
            job_env={"BOG84_O4_WORKLOAD": "", "KSLIP_PARAM_BOG84_WORKDIR": str(stale)},
        )

    def test_bog84_o4_reaches_both_journeys_from_standard_ext4_scratch_after_stale_override(self):
        root = Path(self.tmp.name).resolve()
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        unqualified = Path("/dev/shm") if native else root / "overlay"
        if not native:
            unqualified.mkdir()
        dangling = root / "dangling"
        dangling.symlink_to(root / "retired-worker", target_is_directory=True)
        for override in (unqualified, dangling):
            with self.subTest(override=override):
                self.check_bog84_workload_setup(
                    (("native", 0),) if native else (("400000", 4),),
                    native=native, selected_ids=sorted(journeys.BOG84_O4_JOURNEYS),
                    fallback="BOG84_VAR_TMP", job_env={
                        "BOG84_O4_WORKLOAD": "", "KSLIP_PARAM_BOG84_WORKDIR": str(override),
                        "TMPDIR": str(unqualified), "GOTMPDIR": "", "TMP": "", "TEMP": "",
                        "SLIPWAY_PARAM_ARTIFACT_DIR": "", "KSLIP_PARAM_ARTIFACT_DIR": "",
                    },
                )

    def test_bog84_o4_enters_both_frozen_journeys_from_full_workload_mount(self):
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        for mount_alias in ("BOG84_O4_WORKLOAD", None):
            with self.subTest(mount_alias=mount_alias):
                self.check_bog84_workload_setup(
                    (("native", 0),) if native else (("400000", 4),), native=native,
                    selected_ids=sorted(journeys.BOG84_O4_JOURNEYS), worker_layout=True,
                    worker_root_env=mount_alias, standard_mount=mount_alias is None,
                )

    def test_bog84_o4_controller_workdir_can_name_the_full_claim(self):
        mount = Path(self.tmp.name).resolve() / "workload"
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        self.check_bog84_workload_setup(
            (("native", 0),) if native else (("400000", 4),), native=native,
            selected_ids=sorted(journeys.BOG84_O4_JOURNEYS), worker_layout=True,
            worker_root_env=None, standard_mount=True,
            job_env={"KSLIP_PARAM_BOG84_WORKDIR": str(mount)},
        )

    def test_bog84_o4_workdir_only_finds_scratch_and_clickhouse(self):
        claim = Path(self.tmp.name).resolve() / "workload"
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        for workdir in (claim, claim / "scratch"):
            with self.subTest(workdir=workdir):
                self.check_bog84_workload_setup(
                    (("native", 0),) if native else (("400000", 4),), native=native,
                    selected_ids=sorted(journeys.BOG84_O4_JOURNEYS), worker_layout=True,
                    worker_root_env=None, job_env={"KSLIP_PARAM_BOG84_WORKDIR": str(workdir)},
                )

    def test_bog84_o4_reaches_workload_setup_with_explicit_ext4_and_no_workload_alias(self):
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        self.check_bog84_workload_setup(
            (("native", 0),) if native else (("400000", 4),),
            native=native, selected_ids=sorted(journeys.BOG84_O4_JOURNEYS),
            job_env={"BOG84_O4_WORKLOAD": "", "TMPDIR": "", "KSLIP_PARAM_BOG84_WORKDIR": "/bog-workload"},
        )

    def test_bog84_o4_missing_mount_and_overlay_report_both_infrastructure_errors(self):
        base = Path(self.tmp.name)
        absent = base / "missing"
        ids = sorted(journeys.BOG84_O4_JOURNEYS)
        registry = journeys.load_registry()
        env = {"KSLIP_RUN_UID": "unprovisioned-job", "GOTMPDIR": str(base),
               "KSLIP_PARAM_BOG84_WORKDIR": str(absent / "old-scratch")}
        with patch.dict(os.environ, env, clear=True), \
             patch.object(journeys, "BOG84_WORKLOAD_MOUNT", absent), \
             patch.object(journeys, "BOG84_WORKER_SCRATCH", absent), \
             patch.object(journeys, "BOG84_DEFAULT_TMP", base), \
             patch.object(journeys, "BOG84_VAR_TMP", base), \
             patch.object(journeys.subprocess, "check_output", return_value="overlay"), \
             patch.object(journeys.subprocess, "run") as launch:
            results = journeys.run_journeys(ids, registry, self.binary, work=base)
        launch.assert_not_called()
        self.assertEqual([result["name"] for result in results], ids)
        self.assertEqual([result["status"] for result in results], ["infra_error", "infra_error"])
        code, diagnostic = journeys.summarize(results)
        self.assertEqual(code, 2)
        for journey_id in ids:
            self.assertIn(f"{journey_id}: harness error: cannot create journey workspace", diagnostic)
        self.assertIn("requires writable ext4 workspace", diagnostic)

    def test_bog84_o4_uses_standard_workload_mount_without_aliases(self):
        self.check_bog84_workload_setup(
            (("400000", 4),), selected_ids=sorted(journeys.BOG84_O4_JOURNEYS),
            job_env={"BOG84_O4_WORKLOAD": "", "TMPDIR": "", "TMP": "", "TEMP": ""},
            standard_mount=True,
        )

    def test_bog84_o4_recovers_when_configured_claim_root_has_moved(self):
        stale = Path(self.tmp.name).resolve() / "previous-workload-mount"
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        self.check_bog84_workload_setup(
            (("native", 0),) if native else (("400000", 4),), native=native,
            selected_ids=sorted(journeys.BOG84_O4_JOURNEYS), standard_mount=True,
            job_env={"BOG84_O4_WORKLOAD": str(stale), "KSLIP_PARAM_BOG84_WORKDIR": str(stale)},
        )
        self.assertFalse(stale.exists())

    def test_bog84_o4_recovers_default_claim_bind_after_custom_worker_move(self):
        base = Path(self.tmp.name).resolve()
        target = base / "destination-claim"
        mountinfo = base / "mountinfo"
        mountinfo.write_text(f"31 22 8:1 /bog-84-workload {target} rw - ext4 /dev/sda1 rw\n")
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        with patch.object(journeys, "LINUX_MOUNTINFO", mountinfo):
            self.check_bog84_workload_setup(
                (("native", 0),) if native else (("400000", 4),), native=native,
                selected_ids=sorted(journeys.BOG84_O4_JOURNEYS), workload=target,
                worker_layout=True, worker_root_env=None, default_mount=base / "missing-mount",
                job_env={"KSLIP_PARAM_BOG84_WORKLOAD_ROOT": str(base / "former-claim"),
                         "KSLIP_PARAM_BOG84_WORKDIR": str(base / "missing-mount"),
                         "KSLIP_PARAM_BOG84_CLICKHOUSE": "/bog-tools/clickhouse"},
            )

    def test_bog84_o4_reaches_both_workloads_after_scratch_subpath_remount(self):
        mount = Path(self.tmp.name).resolve() / "workload"
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        self.check_bog84_workload_setup(
            (("native", 0),) if native else (("400000", 4),), native=native,
            selected_ids=sorted(journeys.BOG84_O4_JOURNEYS),
            job_env={"BOG84_O4_WORKLOAD": "", "TMPDIR": "", "GOTMPDIR": "", "TMP": "", "TEMP": "",
                     "KSLIP_PARAM_BOG84_WORKDIR": str(mount / "scratch")},
            standard_mount=True,
        )
        self.assertFalse((mount / "scratch").exists())

    def test_bog84_o4_launches_from_a_relocated_parent_bind_mount(self):
        base = Path(self.tmp.name).resolve()
        mountinfo = base / "mountinfo"
        mountinfo.write_text(f"31 22 8:1 /srv {base} rw - ext4 /dev/sda1 rw\n")
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        with patch.object(journeys, "LINUX_MOUNTINFO", mountinfo):
            self.check_bog84_workload_setup(
                (("native", 0),) if native else (("400000", 4),), native=native,
                selected_ids=sorted(journeys.BOG84_O4_JOURNEYS),
                worker_layout=True, worker_root_env=None,
                job_env={"KSLIP_PARAM_BOG84_WORKLOAD_ROOT": "/srv/workload",
                         "KSLIP_PARAM_BOG84_CLICKHOUSE": "/bog-tools/clickhouse"},
            )

    def test_bog84_o4_launches_from_a_relocated_filesystem_root(self):
        base = Path(self.tmp.name).resolve()
        mountinfo = base / "mountinfo"
        mountinfo.write_text(f"31 22 8:1 / {base} rw - ext4 /dev/sda1 rw\n")
        missing = base / "missing-controller-mount"
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        with patch.object(journeys, "LINUX_MOUNTINFO", mountinfo):
            self.check_bog84_workload_setup(
                (("native", 0),) if native else (("400000", 4),), native=native,
                selected_ids=sorted(journeys.BOG84_O4_JOURNEYS),
                worker_layout=True, worker_root_env=None, default_mount=missing,
                job_env={"KSLIP_PARAM_BOG84_WORKLOAD_ROOT": "/srv/workload",
                         "KSLIP_PARAM_BOG84_WORKDIR": str(missing),
                         "KSLIP_PARAM_BOG84_CLICKHOUSE": "/bog-tools/clickhouse"},
            )

    def test_bog84_o4_launches_from_a_run_scoped_scratch_bind(self):
        base = Path(self.tmp.name).resolve()
        missing = base / "missing-controller-mount"
        mountinfo = base / "mountinfo"
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        for root, target in (
            ("/bog-84-workload/scratch/run-7071", base / "private scratch"),
            ("/scratch/run-7071", base / "volume-subpaths/bog-84-workload/verify/0"),
        ):
            with self.subTest(root=root), patch.object(journeys, "LINUX_MOUNTINFO", mountinfo):
                escaped_target = str(target).replace(" ", r"\040")
                mountinfo.write_text(f"31 22 8:1 {root} {escaped_target} rw - ext4 /dev/sda1 rw\n")
                self.check_bog84_workload_setup(
                    (("native", 0),) if native else (("400000", 4),),
                    native=native, selected_ids=sorted(journeys.BOG84_O4_JOURNEYS),
                    default_mount=missing, workload=target,
                    job_env={"KSLIP_PARAM_BOG84_WORKDIR": str(missing), "BOG84_O4_WORKLOAD": "",
                             "TMPDIR": "", "GOTMPDIR": "", "TMP": "", "TEMP": "",
                             "SLIPWAY_PARAM_ARTIFACT_DIR": "", "KSLIP_PARAM_ARTIFACT_DIR": ""},
                )

    def test_bog84_o4_recovers_stale_workdir_below_workload_root(self):
        root = Path(self.tmp.name).resolve() / "workload"
        stale = root / "retired-scratch"
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        self.check_bog84_workload_setup(
            (("native", 0),) if native else (("400000", 4),), native=native,
            selected_ids=sorted(journeys.BOG84_O4_JOURNEYS), worker_layout=True,
            worker_root_env="KSLIP_PARAM_BOG84_WORKLOAD_ROOT",
            job_env={"KSLIP_PARAM_BOG84_WORKDIR": str(stale)},
        )
        self.assertFalse(stale.exists())

    def test_bog84_o4_reaches_workload_setup_with_provisioned_worker_root(self):
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        self.check_bog84_workload_setup(
            (("native", 0),) if native else (("400000", 4),), native=native,
            selected_ids=sorted(journeys.BOG84_O4_JOURNEYS), worker_layout=True,
        )

    def test_bog84_o4_uses_worker_root_from_job_parameters(self):
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        for prefix in ("KSLIP", "SLIPWAY"):
            with self.subTest(prefix=prefix):
                self.check_bog84_workload_setup(
                    (("native", 0),) if native else (("400000", 4),),
                    native=native, selected_ids=sorted(journeys.BOG84_O4_JOURNEYS),
                    worker_layout=True, worker_root_env=f"{prefix}_PARAM_BOG84_WORKLOAD_ROOT",
                )

    def test_bog84_o4_uses_configured_worker_tree_when_default_mount_is_missing(self):
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        missing_mount = Path(self.tmp.name).resolve() / "workload" / "scratch" / "absent"
        self.check_bog84_workload_setup(
            (("native", 0),) if native else (("400000", 4),), native=native,
            selected_ids=sorted(journeys.BOG84_O4_JOURNEYS), worker_layout=True,
            worker_root_env="KSLIP_PARAM_BOG84_WORKLOAD_ROOT",
            job_env={"KSLIP_PARAM_BOG84_WORKDIR": str(missing_mount),
                     "KSLIP_PARAM_BOG84_CLICKHOUSE": "/bog-tools/clickhouse"},
        )

    def test_bog84_o4_enters_frozen_journeys_when_default_claim_path_is_overlay(self):
        overlay = Path(self.tmp.name).resolve() / "default-mount"
        overlay.mkdir()
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        for alias in ("BOG84_O4_WORKLOAD", "KSLIP_PARAM_BOG84_WORKLOAD_ROOT"):
            with self.subTest(alias=alias):
                self.check_bog84_workload_setup(
                    (("native", 0),) if native else (("400000", 4),), native=native,
                    selected_ids=sorted(journeys.BOG84_O4_JOURNEYS), worker_layout=True,
                    worker_root_env=alias, default_mount=overlay,
                    job_env={"KSLIP_PARAM_BOG84_WORKDIR": str(overlay),
                             "KSLIP_PARAM_BOG84_CLICKHOUSE": "/bog-tools/clickhouse"},
                )
        self.assertEqual(list(overlay.iterdir()), [])

    def test_bog84_o4_rejects_overlay_on_configured_worker_tree(self):
        root = Path(self.tmp.name).resolve()
        scratch = root / "scratch"
        scratch.mkdir()
        mount = root / "unmounted"
        self.check_bog84_overlay_preflight(sorted(journeys.BOG84_O4_JOURNEYS), {
            "KSLIP_PARAM_MODE": "journeys", "KSLIP_PARAM_BOG84_WORKDIR": str(mount),
            "KSLIP_PARAM_BOG84_WORKLOAD_ROOT": str(root),
        }, expected_overlay=scratch)

    def check_bog84_workload_setup(self, cpu_cases, *, native=False, selected_ids=None, job_env=None,
                                   managed_tmpdir=None, managed_workdir=False, managed_artifact_dir=False,
                                   standard_mount=False, fallback=None, worker_layout=False,
                                   worker_root_env="BOG84_WORKLOAD_ROOT", default_mount=None,
                                   workload=None, unqualified_filesystem="overlay"):
        directory = ROOT / "journeys"
        registry = journeys.load_registry(directory)
        # Run each frozen entry point through CPU qualification and into workload setup.
        smoke = dedent("""
            from contextlib import ExitStack
            import os
            from pathlib import Path
            import runpy
            import sys
            import tempfile
            from unittest.mock import Mock, patch

            limit, affinity_count, script, *args = sys.argv[1:]
            work = Path(args[args.index("--workdir") + 1])
            journey = args[args.index("--journey") + 1]
            assert work.parent == Path(os.environ["EXPECTED_SCRATCH_ROOT"])
            assert os.environ["SLIPWAY_PARAM_BOG84_WORKDIR"] == str(work)
            assert os.environ["GOTMPDIR"] == str(work)
            sys.path.insert(0, str(Path(script).parent))
            import bench
            import search

            def begin_intake(date="default"):
                if journey == "bog/8.4/O1/J3":
                    assert date == "dec03"
                    assert list(work.glob("intake-*")), "O1/J3 did not create its replay directory"
                    assert Path(os.environ["TMPDIR"]) == work == Path(tempfile.gettempdir())
                    raise RuntimeError("O1/J3 reached mixed Loghub intake setup")
                if journey == "bog/8.4/O2/J2":
                    assert date == "default"
                    assert os.environ["SLIPWAY_PARAM_BOG84_CLICKHOUSE"] == os.environ.get(
                        "EXPECTED_CLICKHOUSE", "/bog-tools/clickhouse")
                    assert Path(os.environ["TMPDIR"]) == work == Path(tempfile.gettempdir())
                    row = b'{"ts":"2026-01-02T00:00:00Z","line":"fixture row"}'
                    return [b"\\n".join([row] * 202)] * 1000
                assert date == "dec04"
                assert list(work.glob("load-*")), "J1 did not create its replay directory"
                raise RuntimeError("O4/J1 reached mixed Loghub intake setup")

            def begin_raw_search(args, path, batches, families, *, indexed):
                assert indexed and path == work and len(batches) == 1000
                assert all(len(probes) == 36 for probes in families.values())
                raise RuntimeError("O2/J2 reached indexed raw-search comparison")

            def begin_search(name):
                assert name == "bog-v8.3.0"
                assert Path(os.environ["TMPDIR"]) == work == Path(tempfile.gettempdir())
                assert (work / "k8s").is_dir(), "J2 did not create its first raw-search workspace"
                with patch.object(bench.shutil, "which", side_effect=lambda path: path):
                    assert bench.tool("clickhouse", "SLIPWAY_PARAM_BOG84_CLICKHOUSE") == os.environ.get(
                        "EXPECTED_CLICKHOUSE", "/bog-tools/clickhouse")
                raise RuntimeError("O4/J2 reached raw-search comparator setup")

            quota = Mock()
            quota.exists.return_value = True
            quota.read_text.return_value = f"{limit} 100000"
            native = limit == "native"
            allowed = sorted(os.sched_getaffinity(0)) if native else [2, 4, 6, 8, 10][:int(affinity_count)]
            sys.argv = [script, *args]
            with ExitStack() as cpu_mocks, patch.object(bench, "mixed", side_effect=begin_intake), \
                 patch.object(bench, "bundled", side_effect=begin_search):
                if journey == "bog/8.4/O2/J2":
                    cpu_mocks.enter_context(patch.object(search, "compare_raw", side_effect=begin_raw_search))
                if not native:
                    cpu_mocks.enter_context(patch.object(bench, "Path", return_value=quota))
                    cpu_mocks.enter_context(patch.object(os, "sched_getaffinity", return_value=set(allowed), create=True))
                    affinity = cpu_mocks.enter_context(patch.object(os, "sched_setaffinity", create=True))
                    cpu_mocks.enter_context(patch.object(bench, "shell", return_value=b"ext4"))
                try:
                    runpy.run_path(script, run_name="__main__")
                except SystemExit:
                    if native:
                        assert len(allowed) >= 4
                        assert sorted(os.sched_getaffinity(0)) == allowed[:4]
                        assert os.environ["GOMAXPROCS"] == "4"
                    elif limit == "400000" and len(allowed) >= 4:
                        affinity.assert_called_once_with(0, [2, 4, 6, 8])
                        assert os.environ["GOMAXPROCS"] == "4"
                    else:
                        affinity.assert_not_called()
                    raise
            """)
        outcomes = {"O1/J3": "O1/J3 reached mixed Loghub intake setup",
                    "O2/J2": "O2/J2 reached indexed raw-search comparison",
                    "O4/J1": "O4/J1 reached mixed Loghub intake setup",
                    "O4/J2": "O4/J2 reached raw-search comparator setup"}
        run = subprocess.run
        check_output = subprocess.check_output
        workload = workload or Path(self.tmp.name).resolve() / "workload"
        if worker_layout:
            workload /= "scratch"
        workload.mkdir(parents=True, exist_ok=True)
        ids = selected_ids or [f"bog/8.4/{suffix}" for suffix in outcomes]
        env = {
            "KSLIP_RUN_UID": "benchmark-job",
            "SLIPWAY_PARAM_BOG84_HOST": "bog-linux-01",
            "SLIPWAY_PARAM_BOG84_WORKDIR": "",
            "KSLIP_PARAM_BOG84_WORKDIR": "",
            "SLIPWAY_PARAM_BOG84_CLICKHOUSE": "",
            "KSLIP_PARAM_BOG84_CLICKHOUSE": "/bog-tools/clickhouse",
            # A private test directory stands in for the external volume mount.
            "BOG84_O4_WORKLOAD": "/bog-workload",
            **(job_env or {}),
            "SLIPWAY_PARAM_JOURNEYS": ",".join(ids),
            "EXPECTED_SCRATCH_ROOT": str(workload),
        }
        for name in ("SLIPWAY_PARAM_BOG84_WORKDIR", "KSLIP_PARAM_BOG84_WORKDIR", "BOG84_O4_WORKLOAD", "TMPDIR"):
            if env.get(name) == "/bog-workload":
                env[name] = str(workload)
        if managed_tmpdir:
            env.update(BOG84_O4_WORKLOAD=str(workload / "absent"), TMPDIR="", GOTMPDIR="", TMP="", TEMP="")
            if managed_tmpdir == "GOTMPDIR":
                env["TMPDIR"] = "/dev/shm" if native else str(workload.parent)
            env[managed_tmpdir] = str(workload)
        if managed_workdir:
            env.update(BOG84_O4_WORKLOAD=str(workload / "absent"), TMPDIR="", GOTMPDIR="", TMP="", TEMP="")
        if managed_artifact_dir:
            env.update(BOG84_O4_WORKLOAD="", TMPDIR="", TMP="", TEMP="",
                       SLIPWAY_PARAM_ARTIFACT_DIR="", KSLIP_PARAM_ARTIFACT_DIR=str(workload))
        if worker_layout:
            comparator = workload.parent / "tools" / "clickhouse"
            comparator.parent.mkdir(exist_ok=True)
            comparator.touch(mode=0o755)
            env.update(BOG84_O4_WORKLOAD="",
                       TMPDIR="", TMP="", TEMP="", SLIPWAY_PARAM_ARTIFACT_DIR="", KSLIP_PARAM_ARTIFACT_DIR="",
                       KSLIP_PARAM_BOG84_CLICKHOUSE=(job_env or {}).get("KSLIP_PARAM_BOG84_CLICKHOUSE", ""),
                       EXPECTED_CLICKHOUSE=str(comparator))
            if worker_root_env:
                env[worker_root_env] = str(workload.parent)
        which = shutil.which
        comparator_lookup = (patch.object(shutil, "which", side_effect=lambda name, **kwargs: (
            None if name == "clickhouse" else which(name, **kwargs))) if worker_layout else nullcontext())
        for limit, affinity_count in cpu_cases:
            with self.subTest(quota=limit, affinity_count=affinity_count):
                def start_child(command, **kwargs):
                    if command[0] != sys.executable:
                        return run(command, **kwargs)
                    return run([*command[:2], "-c", smoke, limit, str(affinity_count), *command[2:]], **kwargs)

                def filesystem(command, **kwargs):
                    self.assertEqual(command[:5], ["findmnt", "-n", "-o", "FSTYPE", "--target"])
                    qualified = Path(os.environ["EXPECTED_SCRATCH_ROOT"])
                    if Path(command[-1]) != qualified:
                        return unqualified_filesystem + "\n"
                    return check_output(command, **kwargs) if native else "ext4\n"

                filesystem_probe = (nullcontext() if native and not (fallback or worker_layout) else
                                    patch.object(journeys.subprocess, "check_output", side_effect=filesystem))
                fallback_mount = patch.object(journeys, fallback, workload) if fallback else nullcontext()
                mount = ((workload.parent if worker_layout else workload) if standard_mount
                         else (default_mount if default_mount is not None else workload / "absent"))
                with filesystem_probe, fallback_mount, comparator_lookup, patch.dict(os.environ, env), \
                     patch.object(journeys, "BOG84_WORKLOAD_MOUNT", mount), \
                     patch.object(journeys.subprocess, "run", side_effect=start_child), \
                     patch.object(journeys, "load_registry", return_value=registry), \
                     patch.object(verify, "build", return_value=self.binary), \
                     redirect_stdout(io.StringIO()), patch("sys.stderr", new_callable=io.StringIO):
                    profile_work = Path(tempfile.mkdtemp(prefix="profile-", dir=self.tmp.name))
                    if managed_workdir:
                        os.environ["EXPECTED_SCRATCH_ROOT"] = str(profile_work.resolve())
                    code = journeys.main(profile_work, profile_work, "a" * 40, verify)
                report = json.loads((profile_work / "artifacts" / "result.json").read_text())
                results = report["suites"]
                self.assertEqual(code, 2, results)
                self.assertEqual(report["status"], "infra_error")
                self.assertFalse((profile_work / "passed").exists())
                self.assertEqual([entry["name"] for entry in results], ids)
                for result in results:
                    expected = outcomes[result["name"].removeprefix("bog/8.4/")]
                    self.assertEqual(result["status"], "infra_error", result)
                    diagnostic = result["diagnostic"]
                    self.assertIn("journey harness exited 2: harness error: ", diagnostic)
                    if limit == "100000":
                        self.assertIn("cgroup CPU quota is 100000/100000", diagnostic)
                        self.assertIn("patched kslip controller", diagnostic)
                    elif limit != "native" and affinity_count < 4:
                        self.assertIn("affinity exposes 3", diagnostic)
                        self.assertIn("CPU Manager assignment", diagnostic)
                    else:
                        self.assertIn(expected, diagnostic)
                        self.assertNotIn("patched kslip controller", diagnostic)
                self.assertEqual(list(workload.iterdir()), [])

    def test_bog84_o2_j3_normalizes_upstream_archives_without_changing_log_bytes(self):
        archives = Path(self.tmp.name) / "upstream"
        archives.mkdir()
        raw = b"first\r\nsecond\xff\nunused\n"
        test_sources = []
        for filename, member, _, name, target, _ in prepare_bog84_density.SOURCES:
            path = archives / filename
            if path.suffix == ".zip":
                with zipfile.ZipFile(path, "w") as archive:
                    archive.writestr(f"logs/{member}", raw)
            else:
                with tarfile.open(path, "w:gz") as archive:
                    entry = tarfile.TarInfo(f"logs/{member}")
                    entry.size = len(raw)
                    archive.addfile(entry, io.BytesIO(raw))
            checksum = hashlib.md5(path.read_bytes(), usedforsecurity=False).hexdigest()
            test_sources.append((filename, member, checksum, name, target, 2))

        output = archives.parent / "normalized"
        with patch.object(prepare_bog84_density, "SOURCES", test_sources):
            self.assertEqual(prepare_bog84_density.prepare(archives, output), output)
            for _, _, _, name, target, _ in test_sources:
                with build_loghub_6_0.open_log(output / f"{name}.tar.gz", target) as source:
                    self.assertEqual(source.read(), b"first\r\nsecond\xff\n")
            self.assertEqual(prepare_bog84_density.prepare(output, archives.parent / "unused"), output)
            (archives / "HDFS_v1.zip").write_bytes(b"damaged")
            with self.assertRaisesRegex(ValueError, "unexpected Loghub archive checksum"):
                prepare_bog84_density.prepare(archives, archives.parent / "corrupt")

    def test_bog84_o2_j3_reads_density_bundle_before_starting_bog(self):
        self.check_bog84_density_launch()

    def test_bog84_o2_j3_reads_verified_bundle_from_relocated_claim(self):
        self.check_bog84_density_launch(relocated=True)

    def check_bog84_density_launch(self, *, job_env=None, bundle_subpath="density", provision=False,
                                  relocated=False):
        directory = ROOT / "journeys"
        registry = journeys.load_registry(directory)
        base = Path(self.tmp.name)
        bundle = base / ("fixture" if provision else bundle_subpath)
        bundle.mkdir()
        meta = bundle / "density.json"
        meta.write_text(json.dumps({"cold": 0, "hot": 1999743, "clp_version": "smoke"}))
        prefix = bundle / "prefix-19.zst"
        prefix.write_bytes(b"smoke")
        prefix3 = bundle / "prefix-3.zst"
        prefix3.write_bytes(b"smoke")
        (bundle / "clp").mkdir()
        fixture = bundle / "density.ndjson"
        fixture.write_bytes(b'{"line":"ssh witness"}\n' * (1 + 64 * 32))
        (bundle / "SHA256SUMS").write_text("".join(
            f"{hashlib.sha256(path.read_bytes()).hexdigest()}  {path.name}\n"
            for path in (meta, prefix, prefix3, fixture)
        ))
        if provision:
            # Use the real publisher and checksum command with a tiny builder output.
            base.chmod(0o711)  # Allow UID 65532 to traverse the test workspace when run as root.
            infra = base / "infrastructure"
            infra.mkdir()
            publisher = shutil.copy2(ROOT / "infrastructure/provision_bog84_density.sh", infra)
            shutil.copy2(ROOT / "infrastructure/bog84_density_check.sh", infra)
            (infra / "prepare_bog84_density.py").write_text("import sys\nprint(sys.argv[1])\n")
            builder = base / "journeys/8.4/density_fixture.py"
            builder.parent.mkdir()
            builder.write_text("import shutil, sys\nshutil.copytree(sys.argv[1], sys.argv[2])\n")
            mounted = base / bundle_subpath
            mounted.mkdir()  # Kubernetes already created the missing subPath.
            command = [str(publisher), str(bundle), "unused-clp", str(base)]
            check = [str(publisher), "--check", str(base)]
            missing = subprocess.run(check, cwd=base, capture_output=True, text=True, timeout=5)
            self.assertEqual(missing.returncode, 2, missing.stdout + missing.stderr)
            self.assertIn("missing or unreadable file", missing.stderr)
            sums = bundle / "SHA256SUMS"
            complete = sums.read_text()
            sums.write_text("\n".join(complete.splitlines()[:-1]) + "\n")
            incomplete = subprocess.run(command, cwd=base, capture_output=True, text=True, timeout=5)
            self.assertEqual(incomplete.returncode, 2, incomplete.stdout + incomplete.stderr)
            self.assertIn("SHA256SUMS must cover all four frozen density files", incomplete.stderr)
            self.assertEqual(list(mounted.iterdir()), [])
            sums.write_text(complete)
            published = subprocess.run(command, cwd=base, capture_output=True, text=True, timeout=5)
            self.assertEqual(published.returncode, 0, published.stdout + published.stderr)
            checked = subprocess.run(check, cwd=base, capture_output=True, text=True, timeout=5)
            self.assertEqual(checked.returncode, 0, checked.stdout + checked.stderr)
            if os.geteuid() == 0:
                mounted.chmod(0o700)
                denied = subprocess.run(check, cwd=base, capture_output=True, text=True, timeout=5)
                mounted.chmod(0o755)
                self.assertEqual(denied.returncode, 2, denied.stdout + denied.stderr)
                self.assertIn("missing or unreadable file", denied.stderr)
            retry = subprocess.run(command, cwd=base, capture_output=True, text=True, timeout=5)
            self.assertEqual(retry.returncode, 2, retry.stdout + retry.stderr)
            self.assertIn("already occupied", retry.stderr)
            self.assertEqual(list(base.glob(".density.*")), [])
            bundle = mounted
            fixture = bundle / fixture.name
            prefix3 = bundle / prefix3.name
        smoke = dedent("""
            from pathlib import Path
            import os
            import runpy
            import sys
            from unittest.mock import patch

            script, *args = sys.argv[1:]
            sys.argv = [script, *args]
            sys.path.insert(0, str(Path(script).parent))
            import archive
            import density_fixture

            def begin_installation(bog, name, **kwargs):
                assert name == "density"
                assert "-ocsf=true" in bog.extra_args
                if scratch := os.environ.get("EXPECTED_DENSITY_SCRATCH"):
                    work = Path(sys.argv[sys.argv.index("--workdir") + 1])
                    assert work.parent.resolve() == Path(scratch), work
                    assert os.environ["TMPDIR"] == str(work)
                raise RuntimeError("O2/J3 read the verified bundle and reached archive setup")

            with patch.object(density_fixture, "COLD", 1), \\
                 patch.object(archive, "installation", side_effect=begin_installation):
                runpy.run_path(script, run_name="__main__")
            """)
        run = subprocess.run

        def start_child(command, **kwargs):
            return run([*command[:2], "-c", smoke, *command[2:]], **kwargs)

        reached = "O2/J3 read the verified bundle and reached archive setup"
        if relocated:
            mountinfo = bundle.parent / "mountinfo"
            worker = journeys.BOG84_WORKER_SCRATCH.parent
            scratch = bundle.parent / "scratch"
            scratch.mkdir()
            missing = bundle.parent / "unmounted"
            references = ((worker, bundle.parent), (worker / "density", bundle))
            for source, mount in references:
                target = str(mount).replace(" ", r"\040")
                mountinfo.write_text(f"31 22 8:1 {source} {target} ro - ext4 /dev/sda1 rw\n")
                with self.subTest(source=source), \
                     patch.dict(os.environ, {"SLIPWAY_PARAM_BOG84_WORKDIR": "" if source == worker else str(scratch),
                                             "EXPECTED_DENSITY_SCRATCH": str(scratch.resolve()),
                                             "BOG84_O4_WORKLOAD": "",
                                             "BOG84_WORKLOAD_ROOT": "",
                                             "KSLIP_PARAM_BOG84_WORKLOAD_ROOT": "",
                                             "SLIPWAY_PARAM_BOG84_WORKLOAD_ROOT": "",
                                             "KSLIP_PARAM_BOG84_WORKDIR": "",
                                             "KSLIP_PARAM_BOG84_DENSITY": "",
                                             "SLIPWAY_PARAM_BOG84_DENSITY": ""}), \
                     patch.object(journeys, "LINUX_MOUNTINFO", mountinfo), \
                     patch.object(journeys, "BOG84_DENSITY_MOUNT", missing), \
                     patch.object(journeys, "BOG84_WORKLOAD_MOUNT", missing), \
                     patch.object(journeys, "BOG84_WORKER_DENSITY", missing), \
                     patch.object(journeys.subprocess, "run", side_effect=start_child) as child:
                    result, = journeys.run_journeys([journeys.BOG84_DENSITY], registry, self.binary, timeout=5)
                    child.assert_called_once()
                    self.assertEqual(result["status"], "infra_error", result)
                    self.assertIn(reached, result["diagnostic"])
            return
        parameter = (job_env or {}).get("KSLIP_PARAM_BOG84_DENSITY")
        admitted_path = str(bundle) if parameter == "/fixtures/density" else parameter
        missing_mount = bundle.parent / "unmounted-density"
        scratch_mount = bundle.parent / "scratch-only"
        scratch_mount.mkdir()
        cases = [
            ("", "", missing_mount, missing_mount, "check the density bundle at", False),
            ("", "", missing_mount, bundle, reached, True),
            ("", str(missing_mount), missing_mount, bundle, reached, True),
            ("", str(missing_mount), missing_mount, missing_mount, "check the density bundle at", False),
            ("", "", bundle / "clp", bundle, "missing or unreadable file", False),
            ("", str(bundle / "missing"), bundle, bundle, "check the density bundle at", False),
            ("", str(bundle), bundle, missing_mount, reached, True),
            (str(bundle), str(bundle / "ignored"), bundle, missing_mount, reached, True),
            ("", "", bundle, missing_mount, reached, True),
        ]
        if admitted_path is not None:
            cases.append(("", admitted_path, bundle, missing_mount, reached, True))
        for canonical, managed, default_mount, worker_bundle, expected, launched in cases:
            launch_env = dict(job_env or {})
            if default_mount == missing_mount:
                # These cases simulate a native worker, using the patched
                # worker bundle path in place of the retained Job's host root.
                launch_env.update(BOG84_WORKLOAD_ROOT="", KSLIP_PARAM_BOG84_WORKLOAD_ROOT="",
                                  SLIPWAY_PARAM_BOG84_WORKLOAD_ROOT="")
            for name in ("SLIPWAY_PARAM_BOG84_WORKDIR", "KSLIP_PARAM_BOG84_WORKDIR"):
                if launch_env.get(name) == "/bog-workload":
                    launch_env[name] = str(bundle.parent)
            with self.subTest(canonical=canonical, managed=managed, default_mount=default_mount,
                              worker_bundle=worker_bundle), \
                 patch.dict(os.environ, {**launch_env, "BOG84_O4_WORKLOAD": str(scratch_mount),
                                         "KSLIP_PARAM_BOG84_DENSITY": managed,
                                         "SLIPWAY_PARAM_BOG84_DENSITY": canonical}), \
                 patch.object(journeys, "BOG84_DENSITY_MOUNT", default_mount), \
                 patch.object(journeys, "BOG84_WORKER_DENSITY", worker_bundle), \
                 patch.object(journeys.subprocess, "run", side_effect=start_child) as child:
                result, = journeys.run_journeys(["bog/8.4/O2/J3"], registry, self.binary,
                                                directory=directory, timeout=5)
                self.assertEqual(child.call_count, int(launched))
                self.assertEqual(result["status"], "infra_error", result)
                self.assertIn(expected, result["diagnostic"])

        scratch = bundle.parent / "scratch"
        scratch.mkdir()
        if bundle.name == "density":
            for alias in ("", str(bundle.parent)):
                with self.subTest(full_claim_alias=alias), \
                     patch.dict(os.environ, {"BOG84_O4_WORKLOAD": alias,
                                             "EXPECTED_DENSITY_SCRATCH": str(scratch.resolve()),
                                             "SLIPWAY_PARAM_BOG84_WORKDIR": "", "KSLIP_PARAM_BOG84_WORKDIR": "",
                                             "SLIPWAY_PARAM_BOG84_DENSITY": "", "KSLIP_PARAM_BOG84_DENSITY": ""}), \
                     patch.object(journeys, "BOG84_WORKLOAD_MOUNT", missing_mount if alias else bundle.parent), \
                     patch.object(journeys, "BOG84_DENSITY_MOUNT", missing_mount), \
                     patch.object(journeys, "BOG84_WORKER_DENSITY", missing_mount), \
                     patch.object(journeys.subprocess, "run", side_effect=start_child) as child:
                    result, = journeys.run_journeys([journeys.BOG84_DENSITY], registry, self.binary,
                                                    directory=directory, timeout=5)
                    child.assert_called_once()
                    self.assertEqual(result["status"], "infra_error", result)
                    self.assertIn(reached, result["diagnostic"])

        with patch.dict(os.environ, {"BOG84_WORKLOAD_ROOT": str(bundle.parent),
                                     "BOG84_O4_WORKLOAD": "", "EXPECTED_DENSITY_SCRATCH": str(scratch.resolve()),
                                     "SLIPWAY_PARAM_BOG84_WORKDIR": "", "KSLIP_PARAM_BOG84_WORKDIR": "",
                                     "SLIPWAY_PARAM_BOG84_DENSITY": "", "KSLIP_PARAM_BOG84_DENSITY": ""}), \
             patch.object(journeys, "BOG84_WORKLOAD_MOUNT", missing_mount), \
             patch.object(journeys, "BOG84_DENSITY_MOUNT", missing_mount), \
             patch.object(journeys.subprocess, "run", side_effect=start_child):
            result, = journeys.run_journeys([journeys.BOG84_DENSITY], registry, self.binary,
                                            directory=directory, timeout=5)
        self.assertEqual(result["status"], "infra_error", result)
        self.assertIn(reached, result["diagnostic"])

        fixture.write_bytes(b"damaged")
        with patch.dict(os.environ, {"SLIPWAY_PARAM_BOG84_DENSITY": str(bundle)}), \
             patch.object(journeys.subprocess, "run", side_effect=start_child):
            result, = journeys.run_journeys([journeys.BOG84_DENSITY], registry, self.binary,
                                            directory=directory, timeout=5)
        self.assertEqual(result["status"], "infra_error", result)
        self.assertIn("CalledProcessError", result["diagnostic"])
        self.assertIn("sha256sum", result["diagnostic"])
        if provision:
            corrupt = subprocess.run(check, cwd=base, capture_output=True, text=True, timeout=5)
            self.assertEqual(corrupt.returncode, 2, corrupt.stdout + corrupt.stderr)
            self.assertIn("density.ndjson: FAILED", corrupt.stdout)

        with patch.dict(os.environ, {"SLIPWAY_PARAM_BOG84_DENSITY": str(bundle)}):
            prefix3.unlink()
            with self.assertRaisesRegex(ValueError, "missing or unreadable file: .*prefix-3.zst"):
                journeys.bog84_density_bundle(os.environ)
            with patch.object(journeys.shutil, "which", return_value=None):
                with self.assertRaisesRegex(ValueError, "requires sha256sum on PATH"):
                    journeys.bog84_density_bundle(os.environ)

    def test_bog84_o2_worker_preflight_checks_both_comparators(self):
        base = Path(self.tmp.name).resolve()
        infra = ROOT / "infrastructure"
        tools = base / "tools"
        tools.mkdir()
        (base / "scratch").mkdir()
        provisioner = base / "provision_bog84_o4.sh"
        shutil.copy2(infra / provisioner.name, provisioner)
        shutil.copy2(infra / "bog84_density_check.sh", base)
        base.chmod(0o755)
        commands = {
            "id": "echo 0",
            "hostname": 'echo "${TEST_HOSTNAME:-bog-linux-01}"',
            "findmnt": dedent("""
                case "$3:$5" in
                    FSTYPE:*/scratch) echo ext4 ;;
                    FSTYPE:*) echo "${TEST_FILESYSTEM:-ext4}" ;;
                    ID:*/scratch) echo "${TEST_SCRATCH_MOUNT_ID:-31}" ;;
                    ID:*) echo 31 ;;
                    *) exit 2 ;;
                esac
                """),
            "setpriv": '[ "$1 $2 $3 $4" = "--reuid=65532 --regid=65532 --clear-groups --no-new-privs" ] || exit 3\n'
                       'shift 4\nexec "$@"',
            "timeout": 'shift 3\nexec "$@"',
        }
        for name, body in commands.items():
            path = tools / name
            path.write_text(f"#!/bin/sh\n{body}\n")
            path.chmod(0o755)
        env = dict(os.environ, PATH=f"{tools}{os.pathsep}{os.environ['PATH']}", BOG84_WORKLOAD_ROOT=str(base))
        scratch_check = ["sh", str(provisioner), "--check-scratch"]
        scratch = subprocess.run(scratch_check, cwd=base, env=env, capture_output=True, text=True, timeout=5)
        self.assertEqual(scratch.returncode, 0, scratch.stdout + scratch.stderr)
        self.assertIn("Verified ext4 scratch for UID 65532", scratch.stdout)
        self.assertEqual(list((base / "scratch").iterdir()), [])
        overlay = subprocess.run(scratch_check, cwd=base, env=dict(env, TEST_FILESYSTEM="overlay"),
                                 capture_output=True, text=True, timeout=5)
        self.assertEqual(overlay.returncode, 2, overlay.stdout + overlay.stderr)
        self.assertIn(f"{base} is on overlay and requires ext4", overlay.stderr)
        for action in ("--check-scratch", "--scratch-only"):
            with self.subTest(action=action):
                nested = subprocess.run(["sh", str(provisioner), action], cwd=base,
                                        env=dict(env, TEST_SCRATCH_MOUNT_ID="32"),
                                        capture_output=True, text=True, timeout=5)
                self.assertEqual(nested.returncode, 2, nested.stdout + nested.stderr)
                self.assertIn(f"{base / 'scratch'} must be on the same mount as the local PV root {base}",
                              nested.stderr)
        # Expose the qualified scratch subdirectory as the verifier's claim mount.
        native = os.environ.get("BOG84_NATIVE_SMOKE") == "1"
        self.check_bog84_workload_setup(
            (("native", 0),) if native else (("400000", 4),), native=native,
            selected_ids=[journeys.BOG84_INTAKE], standard_mount=True, workload=base / "scratch",
        )
        command = ["sh", str(provisioner), "--check-o2"]
        missing = subprocess.run(command, cwd=base, env=env, capture_output=True, text=True, timeout=5)
        self.assertEqual(missing.returncode, 2, missing.stdout + missing.stderr)
        self.assertIn("ClickHouse cannot start as UID 65532", missing.stderr)
        self.assertIn("O2/J3 density bundle", missing.stderr)
        clickhouse = tools / "clickhouse"
        clickhouse.write_text('#!/bin/sh\n[ "$*" = "local --version" ] || exit 3\necho 26.12.1.1370\n')
        clickhouse.chmod(0o755)
        o4_command = [*command[:2], "--check-o4"]
        o4_worker = dict(env, BOG84_WORKLOAD_NODE="benchmark-worker", TEST_HOSTNAME="benchmark-worker")
        o4_ready = subprocess.run(o4_command, cwd=base, env=o4_worker, capture_output=True, text=True, timeout=5)
        self.assertEqual(o4_ready.returncode, 0, o4_ready.stdout + o4_ready.stderr)
        self.assertIn("Verified worker inputs for --check-o4 as UID 65532", o4_ready.stdout)
        wrong_worker = subprocess.run(o4_command, cwd=base, env=dict(o4_worker, TEST_HOSTNAME="other-worker"),
                                      capture_output=True, text=True, timeout=5)
        self.assertEqual(wrong_worker.returncode, 2, wrong_worker.stdout + wrong_worker.stderr)
        self.assertIn("expected benchmark-worker", wrong_worker.stderr)
        raw_only = subprocess.run([*command[:2], "--check-o2-j2"], cwd=base, env=env,
                                  capture_output=True, text=True, timeout=5)
        self.assertEqual(raw_only.returncode, 0, raw_only.stdout + raw_only.stderr)
        density = base / "density"
        density.mkdir()  # A failed Job may have caused kubelet to create an empty subPath.
        staged = base / "staged density"
        staged.mkdir()
        (staged / "clp").mkdir()
        files = ("density.json", "density.ndjson", "prefix-3.zst", "prefix-19.zst")
        wire = b"fixture\n"
        for name in files:
            (staged / name).write_bytes(wire)
        (staged / "SHA256SUMS").write_text("".join(
            f"{hashlib.sha256(wire).hexdigest()}  {name}\n" for name in files))
        # The SSH path streams both scripts into an empty working directory.
        streamed = (infra / "bog84_density_check.sh").read_text() + provisioner.read_text()
        remote_cwd = base / "remote"
        remote_cwd.mkdir()
        publish = ["sh", "-s", "--", "--publish-density", str(staged)]
        (staged / "density.ndjson").write_bytes(b"corrupt")
        invalid = subprocess.run(publish, input=streamed, cwd=remote_cwd, env=env,
                                 capture_output=True, text=True, timeout=5)
        self.assertEqual(invalid.returncode, 2, invalid.stdout + invalid.stderr)
        self.assertEqual(list(density.iterdir()), [])
        (staged / "density.ndjson").write_bytes(wire)
        published = subprocess.run(publish, input=streamed, cwd=remote_cwd, env=env,
                                   capture_output=True, text=True, timeout=5)
        self.assertEqual(published.returncode, 0, published.stdout + published.stderr)
        self.assertFalse(staged.exists())
        shutil.copytree(density, staged)
        occupied = subprocess.run(publish, input=streamed, cwd=remote_cwd, env=env,
                                  capture_output=True, text=True, timeout=5)
        self.assertEqual(occupied.returncode, 2, occupied.stdout + occupied.stderr)
        self.assertTrue(staged.is_dir())
        ready = subprocess.run(["sh", "-s", "--", "--check-o2"], input=streamed, cwd=remote_cwd,
                               env=env, capture_output=True, text=True, timeout=5)
        self.assertEqual(ready.returncode, 0, ready.stdout + ready.stderr)
        self.assertIn("density.ndjson: OK", ready.stdout)
        self.assertEqual(list((base / "scratch").iterdir()), [])
        clickhouse.unlink()
        density_only = subprocess.run([*command[:2], "--check-o2-j3"], cwd=base, env=env,
                                      capture_output=True, text=True, timeout=5)
        self.assertEqual(density_only.returncode, 0, density_only.stdout + density_only.stderr)
        self.assertIn("density.ndjson: OK", density_only.stdout)
        (density / "density.ndjson").write_bytes(b"corrupt\n")
        corrupt = subprocess.run([*command[:2], "--check-o2-j3"], cwd=base, env=env,
                                 capture_output=True, text=True, timeout=5)
        self.assertEqual(corrupt.returncode, 2, corrupt.stdout + corrupt.stderr)
        self.assertIn("density.ndjson: FAILED", corrupt.stdout)

    def test_bog84_o4_missing_mount_is_an_infrastructure_error(self):
        directory = ROOT / "journeys"
        registry = journeys.load_registry(directory)
        ids = sorted(journeys.BOG84_O4_JOURNEYS)
        work = Path(self.tmp.name).resolve()
        missing = work / "missing-workload"
        # Stock controller Jobs carry a run UID and lack all workload aliases.
        for run_uid in ("KSLIP_RUN_UID", "SLIPWAY_RUN_UID"):
            with self.subTest(run_uid=run_uid), \
                 patch.dict(os.environ, {run_uid: "benchmark-job"}, clear=True), \
                 patch.object(journeys, "BOG84_WORKLOAD_MOUNT", missing), \
                 patch.object(journeys.subprocess, "check_output", return_value="overlay\n"), \
                 patch.object(journeys.subprocess, "run") as child:
                results = journeys.run_journeys(ids, registry, self.binary, directory=directory, timeout=5, work=work)
                child.assert_not_called()
                self.assertEqual([result["status"] for result in results], ["infra_error", "infra_error"])
                self.assertEqual(journeys.summarize(results)[0], 2)
                for result in results:
                    self.assertIn("cannot create journey workspace", result["diagnostic"])
                    self.assertIn(str(missing), result["diagnostic"])
                    self.assertIn(f"{work} is overlay", result["diagnostic"])
            self.check_bog84_workload_setup((("400000", 4),), selected_ids=ids,
                                            job_env={"KSLIP_RUN_UID": "", run_uid: "benchmark-job"},
                                            managed_artifact_dir=True)

    def test_bog84_o4_managed_explicit_workspace_must_be_ext4(self):
        ids = sorted(journeys.BOG84_O4_JOURNEYS)
        workload = Path(self.tmp.name).resolve() / "workload"
        workload.mkdir()
        env = {"BOG84_O4_WORKLOAD": str(workload), "KSLIP_PARAM_BOG84_WORKDIR": str(workload)}
        with patch.dict(os.environ, env, clear=True), \
             patch.object(journeys.subprocess, "check_output", return_value="overlay\n"), \
             patch.object(journeys.subprocess, "run") as child:
            results = journeys.run_journeys(ids, journeys.load_registry(), self.binary, timeout=5)
        child.assert_not_called()
        self.assertEqual([result["status"] for result in results], ["infra_error", "infra_error"])
        for result in results:
            self.assertIn(f"{workload} is overlay", result["diagnostic"])
        self.check_bog84_workload_setup((("100000", 4), ("400000", 4)), selected_ids=ids, job_env=env)

    def test_pass_fail_and_harness_errors_are_distinguished(self):
        results = {r["name"]: r for r in self.run_ids(
            ["bog/0.1/O1/J1", "bog/0.1/O1/J2", "bog/0.1/O2/J1", "bog/0.1/O2/J2", "bog/0.1/O3/J1", "bog/0.1/O9/J1"],
            timeout=2)}
        self.assertEqual(results["bog/0.1/O1/J1"]["status"], "passed")
        self.assertEqual(results["bog/0.1/O1/J2"]["status"], "rejected")
        self.assertEqual(results["bog/0.1/O1/J2"]["diagnostic"], "expected 204; observed 500")
        self.assertEqual(results["bog/0.1/O2/J1"]["status"], "infra_error")
        self.assertIn("timed out", results["bog/0.1/O2/J2"]["diagnostic"])
        self.assertIn("missing", results["bog/0.1/O3/J1"]["diagnostic"])
        self.assertIn("not implemented", results["bog/0.1/O9/J1"]["diagnostic"])

    def test_summarize_prefers_product_failures_over_harness_errors(self):
        code, reason = journeys.summarize(self.run_ids(["bog/0.1/O1/J2", "bog/0.1/O2/J1"]))
        self.assertEqual(code, 1)
        self.assertIn("bog/0.1/O1/J2: expected 204; observed 500", reason)
        self.assertIn("1 journey(s) could not run", reason)
        self.assertEqual(journeys.summarize(self.run_ids(["bog/0.1/O2/J1"]))[0], 2)
        self.assertEqual(journeys.summarize(self.run_ids(["bog/0.1/O1/J1"])), (0, ""))
        self.assertEqual(journeys.summarize([])[0], 2)

    def test_bog83_j1_diagnostic_survives_sibling_rejection(self):
        retained = ROOT / "infrastructure" / "evidence" / "bog-8.3-o1-7124587b" / "result.json"
        record = json.loads(retained.read_text())
        j1 = record["journey"]
        j2 = {"name": "bog/8.3/O1/J2", "status": "rejected",
              "diagnostic": "expected recent /query round-trip p95 at most 1ms; observed 29.862ms"}
        work = Path(self.tmp.name)
        with patch.dict(os.environ, {"SLIPWAY_PARAM_JOURNEYS": f"{j1['name']},{j2['name']}"}), \
             patch.object(verify, "build", return_value=self.binary), \
             patch.object(journeys, "run_journeys", return_value=[j1, j2]), \
             redirect_stdout(io.StringIO()):
            code = journeys.main(work, work, record["tested_sha"], verify)
            self.assertEqual(code, 1)
            rejection = (work / "rejection").read_text()
            verify.publish_result(work, code, rejection, record["tested_sha"], record["tested_sha"], "journeys")
        self.assertIn(f"{j1['name']}: {j1['diagnostic']}", rejection[:597])
        self.assertIn(f"{j2['name']}: {j2['diagnostic']}", rejection)
        result = json.loads((work / "artifacts" / "result.json").read_text())
        self.assertEqual(result["suites"], [j1, j2])
        self.assertEqual((result["status"], result["exit_code"]), ("rejected", 1))

    def test_bog83_buffered_refusal_attributes_the_response(self):
        journey_id = "bog/8.3/O1/J1"
        frozen = ROOT / "journeys" / "8.3"
        for dependency in ("contract.py", "fixture.py"):
            (self.dir / "0.1" / dependency).symlink_to(frozen / dependency)
        probe = self.dir / "0.1" / "refusal.py"
        probe.write_text("""import sys
import time
from contract import Bog, Client, JourneyFailed, http_intake

def exchange(self, method, path, deadline, payload):
    self.started = time.monotonic_ns()
    if payload == b'keep':
        return 204, b'', self.started, 0
    return 503, b'busy\\n', self.started, 0

Client.exchange = exchange
try:
    server = Bog('/unused', '.', name=SERVER_NAME)
    http_intake(server, [b'keep', b'refused'], 1, time.monotonic() + 3, http=1, intake=1)
except JourneyFailed as exc:
    print(exc)
    sys.exit(1)
""")
        source = probe.read_text()
        for name, role, responder, expected_exit in (
            ("v8.2", "comparator", "bog_v8_2", 2),
            ("data", "candidate", "candidate", 1),
        ):
            with self.subTest(responder=responder):
                probe.write_text(source.replace("SERVER_NAME", repr(name)))
                identity = {"role": role, "git_revision": "f" * 40, "sha256": "a" * 64}
                with patch.object(journeys.bog83_j1, "identify",
                                  side_effect=lambda script, binary, evidence: evidence.update({responder: identity})):
                    result = journeys.run_journey(journey_id, probe, self.binary, self.dir, 3)
                self.assertEqual(journeys.summarize([result])[0], expected_exit, result)
                refusal = result["refusal"]
                self.assertEqual(refusal["executable"], identity)
                self.assertEqual((refusal["batch_index"], refusal["content_length"]), (1, 7))
                self.assertEqual((refusal["receipt_count"], refusal["total_batches"]), (1, 2))
                self.assertEqual(refusal["http_status"], 503)
                self.assertEqual(bool(refusal["missing_denominators"]), role == "comparator")

    def test_bog83_j3_retains_rates_and_receipts_for_each_host(self):
        metrics = {"candidate": 2_100_000, "victoria": 1_700_000, "sqlite": 800_000}
        stderr = "".join(journeys.bog83_j1.PHASE + json.dumps(
            dict(responder=name, rows_per_second=rate, receipt_count=1000, total_batches=1000)) + "\n"
            for name, rate in metrics.items())
        probe = self.dir / "0.1" / "pass.py"
        for host, filesystem, verdict in (("bog-linux-01", "ext4", "rejected"),
                                          ("gcp-us-central1", "xfs", "passed")):
            with self.subTest(host=host), patch.dict(os.environ, {
                "SLIPWAY_PARAM_BOG83_HOST": host, "SLIPWAY_PARAM_BOG83_WORKDIR": self.tmp.name,
                "SLIPWAY_PARAM_BOG83_GOMAXPROCS": "4",
            }), patch.object(journeys, "bog83_ext4_workspace",
                             side_effect=lambda work: tempfile.TemporaryDirectory(dir=self.tmp.name)), \
                    patch.object(journeys.bog83_j1, "identify_j3"), \
                    patch.object(journeys.bog83_j1, "environment", return_value={"mount": {"fstype": filesystem}}), \
                    patch.object(journeys.subprocess, "run", return_value=types.SimpleNamespace(
                        stdout="", stderr=stderr, returncode=0)) as child:
                result = journeys.run_journey(journeys.bog83_j1.J3, probe, self.binary, self.dir, 3)
            self.assertEqual((result["host"], result["status"], result["frozen_exit_code"]), (host, verdict, 0))
            self.assertEqual({name: phase["rows_per_second"] for name, phase in result["intake"].items()}, metrics)
            self.assertTrue(all(phase["receipt_count"] == 1000 for phase in result["intake"].values()))
            self.assertEqual(child.call_args.kwargs["env"]["GOMAXPROCS"], "4")

    def test_retained_events_repair_executes_from_registry(self):
        journey_id = "bog/2.2/O3/J1"
        package = Path(self.tmp.name) / "verifier"
        directory = package / "journeys"
        shutil.copytree(ROOT / "journeys", directory)
        registry = journeys.load_registry(directory)

        results = journeys.run_journeys([journey_id], registry, self.binary, timeout=5, directory=directory)
        code, diagnostic = journeys.summarize(results)
        self.assertEqual(code, 2)
        self.assertIn("bundled executable is missing or not executable", diagnostic)

        baseline = package / "bog-v2.1.0"
        baseline.write_text("#!/bin/sh\necho 'baseline started' >&2\nexit 42\n")
        baseline.chmod(0o755)
        results = journeys.run_journeys([journey_id], registry, self.binary, timeout=5, directory=directory)
        code, diagnostic = journeys.summarize(results)
        self.assertEqual(code, 1)
        self.assertIn("process exit 42 (baseline started)", diagnostic)

    def test_multi_volume_recovery_repair_executes_from_registry(self):
        journey_id = "bog/3.3/O2/J1"
        directory = ROOT / "journeys"
        registry = journeys.load_registry(directory)

        # An invalid executable is a harness error. A launched candidate that
        # exits before readiness is a product rejection.
        results = journeys.run_journeys([journey_id], registry, self.binary, timeout=5, directory=directory)
        code, diagnostic = journeys.summarize(results)
        self.assertEqual(code, 2)
        self.assertIn("PermissionError", diagnostic)

        self.binary.write_text("#!/bin/sh\necho 'candidate started' >&2\nexit 42\n")
        self.binary.chmod(0o755)
        results = journeys.run_journeys([journey_id], registry, self.binary, timeout=5, directory=directory)
        code, diagnostic = journeys.summarize(results)
        self.assertEqual(code, 1)
        self.assertIn("GET /ready to return 200", diagnostic)
        self.assertIn("process exit 42 (candidate started)", diagnostic)

    def test_shared_report_authorization_repair_executes_from_registry(self):
        journey_id = "bog/4.2/O2/J2"
        directory = ROOT / "journeys"
        registry = journeys.load_registry(directory)

        results = journeys.run_journeys([journey_id], registry, self.binary, timeout=5, directory=directory)
        code, diagnostic = journeys.summarize(results)
        self.assertEqual(code, 2, diagnostic)
        self.assertIn("PermissionError", diagnostic)

        self.binary.write_text("#!/bin/sh\necho 'candidate started' >&2\nexit 42\n")
        self.binary.chmod(0o755)
        results = journeys.run_journeys([journey_id], registry, self.binary, timeout=5, directory=directory)
        code, diagnostic = journeys.summarize(results)
        self.assertEqual(code, 1, diagnostic)
        self.assertIn("GET /healthz to return 200", diagnostic)
        self.assertIn("process exit 42 (candidate started)", diagnostic)

    def test_project_mappings_repairs_execute_from_registry(self):
        directory = ROOT / "journeys"
        registry = journeys.load_registry(directory)
        ids = ["bog/4.3/O2/J1", "bog/4.3/O2/J2"]

        results = journeys.run_journeys(ids, registry, self.binary, timeout=5, directory=directory)
        self.assertEqual([result["name"] for result in results], ids)
        for result in results:
            with self.subTest(journey=result["name"], executable="invalid"):
                code, diagnostic = journeys.summarize([result])
                self.assertEqual(code, 2, diagnostic)
                self.assertIn("PermissionError", diagnostic)

        self.binary.write_text("#!/bin/sh\necho 'project mappings candidate started' >&2\nexit 42\n")
        self.binary.chmod(0o755)
        results = journeys.run_journeys(ids, registry, self.binary, timeout=5, directory=directory)
        self.assertEqual([result["name"] for result in results], ids)
        for result in results:
            with self.subTest(journey=result["name"], executable="exits before health"):
                code, diagnostic = journeys.summarize([result])
                self.assertEqual(code, 1, diagnostic)
                self.assertIn("GET /healthz to return 200", diagnostic)
                self.assertIn("process exit 42 (project mappings candidate started)", diagnostic)

    def test_project_limits_repair_executes_from_registry(self):
        journey_id = "bog/4.4/O3/J1"
        directory = ROOT / "journeys"
        registry = journeys.load_registry(directory)

        results = journeys.run_journeys([journey_id], registry, self.binary, timeout=5, directory=directory)
        code, diagnostic = journeys.summarize(results)
        self.assertEqual(code, 2, diagnostic)
        self.assertIn("PermissionError", diagnostic)

        self.binary.write_text("#!/bin/sh\necho 'project limits candidate started' >&2\nexit 42\n")
        self.binary.chmod(0o755)
        results = journeys.run_journeys([journey_id], registry, self.binary, timeout=5, directory=directory)
        code, diagnostic = journeys.summarize(results)
        self.assertEqual(code, 1, diagnostic)
        self.assertIn("GET /healthz to return 200", diagnostic)
        self.assertIn("process exit 42 (project limits candidate started)", diagnostic)

    def test_frozen_rare_literal_journeys_execute_from_registry(self):
        package = Path(self.tmp.name) / "verifier"
        directory = package / "journeys"
        shutil.copytree(ROOT / "journeys", directory)
        registry = journeys.load_registry(directory)
        baseline = package / "bog-v6.1.0"
        baseline.write_text("#!/bin/sh\necho '6.2 smoke baseline launched' >&2\nexit 42\n")
        baseline.chmod(0o755)
        corpus = package / "corpus"
        prefixes = corpus / "loghub-6.2"
        prefixes.mkdir(parents=True)
        # Use the image's actual fixture bytes. The baseline exits before
        # either journey can ingest or benchmark.
        with tarfile.open(LOGHUB_BUNDLE) as bundle:
            for name in ("SSH.log", "Apache.log", "Linux.log", "HDFS.log"):
                with bundle.extractfile(f"loghub-6.2/{name}") as source, (prefixes / name).open("wb") as target:
                    shutil.copyfileobj(source, target)

        ids = ["bog/6.2/O1/J1", "bog/6.2/O1/J2"]
        results = journeys.run_journeys(ids, registry, self.binary, corpus, timeout=10, directory=directory)
        self.assertEqual([result["name"] for result in results], ids)
        for result in results:
            with self.subTest(journey=result["name"]):
                if result["name"] == ids[0] and not sys.platform.startswith("linux"):
                    self.assertEqual(result["status"], "infra_error", result)
                    self.assertIn("Linux /proc is required", result["diagnostic"])
                else:
                    self.assertEqual(result["status"], "rejected", result)
                    self.assertIn("GET /ready to return 200", result["diagnostic"])
                    self.assertIn("process exit 42 (6.2 smoke baseline launched)", result["diagnostic"])

    def test_mixed_loghub_journeys_reject_non_ext4_workspaces_as_infrastructure(self):
        directory = ROOT / "journeys"
        registry = journeys.load_registry(directory)
        ids = ["bog/8.3/O1/J3", "bog/8.3/O3/J1"]
        tools = Path(self.tmp.name) / "tools"
        tools.mkdir()
        findmnt = tools / "findmnt"
        findmnt.write_text("#!/bin/sh\nprintf 'tmpfs\\n'\n")
        findmnt.chmod(0o755)
        with patch.dict(os.environ, PATH=f"{tools}:{os.environ['PATH']}",
                        SLIPWAY_PARAM_BOG83_HOST="bog-linux-01", SLIPWAY_PARAM_BOG83_WORKDIR=self.tmp.name):
            results = journeys.run_journeys(ids, registry, self.binary,
                                           timeout=5, directory=directory)
        self.assertEqual([result["name"] for result in results], ids)
        for result in results:
            with self.subTest(journey=result["name"]):
                self.assertEqual(result["status"], "infra_error", result)
                self.assertIn("journey work directory must be on ext4 or overlay", result["diagnostic"])
                self.assertIn("is tmpfs", result["diagnostic"])
                self.assertIn("SLIPWAY_PARAM_BOG83_WORKDIR", result["diagnostic"])

    def test_mixed_loghub_dispatch_uses_isolated_workspaces_on_workload_mount(self):
        ids = ["bog/8.3/O1/J3", "bog/8.3/O3/J1"]
        mount = Path(self.tmp.name).resolve() / "bog-workload"
        mount.mkdir()
        tools = mount.parent / "tools"
        tools.mkdir()
        findmnt = tools / "findmnt"
        findmnt.write_text('#!/bin/sh\n'
                           'case "$5" in\n'
                           '  "$WORKLOAD"|"$WORKLOAD"/*) echo ext4 ;;\n'
                           '  *) echo overlay ;;\n'
                           'esac\n')
        findmnt.chmod(0o755)
        probe = self.dir / "workspace_probe.py"
        probe.write_text(
            "import argparse, os\n"
            "from pathlib import Path\n"
            "parser = argparse.ArgumentParser()\n"
            "parser.add_argument('--workdir', type=Path, required=True)\n"
            "args, _ = parser.parse_known_args()\n"
            "assert args.workdir == Path.cwd()\n"
            "assert args.workdir == Path(os.environ['SLIPWAY_PARAM_BOG83_WORKDIR'])\n"
            "assert args.workdir.parent == Path(os.environ['WORKLOAD'])\n"
            "(args.workdir / 'journey-started').touch(exist_ok=False)\n"
            "print('expected ready; observed candidate exit 42')\n"
            "raise SystemExit(1)\n"
        )
        self.registry.update(dict.fromkeys(ids, probe.name))

        for mounted, configured, work in ((mount, "", None),
                                          (mount.parent / "unmounted", str(mount), None),
                                          (mount.parent / "unmounted", "", mount)):
            with self.subTest(mounted=mounted, configured=configured, work=work), \
                    patch.object(journeys, "BOG83_WORKLOAD_MOUNT", mounted), \
                    patch.dict(os.environ, PATH=f"{tools}:{os.environ['PATH']}", WORKLOAD=str(mount),
                               SLIPWAY_PARAM_BOG83_HOST="bog-linux-01",
                               SLIPWAY_PARAM_BOG83_WORKDIR=configured):
                results = journeys.run_journeys(ids, self.registry, self.binary, directory=self.dir, work=work)
                self.assertEqual([result["name"] for result in results], ids)
                for result in results:
                    self.assertEqual(result["status"], "rejected", result)
                    self.assertEqual(result["diagnostic"], "expected ready; observed candidate exit 42")
                self.assertEqual(list(mount.iterdir()), [])

    def test_frozen_mixed_journeys_start_engines_on_ext4(self):
        directory = ROOT / "journeys"
        journey_id = "bog/8.3/O3/J1"
        script_path = directory / journeys.load_registry(directory)[journey_id]
        self.assertEqual(script_path, directory / "8.3" / "o3_j1.py")
        mount = Path(self.tmp.name).resolve() / "bog-workload"
        mount.mkdir()
        path = os.environ["PATH"]
        if not (shutil.which("findmnt") and subprocess.check_output(
                ["findmnt", "-n", "-o", "FSTYPE", "--target", str(mount)], text=True).strip() == "ext4"):
            findmnt = mount.parent / "findmnt"
            findmnt.write_text('#!/bin/sh\n'
                               'case "$5" in "$WORKLOAD"|"$WORKLOAD"/*) echo ext4 ;; *) echo overlay ;; esac\n')
            findmnt.chmod(0o755)
            path = f"{mount.parent}:{path}"
        source = Path(self.tmp.name) / "mixed-loghub.ndjson"
        payload = b'{"ts":"2026-01-01T00:00:00.000000Z","line":"witness0"}\n'
        source.write_bytes(payload)
        checksum = source.with_suffix(".ndjson.sha256")
        checksum.write_text(f"{'0' * 64}  {source.name}\n")
        self.binary.write_text('#!/bin/sh\n'
                               'case "$2" in "$WORKLOAD"/*) echo "mixed visibility candidate launched" >&2; exit 42 ;;\n'
                               '*) exit 43 ;; esac\n')
        self.binary.chmod(0o755)
        # Use one fixture row in the child process so the smoke stops at startup.
        probe = self.dir / "mixed_visibility_smoke.py"
        probe.write_text(f"""\
import runpy
from pathlib import Path
module = runpy.run_path({str(script_path)!r})
journey = module['journey']
journey.__globals__.update(FIXTURE=Path({str(source)!r}), BATCH=1, ROWS=1)
module['batches'].__globals__.update(BATCH=1, ROWS=1)
module['run'](journey, timeout=90, cleanup=False)
""")
        self.registry[journey_id] = probe.name
        with patch.dict(os.environ, PATH=path, WORKLOAD=str(mount),
                        SLIPWAY_PARAM_BOG83_HOST="bog-linux-01", SLIPWAY_PARAM_BOG83_WORKDIR=""):
            with patch.object(journeys, "BOG83_WORKLOAD_MOUNT", mount.parent / "unmounted"), \
                    patch.object(journeys.subprocess, "check_output", return_value="tmpfs\n"):
                [result] = self.run_ids([journey_id], timeout=5)
                self.assertEqual(result["status"], "infra_error", result)
                self.assertIn("is tmpfs", result["diagnostic"])
                self.assertIn("bog-83-ext4 claim", result["diagnostic"])
            with patch.object(journeys, "BOG83_WORKLOAD_MOUNT", mount):
                [result] = self.run_ids([journey_id], timeout=5)
                self.assertEqual(result["status"], "infra_error", result)
                self.assertIn("SHA-256 mismatch", result["diagnostic"])
                checksum.write_text(f"{hashlib.sha256(payload).hexdigest()}  {source.name}\n")
                [result] = self.run_ids([journey_id], timeout=5)
                self.assertEqual(result["status"], "rejected", result)
                self.assertIn("process exit 42 (mixed visibility candidate launched)", result["diagnostic"])
                self.assertEqual(list(mount.iterdir()), [])
            overlay = mount.parent / "overlay"
            overlay.mkdir()
            with patch.object(journeys, "BOG83_WORKLOAD_MOUNT", overlay), \
                    patch.object(journeys.tempfile, "gettempdir", return_value=str(overlay)):
                # Model a mounted but unusable default alongside the writable
                # ext4 verifier workspace. The frozen script must still launch.
                real_check_output = subprocess.check_output
                def filesystem(command, **kwargs):
                    if command[-1] == str(overlay):
                        return "overlay\n"
                    return real_check_output(command, **kwargs)

                with patch.object(journeys.subprocess, "check_output", side_effect=filesystem):
                    [result] = journeys.run_journeys([journey_id], self.registry, self.binary,
                                                     timeout=5, directory=self.dir, work=mount)
                self.assertEqual(result["status"], "rejected", result)
                self.assertIn("process exit 42 (mixed visibility candidate launched)", result["diagnostic"])
                self.assertEqual(list(mount.iterdir()), [])
            with patch.object(journeys, "BOG83_WORKLOAD_MOUNT", mount.parent / "unmounted"):
                [result] = journeys.run_journeys([journey_id], self.registry, self.binary,
                                                 timeout=5, directory=self.dir, work=mount)
                self.assertEqual(result["status"], "rejected", result)
                self.assertIn("process exit 42 (mixed visibility candidate launched)", result["diagnostic"])
                self.assertEqual(list(mount.iterdir()), [])
            # The managed Job supplies /bog-workload while the verifier's own
            # workspace can remain on the container root filesystem.
            with patch.dict(os.environ, SLIPWAY_PARAM_BOG83_WORKDIR=str(mount),
                            SLIPWAY_PARAM_BOG83_HOST=""):
                [result] = journeys.run_journeys([journey_id], self.registry, self.binary,
                                                 timeout=5, directory=self.dir, work=overlay)
                self.assertEqual(result["status"], "rejected", result)
                self.assertIn("process exit 42 (mixed visibility candidate launched)", result["diagnostic"])
                self.assertEqual(list(mount.iterdir()), [])

                replay_id = "bog/8.3/O1/J3"
                replay_script = directory / journeys.load_registry(directory)[replay_id]
                self.assertEqual(replay_script, directory / "8.3" / "o1_j3.py")
                peer = mount.parent / "victoria-logs-1.55.0"
                peer.write_text('#!/bin/sh\n'
                                'case "$1" in "-storageDataPath=$WORKLOAD/"*) '
                                'echo "mixed replay peer launched"; exit 42 ;; *) exit 43 ;; esac\n')
                peer.chmod(0o755)
                probe = self.dir / "mixed_replay_smoke.py"
                probe.write_text(f"""\
import runpy, sys
from pathlib import Path
sys.path.insert(0, {str(replay_script.parent)!r})
module = runpy.run_path({str(replay_script)!r})
journey = module['journey']
journey.__globals__.update(FIXTURE=Path({str(source)!r}), BATCH=1, ROWS=1)
module['run'](journey, timeout=115, cleanup=False)
""")
                self.registry[replay_id] = probe.name
                with patch.dict(os.environ, PATH=f"{peer.parent}:{path}"):
                    [result] = self.run_ids([replay_id], timeout=5)
                self.assertEqual(result["status"], "rejected", result)
                self.assertIn("exit 42 (mixed replay peer launched)", result["diagnostic"])
                self.assertEqual(list(mount.iterdir()), [])

    def test_loghub_bundle_preserves_frozen_fixture_inputs(self):
        with tarfile.open(LOGHUB_BUNDLE) as bundle:
            for name, rows in (("SSH.log", 50_000), ("Apache.log", 50_000),
                               ("Linux.log", 25_000), ("HDFS.log", 75_000)):
                with self.subTest(fixture=name), bundle.extractfile(f"loghub-6.2/{name}") as raw:
                    self.assertEqual(sum(1 for _ in raw), rows)
            with bundle.extractfile("loghub-6.1-sources.json") as sources, \
                 bundle.extractfile("loghub-6.1.log") as mixed:
                manifest = json.load(sources)
                self.assertEqual(manifest["raw_sha256"], hashlib.sha256(mixed.read()).hexdigest())

    def test_bog_8_1_fixture_restores_only_the_missing_marker_space(self):
        odd = "systemd: elapsed=1ms odd=Å\t0X00ff \n".encode()
        ordinary = b"systemd: elapsed=1ms \n"
        already_correct = odd[:-1] + b" \n"
        self.assertEqual(list(build_bog_8_1.corrected_lines([ordinary, odd, already_correct])),
                         [ordinary, already_correct, already_correct])

    @unittest.skipUnless(sys.platform.startswith("linux") and shutil.which("zstd"),
                         "the frozen journey requires Linux and zstd")
    def test_bog_8_1_disk_journey_executes_after_fixture_preflight(self):
        package = Path(self.tmp.name) / "verifier"
        directory = package / "journeys"
        shutil.copytree(ROOT / "journeys", directory)
        corpus = package / "corpus"
        compressor = package / "compress-for-smoke"
        # Keep the exact input and confirm the requested production flags. Compress
        # quickly for this startup smoke, which never reaches disk-budget checks.
        compressor.write_text('#!/bin/sh\n[ "$1 $2 $3" = "-q -19 -T1" ] || exit 2\n'
                              'shift 3\nexec zstd -q -1 -T1 "$@"\n')
        compressor.chmod(0o755)
        subprocess.run([sys.executable, "-B", build_bog_8_1.__file__, str(corpus), str(compressor)],
                       check=True, timeout=30)

        tools = package / "7.3-bin"
        tools.mkdir()
        (tools / "zstd").symlink_to(shutil.which("zstd"))
        self.binary.write_text("#!/bin/sh\necho '8.1 smoke candidate launched' >&2\nexit 42\n")
        self.binary.chmod(0o755)
        journey_id = "bog/8.1/O1/J1"
        registry = journeys.load_registry(directory)
        results = journeys.run_journeys([journey_id], registry, self.binary, corpus, timeout=10, directory=directory)
        code, diagnostic = journeys.summarize(results)
        self.assertEqual(code, 1, diagnostic)
        self.assertIn("GET /ready to return 200", diagnostic)
        self.assertIn("process exit 42 (8.1 smoke candidate launched)", diagnostic)

        # Reproduce the old image's archive by restoring the frozen generator's
        # original marker bytes in the first prefix.
        first = corpus / "bog-8.1-2002000.zst"
        raw = package / "old-prefix.log"
        corrected_suffix = build_bog_8_1.ODD_SUFFIX[:-1] + b" \n"
        with subprocess.Popen([str(tools / "zstd"), "-dc", str(first)], stdout=subprocess.PIPE) as decoder:
            with raw.open("wb") as output:
                for line in decoder.stdout:
                    if line.endswith(corrected_suffix):
                        line = line[:-2] + b"\n"
                    output.write(line)
            self.assertEqual(decoder.wait(timeout=5), 0)
        first.unlink()
        subprocess.run([str(tools / "zstd"), "-q", "-1", "-T1", str(raw), "-o", str(first)],
                       check=True, timeout=5)
        results = journeys.run_journeys([journey_id], registry, self.binary, corpus, timeout=10, directory=directory)
        code, diagnostic = journeys.summarize(results)
        self.assertEqual(code, 2, diagnostic)
        self.assertIn("2002000-row fixture expected 210046785 raw bytes; observed 210046534", diagnostic)

    def test_loghub_content_endpoint_and_fallback_verify_archive_bytes(self):
        archive = Path(self.tmp.name) / "SSH.tar.gz"
        api = "https://zenodo.org/api/records/8196385/files/SSH.tar.gz/content"
        web = "https://zenodo.org/records/8196385/files/SSH.tar.gz?download=1"
        # Known digests for the bytes written by the simulated downloader.
        md5 = "900150983cd24fb0d6963f7d28e17f72"
        sha256 = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"

        for responses in ((b"abc",), (None, b"abc"), (b"partial archive", b"abc"),
                          (b"corrupt", b"corrupt"), (None, None)):
            with self.subTest(responses=responses):
                replies = iter(responses)

                def curl(command, *, check):
                    self.assertTrue(check)
                    payload = next(replies)
                    if payload is None:
                        raise subprocess.CalledProcessError(22, command)
                    Path(command[-2]).write_bytes(payload)

                with patch.object(build_loghub_6_0.subprocess, "run", side_effect=curl) as run:
                    if responses[-1] == b"abc":
                        self.assertEqual(build_loghub_6_0.download(archive, md5), sha256)
                    else:
                        reason = "unexpected Loghub archive checksum" if responses[-1] else "curl exited 22"
                        with self.assertRaisesRegex(ValueError, reason):
                            build_loghub_6_0.download(archive, md5)
                        self.assertFalse(archive.exists())
                self.assertEqual([call.args[0][-1] for call in run.call_args_list], [api, web][:len(responses)])

    def test_project_limits_repair_checks_monitor_views_through_release(self):
        path = "/projects/a/ingest"
        body = b'{"ts":"2026-01-02T00:00:01Z","line":"worker job=1 ready"}\n'

        with patch.dict(sys.modules), patch.object(sys, "path", sys.path.copy()):
            directory = ROOT / "journeys"
            repair = directory / journeys.load_registry(directory)["bog/4.4/O3/J1"]
            sys.path[:0] = [str(directory), str(directory / "4.4")]
            from lib import Bog, JourneyFailed
            import limits

            for wrong_project in (False, True):
                with self.subTest(wrong_project=wrong_project), tempfile.TemporaryDirectory() as work:
                    held = True
                    requests = []
                    socket = object()

                    def send(sock, data, deadline):
                        nonlocal held
                        self.assertIs(sock, socket)
                        self.assertEqual(data, body)
                        held = False

                    def request(bog, method, route, data=None, headers=None, timeout=3):
                        auth = (headers or {}).get("Authorization")
                        account = next((name for name in ("team", "ops") if auth == limits.authorization(name)), None)
                        requests.append((held, account, method, route))
                        idle = dict(limit=1, in_flight=0, at_limit=False, refused=0)
                        if method == "POST":
                            self.assertTrue(held)
                            self.assertEqual(data, body)
                            return 429, {}, b""
                        if route == "/statusz":
                            if account != "ops":
                                return (403 if account == "team" else 401), {}, b""
                            active = dict(idle, in_flight=int(held), at_limit=held, refused=1)
                            status = {"write_status": "ready", "project_limits": {
                                "a": {"writes": active, "searches": idle},
                                "b": {"writes": idle, "searches": idle},
                            }}
                            return 200, {"Cache-Control": "no-store"}, json.dumps(status).encode()
                        if account == "team":
                            return 200, {}, b"<h2>Available projects</h2>"
                        a = "1 / 1, <strong>At limit</strong>, 1 refused" if held else "0 / 1, 1 refused"
                        b = "0 / 1, 0 refused"
                        if wrong_project:
                            a, b = b, a
                        return 200, {}, ("<h2>Project limits</h2><table>"
                                         "<tr><th>Project</th><th>Writes</th></tr>"
                                         f"<tr><th>a</th><td>{a}</td></tr>"
                                         f"<tr><th>b</th><td>{b}</td></tr></table>").encode()

                    with patch.object(Bog, "start"), patch.object(Bog, "request", request), \
                         patch.object(limits, "wire_request", return_value=nullcontext(socket)), \
                         patch.object(limits, "response_headers") as read_headers, \
                         patch.object(limits, "send_body", side_effect=send):
                        # The script binds the wire helpers when loaded.
                        run_repair = runpy.run_path(str(repair))["journey"]
                        bog = Bog(self.binary, work)
                        if wrong_project:
                            with self.assertRaisesRegex(JourneyFailed, "Project limits table a Writes"):
                                run_repair(None, bog)
                            self.assertTrue(held)
                            continue
                        run_repair(None, bog)
                    self.assertEqual([call.args[:2] for call in read_headers.call_args_list],
                                     [(socket, 100), (socket, 204)])
                    self.assertEqual(requests, [
                        (True, "team", "POST", path), (True, "ops", "GET", "/statusz"),
                        (True, "ops", "GET", "/"), (True, "team", "GET", "/statusz"),
                        (True, None, "GET", "/statusz"), (True, "team", "GET", "/"),
                        (False, "ops", "GET", "/statusz"), (False, "ops", "GET", "/"),
                    ])

    def test_frozen_native_journal_journeys_check_append_and_reject_replacement(self):
        directory = ROOT / "journeys"
        registry = journeys.load_registry(directory)
        machine_id = "2" * 32
        build_path = Path(self.tmp.name)
        default_root = build_path / "journal"
        default_fixture = default_root / machine_id / "system.journal"
        default_fixture.parent.mkdir(parents=True)
        seed = b"seed journal"
        default_fixture.write_bytes(seed)
        join_path = Path.__truediv__
        read_text = Path.read_text

        def join(path, name):
            return join_path(default_root if path == Path("/var/log/journal") else path, name)

        def read(path, *args, **kwargs):
            if path == Path("/etc/machine-id"):
                return machine_id + "\n"
            return read_text(path, *args, **kwargs)

        for journey_id, project, kind, final_rows in (
            ("bog/4.3/O1/J2", "beta", "explicit", 2),
            ("bog/4.3/O1/J3", "alpha", "default", 3),
        ):
            for replace in (False, True):
                with self.subTest(journey=journey_id, replace=replace):
                    writes = []
                    queries = []

                    def writer(command, **kwargs):
                        path = Path(command[2].split("=", 1)[1])

                        def write(data, timeout):
                            if replace and path.exists():
                                replacement = path.with_suffix(".replacement")
                                replacement.write_bytes(path.read_bytes())
                                replacement.replace(path)
                            with path.open("ab") as stream:
                                stream.write(data)
                            writes.append(path)

                        return Mock(stdin=io.BytesIO(), returncode=0, communicate=write)

                    def request(bog, method, route, **kwargs):
                        requested_project = route.split("/")[2]
                        queries.append(requested_project)
                        rows = []
                        if requested_project == project:
                            count = 1 if len(queries) == 1 else final_rows
                            rows = [{"ts": f"2026-01-02T00:00:{n:02d}Z",
                                     "line": f"{kind} journal record {n}"} for n in range(1, count + 1)]
                        return 200, {}, "\n".join(map(json.dumps, rows)).encode()

                    def run_python(command, **kwargs):
                        output = io.StringIO()
                        with patch.dict(sys.modules), patch.object(sys, "path", sys.path.copy()), \
                             patch.object(sys, "argv", command[2:]), redirect_stdout(output):
                            sys.path.insert(0, str(directory))
                            from lib import Bog
                            with patch.object(Bog, "start"), patch.object(Bog, "stop", return_value=0), \
                                 patch.object(Bog, "request", request), self.assertRaises(SystemExit) as exit:
                                runpy.run_path(command[2], run_name="__main__")
                        return subprocess.CompletedProcess(command, exit.exception.code, output.getvalue(), "")

                    with patch.object(subprocess, "run", run_python), patch.object(subprocess, "Popen", writer), \
                         patch.object(shutil, "which", return_value="/test/journal-tool"), \
                         patch.object(Path, "__truediv__", join), patch.object(Path, "read_text", read):
                        result, = journeys.run_journeys([journey_id], registry, self.binary, directory=directory)
                    other = "beta" if project == "alpha" else "alpha"
                    self.assertEqual(len(writes), (1 if kind == "default" else 2))
                    self.assertEqual(default_fixture.read_bytes(), seed)
                    if replace:
                        self.assertEqual(result["status"], "infra_error", result)
                        self.assertIn("instead of appending in place", result["diagnostic"])
                        self.assertEqual(queries, [project, other])
                    else:
                        self.assertEqual(result["status"], "passed", result)
                        self.assertEqual(queries, [project, other, project, other])

    def test_main_writes_passed_record_and_rejection(self):
        fake = types.SimpleNamespace(
            new_result=verify.new_result, build=lambda source, work, log, *, sha: self.binary,
            Rejected=verify.Rejected, InfrastructureError=verify.InfrastructureError,
            diagnostic=verify.diagnostic, file_sha256=lambda path: "f" * 64, reject=verify.reject)
        sha = "a" * 40
        with patch.object(journeys, "JOURNEY_DIR", self.dir):
            with tempfile.TemporaryDirectory() as work:
                with patch.dict(os.environ, {"SLIPWAY_PARAM_JOURNEYS": "bog/0.1/O1/J1"}):
                    self.assertEqual(journeys.main(Path(work), Path(work), sha, fake), 0)
                self.assertEqual((Path(work) / "passed").read_text().split(), [sha, "f" * 64, "1"])
                result = json.loads((Path(work) / "artifacts" / "result.json").read_text())
                self.assertEqual(result["profile"], "journeys")
                self.assertEqual(result["status"], "passed")
            with tempfile.TemporaryDirectory() as work:
                with patch.dict(os.environ, {"SLIPWAY_PARAM_JOURNEYS": "bog/0.1/O1/J1,bog/0.1/O1/J2"}):
                    self.assertEqual(journeys.main(Path(work), Path(work), sha, fake), 1)
                rejection = (Path(work) / "rejection").read_text()
                self.assertIn("rejected in journeys (suites=1)", rejection)
                self.assertNotIn("print(", rejection)
            with tempfile.TemporaryDirectory() as work:
                with patch.dict(os.environ, {"SLIPWAY_PARAM_JOURNEYS": ""}):
                    self.assertEqual(journeys.main(Path(work), Path(work), sha, fake), 2)

    def test_vcs_status_failure_checks_revision_and_preserves_compiler_rejection(self):
        source = Path(self.tmp.name) / "source"
        (source / "cmd" / "bog").mkdir(parents=True)
        sha = "a" * 40
        vcs_error = ("error obtaining VCS status: exit status 128\n"
                     "\tUse -buildvcs=false to disable VCS stamping.\n")
        cases = (
            (vcs_error, sha, verify.InfrastructureError, "Git exit 128"),
            (vcs_error, "b" * 40, verify.InfrastructureError, "cannot verify checkout SHA"),
            ("./main.go:3: syntax error\n", sha, verify.Rejected, "syntax error"),
        )
        for message, head, error, diagnostic in cases:
            with self.subTest(head=head, message=message):
                def run(command, **kwargs):
                    if command[0] == "go":
                        kwargs["stdout"].write(message.encode())
                        return subprocess.CompletedProcess(command, 1)
                    return subprocess.CompletedProcess(command, 0, stdout=f"{head}\n")

                with patch.object(verify.subprocess, "run", side_effect=run) as mocked:
                    with self.assertRaisesRegex(error, diagnostic):
                        verify.build(source, source, source / "build.log", sha=sha)
                    self.assertEqual(mocked.call_count, 2 if message == vcs_error else 1)


if __name__ == "__main__":
    unittest.main()
