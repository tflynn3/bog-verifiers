#!/bin/sh
# Build the frozen bundle offline on the filesystem that backs the workload claim.
set -eu
repo=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)

check_bundle() {
    PYTHONPATH="$repo" python3 -B - "$1" <<'PY'
import os
import re
import subprocess
import sys

from journeys import BOG84_DENSITY_PARAM, bog84_density_bundle

try:
    if os.geteuid() == 0:
        os.setgroups([])
        os.setgid(65532)
        os.setuid(65532)
    root = bog84_density_bundle(dict(os.environ, **{BOG84_DENSITY_PARAM: sys.argv[1]}))
    entries = (root / "SHA256SUMS").read_text(encoding="ascii").splitlines()
    names = sorted(re.findall(r"^[0-9a-f]{64}  ([^/\n]+)$", "\n".join(entries), re.MULTILINE))
    if len(entries) != 4 or names != ["density.json", "density.ndjson", "prefix-19.zst", "prefix-3.zst"]:
        raise ValueError("SHA256SUMS must cover all four frozen density files exactly once")
    subprocess.run(["sha256sum", "-c", "SHA256SUMS"], cwd=root, timeout=6, check=True)
except (OSError, ValueError, subprocess.SubprocessError) as exc:
    sys.exit(f"O2/J3 density bundle: {exc}")
PY
}

if [ "$#" -eq 2 ] && [ "$1" = --check ]; then
    check_bundle "$2/density" || exit 2
    exit 0
fi
if [ "$#" -ne 3 ]; then
    echo "usage: $0 ARCHIVE_DIRECTORY CLP_CORE_EXECUTABLE WORKLOAD_DIRECTORY | $0 --check WORKLOAD_DIRECTORY" >&2
    exit 2
fi

workload=$3
destination="$workload/density"
check_destination() {
    python3 - "$destination" <<'PY'
import sys
from pathlib import Path

path = Path(sys.argv[1])
if path.is_symlink() or (path.exists() and (not path.is_dir() or any(path.iterdir()))):
    sys.exit(f"Density bundle path already occupied: {path}")
PY
}
# Kubelet can create an empty subPath before the bundle is provisioned.
check_destination || exit 2
umask 022
stage=$(mktemp -d "$workload/.density.XXXXXXXX")
trap 'python3 -c "import shutil, sys; shutil.rmtree(sys.argv[1])" "$stage"' EXIT
trap 'exit 2' HUP INT TERM
archives=$(PYTHONPATH="$repo" python3 -B -m infrastructure.prepare_bog84_density "$1" "$stage/archives") || exit 2
python3 -B "$repo/journeys/8.4/density_fixture.py" "$archives" "$stage/density" "$2" || exit 2
# Let the verifier UID traverse the completed stage before it is published.
chmod 0711 "$stage"
check_bundle "$stage/density" || exit 2
# A single rename replaces an empty directory and fails if another provisioner
# published a complete bundle in the meantime.
python3 - "$stage/density" "$destination" <<'PY'
import os
import sys

os.rename(sys.argv[1], sys.argv[2])
PY
