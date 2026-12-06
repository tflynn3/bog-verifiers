#!/bin/sh
# Build the frozen bundle offline on the filesystem that backs the workload claim.
set -eu
repo=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)

. "$repo/infrastructure/bog84_density_check.sh"

if [ "$#" -eq 2 ] && [ "$1" = --check ]; then
    bog84_check_density "$2/density" || exit 2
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
bog84_check_density "$stage/density" || exit 2
# A single rename replaces an empty directory and fails if another provisioner
# published a complete bundle in the meantime.
python3 - "$stage/density" "$destination" <<'PY'
import os
import sys

os.rename(sys.argv[1], sys.argv[2])
PY
