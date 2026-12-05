#!/bin/sh
# Build the frozen bundle offline on the filesystem that backs the workload claim.
set -eu
if [ "$#" -ne 3 ]; then
    echo "usage: $0 ARCHIVE_DIRECTORY CLP_CORE_EXECUTABLE WORKLOAD_DIRECTORY" >&2
    exit 2
fi

repo=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
workload=$3
destination="$workload/density"
if [ -e "$destination" ] || [ -L "$destination" ]; then
    echo "Density bundle already exists at $destination" >&2
    exit 2
fi
umask 022
stage=$(mktemp -d "$workload/.density.XXXXXXXX")
trap 'python3 -c "import shutil, sys; shutil.rmtree(sys.argv[1])" "$stage"' EXIT
trap 'exit 2' HUP INT TERM
archives=$(PYTHONPATH="$repo" python3 -B -m infrastructure.prepare_bog84_density "$1" "$stage/archives")
python3 -B "$repo/journeys/8.4/density_fixture.py" "$archives" "$stage/density" "$2"
(cd "$stage/density" && sha256sum -c SHA256SUMS)
# Publish the complete directory in one rename. Fail if another provisioner won.
mv -T -n -- "$stage/density" "$destination"
if [ -d "$stage/density" ]; then
    echo "Density bundle already exists at $destination" >&2
    exit 2
fi
