#!/bin/sh
# Run as root on bog-linux-01 to prepare or check benchmark inputs.
set -eu

fail() {
    printf 'Bog 8.4 workload provisioning: %s\n' "$1" >&2
    exit 2
}

if [ "${1:-}" = --publish-density ]; then
    [ "$#" -eq 2 ] || fail "usage: $0 --publish-density STAGED_BUNDLE"
else
    [ "$#" -eq 1 ] || fail "usage: $0 {--scratch-only|--check-scratch|--check-o4|--check-o2|--check-o2-j2|--check-o2-j3|CLICKHOUSE_EXECUTABLE}"
fi
[ "$(id -u)" = 0 ] || fail "run as root on bog-linux-01"
case "$1" in
    --check-o4) worker=${BOG84_WORKLOAD_NODE:-bog-linux-01} ;;
    *) worker=${BOG84_O2_NODE:-${BOG84_WORKLOAD_NODE:-bog-linux-01}} ;;
esac
[ "$(hostname -s)" = "$worker" ] || fail "expected $worker"
root=${BOG84_WORKLOAD_ROOT:-/srv/bog-84-workload}
case "$root" in
    */|*//*|*/./*|*/../*|*/.|*/..) fail "BOG84_WORKLOAD_ROOT must be a dedicated absolute directory" ;;
    /*) ;;
    *) fail "BOG84_WORKLOAD_ROOT must be an absolute directory" ;;
esac
for path in "$root" "$root/scratch"; do
    [ ! -L "$path" ] || fail "$path is a symbolic link"
done
case "$1" in
    --scratch-only|--check-scratch|--check-o2-j3|--publish-density) ;;
    *) [ ! -L "$root/tools" ] || fail "$root/tools is a symbolic link" ;;
esac

require_ext4() {
    filesystem=$(findmnt -n -o FSTYPE --target "$1") || fail "cannot inspect $1"
    [ "$filesystem" = ext4 ] || fail "$1 is on $filesystem and requires ext4"
}

as_verifier() {
    setpriv --reuid=65532 --regid=65532 --clear-groups --no-new-privs "$@"
}

require_scratch_layout() {
    # Kubernetes binds the local PV root before resolving the scratch subPath.
    # A separate mount at scratch can hide what that nonrecursive bind exposes.
    require_ext4 "$root"
    require_ext4 "$root/scratch"
    root_mount=$(findmnt -n -o ID --target "$root") || fail "cannot inspect mount for $root"
    scratch_mount=$(findmnt -n -o ID --target "$root/scratch") || fail "cannot inspect mount for $root/scratch"
    [ -n "$root_mount" ] && [ "$root_mount" = "$scratch_mount" ] ||
        fail "$root/scratch must be on the same mount as the local PV root $root"
}

check_scratch() {
    require_scratch_layout
    as_verifier sh -c 'p=$(mktemp -d "$1/.probe.XXXXXXXX") && rmdir "$p"' sh "$root/scratch" ||
        fail "UID 65532 cannot create private scratch in $root/scratch"
}

check_clickhouse() {
    version=$(as_verifier timeout -k 1s 5s "$1" local --version) ||
        fail "ClickHouse cannot start as UID 65532 at $1"
    printf '%s\n' "$version" | grep -Eq '(^|[^0-9.])26\.12\.1\.1370([^0-9.]|$)' ||
        fail "expected ClickHouse 26.12.1.1370, got $version"
}

load_density_check() {
    # Remote preflight supplies this function before the script on stdin.
    if ! command -v bog84_check_density >/dev/null 2>&1; then
        . "$(dirname -- "$0")/bog84_density_check.sh"
    fi
}

case "$1" in
--publish-density)
    source=$2
    [ "$(dirname -- "$source")" = "$root" ] && [ -d "$source" ] && [ ! -L "$source" ] ||
        fail "expected a staged bundle directory directly under $root"
    case "${source##*/}" in
        ''|.|..|scratch|tools|density) fail "expected a dedicated density staging directory" ;;
    esac
    check_scratch
    load_density_check
    bog84_check_density "$source" || exit 2
    # Rename on the same filesystem. An empty kubelet subPath can be
    # replaced atomically, while an occupied directory fails untouched.
    python3 -B - "$source" "$root/density" <<'PY' || exit 2
import os
import sys

try:
    os.rename(sys.argv[1], sys.argv[2])
except OSError as exc:
    sys.exit(f"Cannot publish O2/J3 density bundle: {exc}")
PY
    printf 'Published verified O2/J3 density bundle at %s/density\n' "$root"
    exit 0
    ;;
--check-scratch)
    check_scratch
    printf 'Verified ext4 scratch for UID 65532 at %s\n' "$root/scratch"
    exit 0
    ;;
--check-o4|--check-o2|--check-o2-j2|--check-o2-j3)
    failed=0
    (check_scratch) || failed=2
    if [ "$1" != --check-o2-j3 ]; then
        (check_clickhouse "$root/tools/clickhouse") || failed=2
    fi
    if [ "$1" != --check-o2-j2 ] && [ "$1" != --check-o4 ]; then
        load_density_check
        bog84_check_density "$root/density" || failed=2
    fi
    [ "$failed" -eq 0 ] || exit "$failed"
    printf 'Verified worker inputs for %s as UID 65532 under %s\n' "$1" "$root"
    exit 0
    ;;
esac

if [ "$1" != --scratch-only ]; then
    [ -f "$1" ] && [ -r "$1" ] || fail "cannot read ClickHouse executable $1"
fi

if [ -e "$root" ]; then
    require_ext4 "$root"
else
    require_ext4 "$(dirname -- "$root")"
fi
if [ -e "$root/scratch" ]; then
    require_scratch_layout
fi
install -d -m 0755 -o 0 -g 0 "$root"
install -d -m 0700 -o 65532 -g 65532 "$root/scratch"

check_scratch

if [ "$1" = --scratch-only ]; then
    printf 'Prepared ext4 scratch for UID 65532 at %s\n' "$root/scratch"
    exit 0
fi

if [ -e "$root/tools" ]; then
    require_ext4 "$root/tools"
fi
install -d -m 0755 -o 0 -g 0 "$root/tools"
stage=$(mktemp -d "$root/tools/.clickhouse.XXXXXXXX")
trap 'rm -rf -- "$stage"' EXIT
trap 'exit 2' HUP INT TERM
chmod 0755 "$stage"
install -m 0755 -o 0 -g 0 -- "$1" "$stage/clickhouse"
check_clickhouse "$stage/clickhouse"
mv -fT -- "$stage/clickhouse" "$root/tools/clickhouse"
printf 'Prepared ext4 scratch and ClickHouse 26.12.1.1370 under %s\n' "$root"
