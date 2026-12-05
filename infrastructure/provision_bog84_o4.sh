#!/bin/sh
# Run as root on bog-linux-01 with the pinned Linux ClickHouse executable.
set -eu

fail() {
    printf 'Bog 8.4 O4 provisioning: %s\n' "$1" >&2
    exit 2
}

[ "$#" -eq 1 ] || fail "usage: $0 CLICKHOUSE_EXECUTABLE"
[ "$(id -u)" = 0 ] || fail "run as root on bog-linux-01"
[ "$(hostname -s)" = bog-linux-01 ] || fail "expected bog-linux-01"
[ -f "$1" ] && [ -r "$1" ] || fail "cannot read ClickHouse executable $1"

root=/srv/bog-84-workload
for path in "$root" "$root/scratch" "$root/tools"; do
    [ ! -L "$path" ] || fail "$path is a symbolic link"
done

require_ext4() {
    filesystem=$(findmnt -n -o FSTYPE --target "$1") || fail "cannot inspect $1"
    [ "$filesystem" = ext4 ] || fail "$1 is on $filesystem and requires ext4"
}

if [ -e "$root" ]; then
    require_ext4 "$root"
else
    require_ext4 /srv
fi
install -d -m 0755 -o 0 -g 0 "$root"
for path in "$root/scratch" "$root/tools"; do
    if [ -e "$path" ]; then
        require_ext4 "$path"
    fi
done
install -d -m 0700 -o 65532 -g 65532 "$root/scratch"
install -d -m 0755 -o 0 -g 0 "$root/tools"

as_verifier() {
    setpriv --reuid=65532 --regid=65532 --clear-groups --no-new-privs "$@"
}

as_verifier sh -c 'p=$(mktemp -d "$1/.probe.XXXXXXXX") && rmdir "$p"' sh "$root/scratch" ||
    fail "UID 65532 cannot create private scratch in $root/scratch"

stage=$(mktemp -d "$root/tools/.clickhouse.XXXXXXXX")
trap 'rm -rf -- "$stage"' EXIT
trap 'exit 2' HUP INT TERM
chmod 0755 "$stage"
install -m 0755 -o 0 -g 0 -- "$1" "$stage/clickhouse"
version=$(as_verifier timeout -k 1s 5s "$stage/clickhouse" local --version) ||
    fail "ClickHouse cannot start as UID 65532"
printf '%s\n' "$version" | grep -Eq '(^|[^0-9.])26\.12\.1\.1370([^0-9.]|$)' ||
    fail "expected ClickHouse 26.12.1.1370, got $version"
mv -fT -- "$stage/clickhouse" "$root/tools/clickhouse"
printf 'Prepared ext4 scratch and ClickHouse 26.12.1.1370 under %s\n' "$root"
