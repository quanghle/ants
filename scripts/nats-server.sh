#!/bin/sh
# Fetch the nats-server release pinned in crates/ants/nats-server.sha256 for one platform: download its archive from
# GitHub, check it against the pinned SHA-256 digest, and put nats-server (nats-server.exe for Windows) and its
# license, as LICENSE-nats-server, into a directory. CI runs its tests with it; the release workflow packs it beside
# ants.
#
# With NATS_SERVER_CACHE set to a directory, an archive found there whose digest matches the pin is used without any
# download, and a downloaded one is kept there; one not matching is downloaded again. The download gives up on a
# connect after 15 s and on an attempt after 60 s, and retries at most 3 times, none starting after 150 s: an
# unreachable GitHub costs a CI job at most 210 s, not its time limit.
#
#   scripts/nats-server.sh PLATFORM DIR   # PLATFORM as nats-server releases name it: linux-amd64, linux-arm64,
#                                         # darwin-arm64, darwin-amd64 or windows-amd64
#   scripts/nats-server.sh --version      # print the pinned version
set -eu

die() {
    printf 'nats-server.sh: %s\n' "$*" >&2
    exit 1
}

pinned=$(cd "$(dirname "$0")/.." && pwd)/crates/ants/nats-server.sha256

if [ "${1-}" = --version ]; then
    sed -n 's/^[0-9a-f]\{64\}  nats-server-\(v.*\)-linux-amd64\.tar\.gz$/\1/p' "$pinned"
    exit 0
fi
[ $# -eq 2 ] || die "usage: scripts/nats-server.sh PLATFORM DIR | --version"
platform=$1
dir=$2

line=$(grep -E "^[0-9a-f]{64}  nats-server-v[^ ]*-$platform\.(tar\.gz|zip)\$" "$pinned") ||
    die "no nats-server pinned for $platform in $pinned"
digest=${line%% *}
archive=${line##* }
version=${archive#nats-server-}
version=${version%-"$platform".*}
stem=${archive%.tar.gz}
stem=${stem%.zip}
exe=nats-server
case $platform in windows-*) exe=nats-server.exe ;; esac

sha256() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | cut -d ' ' -f 1
    else
        shasum -a 256 "$1" | cut -d ' ' -f 1
    fi
}

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cache=${NATS_SERVER_CACHE-}
from=
if [ -n "$cache" ] && [ -f "$cache/$archive" ]; then
    if [ "$(sha256 "$cache/$archive")" = "$digest" ]; then
        cp "$cache/$archive" "$tmp/$archive"
        from="cached in $cache"
    else
        printf 'nats-server.sh: %s/%s does not match the pin: downloading it again\n' "$cache" "$archive" >&2
    fi
fi
if [ -z "$from" ]; then
    curl -fsSL --connect-timeout 15 --max-time 60 --retry 3 --retry-delay 5 --retry-max-time 150 --retry-all-errors \
        -o "$tmp/$archive" "https://github.com/nats-io/nats-server/releases/download/$version/$archive"
    actual=$(sha256 "$tmp/$archive")
    [ "$actual" = "$digest" ] || die "$archive has SHA-256 digest $actual, not the pinned $digest"
    from=downloaded
    # A copy renamed into place, so that a job reading the cache at once never sees half an archive.
    if [ -n "$cache" ] && mkdir -p "$cache" 2>/dev/null && cp "$tmp/$archive" "$cache/.$archive.$$" 2>/dev/null; then
        mv -f "$cache/.$archive.$$" "$cache/$archive"
    elif [ -n "$cache" ]; then
        rm -f "$cache/.$archive.$$" 2>/dev/null || :
        printf 'nats-server.sh: cannot keep %s in %s\n' "$archive" "$cache" >&2
    fi
fi
case $archive in
*.zip) if command -v 7z >/dev/null 2>&1; then 7z x -bso0 -o"$tmp" "$tmp/$archive"; else unzip -q "$tmp/$archive" -d "$tmp"; fi ;;
*) tar -xzf "$tmp/$archive" -C "$tmp" ;;
esac
mkdir -p "$dir"
cp "$tmp/$stem/$exe" "$dir/$exe"
cp "$tmp/$stem/LICENSE" "$dir/LICENSE-nats-server"
chmod +x "$dir/$exe"
printf 'nats-server %s (%s, %s) in %s\n' "$version" "$platform" "$from" "$dir"
