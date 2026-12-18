#!/usr/bin/env bash
# Tests of scripts/nats-server.sh, which installs the pinned nats-server: it downloads with a bounded connect timeout,
# attempt time and retries; with NATS_SERVER_CACHE an archive there matching the pin is used with no download, a
# downloaded one is kept there, one not matching is downloaded again, and an unwritable cache only warns; an archive
# not matching the pin is refused and never cached. Runs in a second in a throwaway directory, with a stand-in pin,
# archive and curl.
set -euo pipefail

script=$(cd "$(dirname "$0")" && pwd)/nats-server.sh
work=$(mktemp -d)
failed=
cleanup() {
    if [ -n "$failed" ]; then echo "test-nats-server: work directory kept: $work" >&2; else rm -rf "$work"; fi
}
trap cleanup EXIT

fail() {
    failed=1
    printf 'test-nats-server: FAIL: %s\n' "$*" >&2
    cat "$work/log" >&2 2>/dev/null || true
    exit 1
}

sha256() {
    if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | cut -d ' ' -f 1; else shasum -a 256 "$1" | cut -d ' ' -f 1; fi
}

# A checkout holding the script and a pin of a stand-in release, whose archive the stand-in curl serves.
stem=nats-server-v9.9.9-linux-amd64
archive=$stem.tar.gz
mkdir -p "$work/repo/scripts" "$work/repo/crates/ants" "$work/release/$stem" "$work/bin"
cp "$script" "$work/repo/scripts/nats-server.sh"
printf '#!/bin/sh\necho nats-server v9.9.9\n' >"$work/release/$stem/nats-server"
echo "stand-in license" >"$work/release/$stem/LICENSE"
tar -czf "$work/$archive" -C "$work/release" "$stem"
printf '%s  %s\n' "$(sha256 "$work/$archive")" "$archive" >"$work/repo/crates/ants/nats-server.sha256"
echo "garbage" >"$work/bad.tar.gz"

# The stand-in curl logs its arguments and, as $work/serve says, writes the archive to its -o path, writes another
# file there, or fails as a timed-out connect does.
cat >"$work/bin/curl" <<EOF
#!/bin/sh
echo "\$*" >>"$work/curl.log"
out=
while [ \$# -gt 0 ]; do [ "\$1" = -o ] && out=\$2; shift; done
case \$(cat "$work/serve") in
good) cp "$work/$archive" "\$out" ;;
bad) cp "$work/bad.tar.gz" "\$out" ;;
*) echo "curl: (28) Connection timed out" >&2; exit 28 ;;
esac
EOF
chmod +x "$work/bin/curl"
export PATH=$work/bin:$PATH

# Runs the script into a fresh directory with $1 as NATS_SERVER_CACHE (none if empty), the stand-in curl serving $2.
install() {
    rm -rf "$work/out" "$work/curl.log"
    : >"$work/curl.log"
    echo "$2" >"$work/serve"
    NATS_SERVER_CACHE=$1 "$work/repo/scripts/nats-server.sh" linux-amd64 "$work/out" >"$work/log" 2>&1
}
installed() {
    [ -x "$work/out/nats-server" ] && [ -f "$work/out/LICENSE-nats-server" ] || fail "nats-server not installed"
}
curl_calls() { wc -l <"$work/curl.log" | tr -d ' '; }

# Without a cache: downloaded with every bound on the connect, the attempt and the retries.
install "" good || fail "download without a cache"
installed
grep -q "(linux-amd64, downloaded)" "$work/log" || fail "log does not say downloaded"
for flag in "--connect-timeout 15" "--max-time 60" "--retry 3" "--retry-max-time 150" "--retry-all-errors"; do
    grep -q -- "$flag" "$work/curl.log" || fail "curl not called with $flag"
done

# A first run with a cache downloads and keeps the archive; a second uses it without curl, which now fails.
cache=$work/cache
install "$cache" good || fail "download into an empty cache"
installed
cmp -s "$cache/$archive" "$work/$archive" || fail "downloaded archive not kept in the cache"
[ -z "$(find "$cache" -name '.*' -type f)" ] || fail "a temporary file left in the cache"
install "$cache" stalled || fail "cached archive not used while GitHub is unreachable"
installed
[ "$(curl_calls)" = 0 ] || fail "curl called with a valid cached archive"
grep -q "cached in $cache" "$work/log" || fail "log does not say cached"

# A cached archive not matching the pin is downloaded again and replaced.
cp "$work/bad.tar.gz" "$cache/$archive"
install "$cache" good || fail "download after a bad cached archive"
installed
grep -q "does not match the pin" "$work/log" || fail "bad cached archive not reported"
cmp -s "$cache/$archive" "$work/$archive" || fail "bad cached archive not replaced"

# An unwritable cache only warns.
echo "a file" >"$work/not-a-dir"
install "$work/not-a-dir/cache" good || fail "an unwritable cache failed the install"
installed
grep -q "cannot keep" "$work/log" || fail "unwritable cache not reported"

# A failed download fails, and a download not matching the pin is refused and never cached.
if install "" stalled; then fail "a failed download succeeded"; fi
[ ! -e "$work/out/nats-server" ] || fail "nats-server installed after a failed download"
rm -rf "$cache"
if install "$cache" bad; then fail "an archive not matching the pin was installed"; fi
grep -q "not the pinned" "$work/log" || fail "digest mismatch not reported"
[ ! -e "$cache/$archive" ] || fail "an archive not matching the pin was cached"

echo "test-nats-server: ok"
