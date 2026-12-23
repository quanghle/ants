#!/usr/bin/env bash
# Build the archive layout of a release target from already-built binaries; never publishes.
set -euo pipefail

target=$1
nats=$2
name=$3
profile=${4:-release}
dist=${5:-dist}
root=$(cd "$(dirname "$0")/.." && pwd)
build_dir=$root/target/$target/$profile
if [ ! -d "$build_dir" ] && [ "$target" = "$(rustc -vV | sed -n 's/^host: //p')" ]; then
    build_dir=$root/target/$profile
fi
mkdir -p "$dist"
case "$target" in
  *windows*) suffix=.exe; windows=1 ;;
  *) suffix=; windows= ;;
esac

package() {
    role=$1; shift
    dir=ants-$role-$name-$target
    mkdir -p "$dist/$dir"
    for binary in "$@"; do
        "$build_dir/$binary$suffix" --version
        cp "$build_dir/$binary$suffix" "$dist/$dir/"
    done
    cp "$root/LICENSE" "$root/README.md" "$dist/$dir/"
    if [ "$role" != cli ]; then
        cp -R "$root/api" "$dist/$dir/"
        cp "$dist/nats/nats-server" "$dist/nats/LICENSE-nats-server" "$dist/$dir/"
        "$dist/$dir/nats-server" --version
    fi
    if [ -n "$windows" ]; then
        (cd "$dist" && 7z a -tzip -bso0 "$dir.zip" "$dir")
    else
        tar -czf "$dist/$dir.tar.gz" -C "$dist" "$dir"
    fi
    rm -r "$dist/$dir"
}

package cli ants
if [ -z "$windows" ]; then
    "$root/scripts/nats-server.sh" "$nats" "$dist/nats"
    package node ants-node ants
    package server ants-server ants-node ants
    rm -r "$dist/nats"
fi
if [ "$target" = x86_64-unknown-linux-gnu ]; then
    cp "$root/api/openapi.json" "$dist/openapi.json"
    tar -czf "$dist/api-vectors.tar.gz" -C "$root/api" vectors
fi
python3 "$root/scripts/test-release-packaging.py" --dist "$dist" --target "$target" --version "$name"
