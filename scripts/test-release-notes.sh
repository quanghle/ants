#!/bin/sh
# Exercise final release rehearsals against isolated commits and tags.
set -eu
notes=$(cd "$(dirname "$0")" && pwd)/release-notes.sh
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cd "$tmp"
git init -q
git config user.email test@example.invalid
git config user.name Test
git config commit.gpgsign false
git config tag.gpgsign false

commit_version() {
    printf '[workspace.package]\nversion = "%s"\n' "$1" > Cargo.toml
    git add Cargo.toml
    git commit -qm "$2"
}

reject() {
    message=$1
    shift
    if "$notes" --check "$@" >out 2>err || ! grep -Fq "$message" err; then
        cat err >&2
        echo "expected rejection: $message" >&2
        exit 1
    fi
}

commit_version 0.8.0 initial
commit_version 0.9.0 baseline
base=$(git rev-parse HEAD)
git tag v0.9.0
git commit --allow-empty -qm 'unchanged (#1)'
reject 'greater than' v0.9.0 "$base" HEAD
commit_version 0.8.9 'older (#2)'
reject 'greater than' v0.9.0 "$base" HEAD
commit_version 0.10.0-rc.1 'Prerelease (#3)'
reject 'expected a final workspace version, found 0.10.0-rc.1' v0.9.0 "$base" HEAD
git checkout -q --detach "$base"
commit_version 0.10.0 'Release (ants-abc.2)'
git tag v0.10.0-rc.1
mkdir -p docs/spec
touch docs/spec/example
git add docs
git commit -qm 'Spec without a reference'
echo change > file
git add file
git commit -qm 'Change (#123)'
candidate=$(git rev-parse HEAD)
for crate in ants-daemon ants-sense ants-proto ants-trail ants-test-support; do
    git checkout -q --detach "$candidate"
    commit_version 0.11.0 "Fix $crate reload"
    reject "Fix $crate reload" v0.9.0 "$base" HEAD
done
git checkout -q --detach "$candidate"
commit_version 0.11.0 'Fix ants-daemon reload (ants-gelpo)'
"$notes" --check v0.9.0 "$base" HEAD >out
commit_version 0.12.0 'Missing reference'
reject 'Missing reference' v0.9.0 "$base" HEAD
reject 'expected v0.8.0' v0.8.0 "$base" "$candidate"
reject 'points to' v0.9.0 "$candidate" "$candidate"
"$notes" --check v0.9.0 "$base" "$candidate" >out
"$notes" "$candidate" >expected
cmp out expected
git tag v0.10.0
reject 'already exists' v0.9.0 "$base" "$candidate"
git tag -d v0.10.0 >/dev/null

# Both parents are in the baseline history, leaving only the merge in the range.
merge=$(git commit-tree "$candidate^{tree}" -p "$base" -p "$base^" -m merge)
reject 'empty release range' v0.9.0 "$base" "$merge"

# Make commit subjects vary between invocations.
export REAL_GIT=$(command -v git)
cat >git <<'SH'
#!/bin/sh
if [ "$1" = log ]; then
    if [ "$2" = -1 ]; then echo "- changing $$ (#1)"; exit 0; fi
fi
exec "$REAL_GIT" "$@"
SH
chmod +x git
export PATH="$PWD:$PATH"
reject 'differ between runs' v0.9.0 "$base" "$candidate"
