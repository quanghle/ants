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
    printf '[workspace.package]\nversion = "%s"\nrepository = "https://github.com/example/ants"\n' "$1" > Cargo.toml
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

# Stub the TSV returned by gh after its release filter.
cat >gh <<'SH'
#!/bin/sh
set -eu
[ "$1 $2 $3 $4 $5 $6" = 'api --hostname github.com --paginate repos/example/ants/releases?per_page=100 --jq' ]
[ ! -f lookup-fails ] || exit 1
cat releases.tsv
SH
chmod +x gh
export PATH="$PWD:$PATH"

commit_version 0.8.0 initial
commit_version 0.9.0 baseline
base=$(git rev-parse HEAD)
git tag v0.9.0
printf '%s\t%s\t%s\n' \
    2026-01-01T00:00:00Z false v0.9.0 >releases.tsv
git commit --allow-empty -qm 'unchanged (#1)'
reject 'greater than' v0.9.0 "$base" HEAD
commit_version 0.8.9 'older (#2)'
reject 'greater than' v0.9.0 "$base" HEAD
commit_version 0.10.0-rc.1 'Prerelease (#3)'
reject 'expected a final workspace version, found 0.10.0-rc.1' v0.9.0 "$base" HEAD
git checkout -q --detach "$base"
commit_version 0.10.0 'Release (ants-abc.2)'
git tag v0.10.0-rc.1
git tag v0.9.1
cp releases.tsv published-baseline.tsv
printf '%s\t%s\t%s\n' \
    2026-01-03T00:00:00Z true v0.10.0-rc.1 \
    2026-01-01T00:00:00Z false v0.9.0 >releases.tsv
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
grep -Fq 'Release (ants-abc.2)' out
reject 'found v0.9.0' v0.9.1 "$(git rev-parse 'v0.9.1^{commit}')" "$candidate"
touch lookup-fails
reject 'could not list published GitHub releases' v0.9.0 "$base" "$candidate"
if "$notes" "$candidate" >out 2>err; then
    echo "preview accepted a failed release lookup" >&2
    exit 1
fi
grep -Fq 'could not list published GitHub releases' err
"$notes" --since v0.9.0 "$candidate" >out
cmp out expected
rm lookup-fails
git tag v0.10.0 "$candidate"
"$notes" v0.10.0 >out
grep -Fq 'v0.9.0...v0.10.0' out
grep -Fq 'Release (ants-abc.2)' out
reject 'already exists' v0.9.0 "$base" "$candidate"
printf '%s\t%s\t%s\n' \
    2026-01-01T00:00:00Z false v0.9.0 \
    2026-01-04T00:00:00Z false v0.10.0 >releases.tsv
"$notes" v0.10.0 >out
grep -Fq 'v0.9.0...v0.10.0' out
git checkout -q --detach "$candidate"
commit_version 0.11.0 'Next release (#124)'
"$notes" --check v0.10.0 "$candidate" HEAD >out
grep -Fq 'Next release (#124)' out
if grep -Fq 'Release (ants-abc.2)' out; then
    echo "next release repeated a previously published change" >&2
    exit 1
fi
mv published-baseline.tsv releases.tsv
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

# Replay the mirror's missing releases with a published release on each side.
rm git
mkdir mirror-history
cd mirror-history
git init -q
git config user.email test@example.invalid
git config user.name Test
git config commit.gpgsign false
git config tag.gpgsign false
commit_version 0.13.0 'Published baseline (#130)'
git tag v0.13.0
commit_version 0.14.0 'First unpublished change (#140)'
git tag v0.14.0
commit_version 0.15.0 'Second unpublished change (#150)'
git tag v0.15.0
commit_version 0.15.1 'Published patch (#151)'
git tag v0.15.1
printf '%s\t%s\t%s\n' \
    2026-12-14T13:52:26Z false v0.15.1 \
    2026-12-12T05:03:06Z false v0.13.0 >releases.tsv
"$notes" v0.15.1 >out
grep -Fq 'v0.13.0...v0.15.1' out
grep -Fq 'First unpublished change (#140)' out
grep -Fq 'Second unpublished change (#150)' out
commit_version 0.16.0 'Next candidate (#160)'
candidate=$(git rev-parse HEAD)
base=$(git rev-parse 'v0.15.1^{commit}')
"$notes" --check v0.15.1 "$base" "$candidate" >out
grep -Fq 'Next candidate (#160)' out
if grep -Fq 'unpublished change' out; then
    echo "next candidate repeated the changes included in v0.15.1" >&2
    exit 1
fi
