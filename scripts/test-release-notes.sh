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

workflow=$(git -C "$(dirname "$notes")" rev-parse --show-toplevel)/.github/workflows

commit_version() {
    printf '[workspace.package]\nversion = "%s"\nrepository = "https://github.com/example/ants"\n' "$1" > Cargo.toml
    git add Cargo.toml
    git commit -qm "$2"
}

commit_file() {
    mkdir -p "$(dirname "$1")"
    echo "$2" >"$1"
    git add "$1"
    git commit -qm "$3"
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

workflow_contract() {
    python3 - "$workflow" <<'PY'
import pathlib
import re
import sys

workflows = pathlib.Path(sys.argv[1])
release = (workflows / "release.yml").read_text()
ci = (workflows / "ci.yml").read_text()
e2e = (workflows / "e2e.yml").read_text()

def section(text, start, end):
    assert start in text, start
    rest = text.split(start, 1)[1]
    assert end in rest, end
    return rest.split(end, 1)[0] + end

dispatch = section(release, "  workflow_dispatch:\n", "\npermissions:")
assert re.search(r"(?m)^      allow_unbumped:\n", dispatch)
assert re.search(r"(?m)^        type: boolean\n", dispatch)
assert re.search(r"(?m)^        default: false\n", dispatch)
assert re.search(r"(?m)^        default: v0\.18\.0$", dispatch)
assert re.search(r"(?m)^        default: '288d159d2f3401ce24cba248bc8e7f138746aa57'$", dispatch)
version = section(release, "  version:\n", "  checks:\n")
notes = section(version, "      - name: Release notes\n", "      - uses: actions/upload-artifact")
assert "ALLOW_UNBUMPED: ${{ github.event_name == 'workflow_dispatch' && inputs.allow_unbumped == true }}" in notes
assert 'if [ "$GITHUB_EVENT_NAME" = workflow_dispatch ]; then' in notes
assert 'if [ "$ALLOW_UNBUMPED" = true ]; then' in notes
assert 'set -- --allow-unbumped' in notes
assert 'scripts/release-notes.sh --check "$@" "$BASE_TAG" "$BASE_SHA" "$GITHUB_SHA"' in notes
assert 'scripts/release-notes.sh "$REV"' in notes
assert 'if [ "$REF_TYPE" = tag ]; then' in version
assert '*) echo "tag $REF_NAME does not match version $version in Cargo.toml" >&2; exit 1 ;;' in version
assert "if: needs.version.outputs.ci-passed != 'true'" in release
assert "uses: ./.github/workflows/ci.yml" in release
assert "workflow_call:" in ci
assert re.search(r"(?m)^      - run: cargo test$", ci)
assert "      - run: scripts/test-release-notes.sh" in ci
e2e_job = section(release, "  e2e:\n", "  build:\n")
assert "    uses: ./.github/workflows/e2e.yml" in e2e_job
assert "    needs:" not in e2e_job
assert "workflow_call:" in e2e
assert len(re.findall(r"target: ([\w-]+)", release)) == 4
for target in ("x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu", "aarch64-apple-darwin", "x86_64-pc-windows-msvc"):
    assert f"target: {target}" in release
gate = section(release, "  release:\n", "    needs: [version, checks, build, e2e]")
assert "github.event_name == 'push' && github.ref_type == 'tag'" in gate
assert "needs.build.result == 'success'" in gate
assert "needs.checks.result == 'success' || needs.checks.result == 'skipped'" in gate
assert "needs.e2e.result == 'success'" in gate
assert "needs: [version, checks, build, e2e]" in gate
PY
}

if "$notes" --allow-unbumped >out 2>err || ! grep -Fq -- '--allow-unbumped requires --check' err; then
    cat err >&2
    echo "expected rejection: --allow-unbumped requires --check" >&2
    exit 1
fi
"$notes" --help >out
grep -Fq 'Release notes from git' out
if grep -Fq 'set -eu' out; then
    echo "help leaked script code" >&2
    exit 1
fi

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
git branch -f fixture-start HEAD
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
merge=$(git commit-tree "$candidate^{tree}" -p "$base" -p "$base^" -m 'Merge without a range (#599)')
reject 'empty release range' v0.9.0 "$base" "$merge"

# Multi-commit branches are represented by their first-parent merge subjects. Include mixed merges in Changes and
# spec-only merges in Spec; unreferenced intermediates never appear, even when they changed docs/spec.
git checkout -q fixture-start
git checkout -qb feature
commit_file branch.txt first 'Unreferenced intermediate change'
commit_file docs/spec/feature.txt first 'Unreferenced intermediate spec'
feature=$(git rev-parse HEAD)
git checkout -q fixture-start
git merge -q --no-ff "$feature" -m 'Merged change (#428)'
mixed=$(git rev-parse HEAD)
"$notes" --check v0.9.0 "$base" "$mixed" >out
grep -Fq '## Changes' out
grep -Fq 'Merged change (#428)' out
if grep -Fq 'Unreferenced intermediate' out; then
    echo "first-parent notes leaked branch commits" >&2
    exit 1
fi
if grep -Fq '## Spec' out; then
    echo "mixed merge was classified as spec-only" >&2
    exit 1
fi
git checkout -qb spec-feature "$mixed"
commit_file docs/spec/spec-only.txt one 'Unreferenced spec-only intermediate'
commit_file docs/spec/spec-only.txt two 'Unreferenced second spec-only intermediate'
spec_feature=$(git rev-parse HEAD)
git checkout -q --detach "$mixed"
git merge -q --no-ff "$spec_feature" -m 'Merged spec without a reference'
spec_merge=$(git rev-parse HEAD)
"$notes" --check v0.9.0 "$base" "$spec_merge" >out
sed -n '/^## Changes/,/^## Spec/p' out | grep -Fq 'Merged change (#428)'
sed -n '/^## Spec/,$p' out | grep -Fq 'Merged spec without a reference'
if grep -Fq 'Unreferenced' out; then
    echo "spec-only merge leaked intermediate commits" >&2
    exit 1
fi
git checkout -qb bad-feature "$spec_merge"
commit_file bad.txt change 'Unreferenced branch change'
bad_feature=$(git rev-parse HEAD)
git checkout -q --detach "$spec_merge"
git merge -q --no-ff "$bad_feature" -m 'Invalid merge subject'
invalid_merge=$(git rev-parse HEAD)
reject 'Invalid merge subject' v0.9.0 "$base" "$invalid_merge"
reject 'Invalid merge subject' --allow-unbumped v0.9.0 "$base" "$invalid_merge"

# Opt in only for manual rehearsals: no bump or an existing tag is allowed, but baseline, range, determinism and
# subjects stay strict. Final version syntax and the default strictness stay unchanged.
git checkout -q --detach "$base"
commit_file opt.txt change 'Unbumped change (#599)'
unbumped=$(git rev-parse HEAD)
reject 'greater than' v0.9.0 "$base" "$unbumped"
"$notes" --check --allow-unbumped v0.9.0 "$base" "$unbumped" >out
grep -Fq 'Unbumped change (#599)' out
"$notes" --allow-unbumped --check v0.9.0 "$base" "$unbumped" >out
grep -Fq 'Unbumped change (#599)' out
"$notes" --check v0.9.0 "$base" "$unbumped" --allow-unbumped >out
grep -Fq 'Unbumped change (#599)' out
reject 'expected v0.8.0' --allow-unbumped v0.8.0 "$base" "$unbumped"
reject 'points to' --allow-unbumped v0.9.0 "$unbumped" "$unbumped"
reject 'empty release range' --allow-unbumped v0.9.0 "$base" "$merge"
commit_version 0.10.0-rc.2 'Invalid final version (#599)'
reject 'expected a final workspace version' --allow-unbumped v0.9.0 "$base" HEAD
git checkout -q --detach "$unbumped"
commit_version 0.10.0 'Existing tag (#599)'
git tag v0.10.0
reject 'already exists' v0.9.0 "$base" HEAD
"$notes" --check --allow-unbumped v0.9.0 "$base" HEAD >out
grep -Fq 'Existing tag (#599)' out
git tag -d v0.10.0 >/dev/null
git checkout -q --detach "$candidate"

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
reject 'differ between runs' --allow-unbumped v0.9.0 "$base" "$candidate"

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

workflow_contract
