#!/bin/sh
# Release notes from git: the commits landed between two revisions (each pull request is one squashed commit, titled
# with what it did and the board task it closes), and apart, folded, the commits that changed the spec (docs/spec).
#
#   scripts/release-notes.sh v0.2.0                 # since the previous release tag
#   scripts/release-notes.sh --since v0.1.0 HEAD    # between two revisions
#
# The previous release is the latest v* tag before REV; for a final release (no -suffix) pre-release tags are skipped,
# so v0.2.0 covers everything since v0.1.0, its release candidates included. Without one, the notes say it is the first
# release. A commit changing docs/spec alone is listed under Spec, one changing it and other files under Changes. A
# breaking change to what hooks read names it in its title, as that title is what the notes show. A full changelog link
# to the repository in Cargo.toml ends the notes. Needs git.
set -eu

die() {
    printf 'release-notes: %s\n' "$*" >&2
    exit 1
}

since=
while [ $# -gt 0 ]; do
    case "$1" in
    --since) since=$2; shift 2 ;;
    -h | --help) sed -n '2,12p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    -*) die "unknown option: $1" ;;
    *) break ;;
    esac
done
[ $# -eq 1 ] || die "usage: release-notes.sh [--since REV] REV"
rev=$1
git rev-parse --verify --quiet "$rev^{commit}" >/dev/null || die "no commit $rev"

if [ -z "$since" ]; then
    case "$rev" in
    v*-*) since=$(git describe --tags --abbrev=0 --match 'v*' "$rev^" 2>/dev/null) || since= ;;
    *) since=$(git describe --tags --abbrev=0 --match 'v*' --exclude 'v*-*' "$rev^" 2>/dev/null) || since= ;;
    esac
fi

repo=$(git show "$rev:Cargo.toml" | sed -n 's/^repository = "\(.*\)"$/\1/p' | head -n 1)

if [ -z "$since" ]; then
    echo "First release."
    exit 0
fi
git rev-parse --verify --quiet "$since^{commit}" >/dev/null || die "no commit $since"

# A commit touching only docs/spec is listed under Spec; any other, one touching the spec too included, under Changes.
changes=
spec=
for hash in $(git log --no-merges --format=%H "$since..$rev"); do
    subject=$(git log -1 --format='- %s' "$hash")
    if [ -z "$(git diff-tree --no-commit-id --name-only -r "$hash" -- . ':!docs/spec')" ]; then
        spec="$spec$subject
"
    else
        changes="$changes$subject
"
    fi
done
changes=${changes%?}
spec=${spec%?}

if [ -z "$changes" ] && [ -z "$spec" ]; then
    printf 'No recorded changes.\n\n'
fi
[ -z "$changes" ] || printf '## Changes\n\n%s\n\n' "$changes"
if [ -n "$spec" ]; then
    count=$(printf '%s\n' "$spec" | wc -l | tr -d ' ')
    plural=s
    [ "$count" -ne 1 ] || plural=
    printf '## Spec\n\n<details><summary>%s commit%s changed docs/spec only</summary>\n\n%s\n\n</details>\n\n' \
        "$count" "$plural" "$spec"
fi
[ -z "$repo" ] || printf '**Full changelog:** %s/compare/%s...%s\n' "$repo" "$since" "$rev"
