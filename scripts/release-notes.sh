#!/bin/sh
# Release notes from git: the commits landed between two revisions (each pull request is one squashed commit, titled
# with what it did and the board task it closes), and apart, folded, the commits that changed the spec (docs/spec).
#
#   scripts/release-notes.sh v0.2.0                 # since the previous release tag
#   scripts/release-notes.sh --since v0.1.0 HEAD    # between two revisions
#
#   scripts/release-notes.sh --check BASE_TAG BASE_SHA REV  # rehearse an untagged final release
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

check=false
since=
while [ $# -gt 0 ]; do
    case "$1" in
    --check)
        [ "$#" -eq 4 ] && [ -z "$since" ] || die "usage: release-notes.sh --check BASE_TAG BASE_SHA REV"
        check=true
        expected=$2
        base=$3
        shift 3
        break ;;
    --since) since=$2; shift 2 ;;
    -h | --help) sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    -*) die "unknown option: $1" ;;
    *) break ;;
    esac
done
[ $# -eq 1 ] || die "usage: release-notes.sh [--since REV] REV"
rev=$1
if $check; then
    rev=$(git rev-parse --verify "$rev^{commit}") || die "no candidate commit"
fi
git rev-parse --verify --quiet "$rev^{commit}" >/dev/null || die "no commit $rev"

if [ -z "$since" ]; then
    case "$rev" in
    v*-*) since=$(git describe --tags --abbrev=0 --match 'v*' "$rev^" 2>/dev/null) || since= ;;
    *) since=$(git describe --tags --abbrev=0 --match 'v*' --exclude 'v*-*' "$rev^" 2>/dev/null) || since= ;;
    esac
fi

if $check; then
    [ -n "$since" ] && [ "$since" = "$expected" ] || die "expected $expected, found ${since:-no baseline}"
    actual=$(git rev-parse --verify "refs/tags/$since^{commit}")
    [ "$actual" = "$base" ] || die "$since points to $actual, expected $base"

    version=$(git show "$rev:Cargo.toml" | awk '
        /^\[/ { package_section = ($0 == "[workspace.package]") }
        package_section && /^version = "/ { split($0, fields, "\""); print fields[2] }
    ')
    awk -v old="${since#v}" -v new="$version" 'BEGIN {
        final = "^(0|[1-9][0-9]*)[.](0|[1-9][0-9]*)[.](0|[1-9][0-9]*)$"
        if (new !~ final) {
            print "release-notes: expected a final workspace version, found " new
            exit 1
        }
        if (old !~ final) {
            print "release-notes: expected a final baseline tag, found v" old
            exit 1
        }
        split(old, a, "[.]")
        split(new, b, "[.]")
        for (i = 1; i <= 3; i++)
            if (a[i] != b[i]) {
                if (b[i] > a[i]) exit 0
                break
            }
        print "release-notes: expected a workspace version greater than v" old ", found " new
        exit 1
    }' >&2
    if git show-ref --verify --quiet "refs/tags/v$version"; then
        die "v$version already exists"
    fi

    tmp=$(mktemp -d)
    trap 'rm -rf "$tmp"' EXIT
    "$0" "$rev" > "$tmp/first"
    "$0" "$rev" > "$tmp/second"
    cmp -s "$tmp/first" "$tmp/second" || die "release notes differ between runs"
    grep -Eq '^## (Changes|Spec)$' "$tmp/first" || die "empty release range"
    awk '
        /^## / { changes = ($0 == "## Changes") }
        changes && /^- / {
            subject = $0
            # These crate names also fit the historical three-to-five-character task format.
            gsub(/ants-(sense|proto|trail|test-support)/, " ", subject)
            if (subject ~ /(^|[^[:alnum:]_-])(ants-[a-z0-9][a-z0-9][a-z0-9][a-z0-9]?[a-z0-9]?([.][0-9]+)*|#[1-9][0-9]*)([^[:alnum:]_-]|$)/) next
            print "missing board task or PR number: " $0
            failed = 1
        }
        END { exit failed }
    ' "$tmp/first" >&2
    cat "$tmp/first"
    exit 0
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
