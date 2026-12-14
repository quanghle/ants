#!/bin/sh
# Release notes from git: the commits landed between two revisions (each pull request is one squashed commit, titled
# with what it did and the board task it closes), and apart, folded, the commits that changed the spec (docs/spec).
#
#   scripts/release-notes.sh v0.2.0                 # preview a tag from the previous published release
#   scripts/release-notes.sh --since v0.1.0 HEAD    # between two revisions, offline
#   scripts/release-notes.sh --check BASE_TAG BASE_SHA REV  # rehearse an untagged final release
#
# The baseline is the most recently published GitHub release on the candidate's history, excluding the candidate
# itself. For a final release, prereleases are skipped. Unpublished tags do not end a range. Needs git and, for
# automatic baseline selection, gh with read access to the mirror and a full clone with current tags.
# A commit changing docs/spec alone goes under Spec. A full changelog link follows the notes.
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

repo=$(git show "$rev:Cargo.toml" | sed -n 's/^repository = "\(.*\)"$/\1/p' | head -n 1)

if [ -z "$since" ]; then
    case "$repo" in
    https://github.com/*/*) mirror=${repo#https://github.com/} ;;
    *) die "expected a GitHub repository in Cargo.toml at $rev" ;;
    esac
    command -v gh >/dev/null 2>&1 || die "gh is required to find published releases"
    [ "$(git rev-parse --is-shallow-repository)" = false ] || die "published baseline requires full Git history"
    target=$(git rev-parse "$rev^{commit}")
    releases=$(gh api --hostname github.com --paginate "repos/$mirror/releases?per_page=100" --jq '
        .[] | select(.draft == false and .published_at != null)
        | [.published_at, .prerelease, .tag_name] | @tsv
    ') || die "could not list published GitHub releases for $mirror"
    releases=$(printf '%s\n' "$releases" | LC_ALL=C sort -r)
    while IFS="$(printf '\t')" read -r published prerelease tag; do
        [ -n "$published" ] || continue
        case "$tag" in v*) ;; *) continue ;; esac
        case "$rev:$prerelease:$tag" in
        v*-*:*) ;;
        *:true:* | *:*:v*-*) continue ;;
        esac
        commit=$(git rev-parse --verify --quiet "refs/tags/$tag^{commit}") ||
            die "published tag $tag is missing locally; fetch mirror tags"
        [ "$commit" != "$target" ] || continue
        if git merge-base --is-ancestor "$commit" "$target"; then
            since=$tag
            break
        else
            status=$?
            [ "$status" -eq 1 ] || die "could not check ancestry of $tag"
        fi
    done <<EOF
$releases
EOF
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
    "$0" --since "$since" "$rev" > "$tmp/first"
    "$0" --since "$since" "$rev" > "$tmp/second"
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
