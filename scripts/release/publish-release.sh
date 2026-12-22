#!/usr/bin/env bash
# Publishes the draft release TAG with the archives in DIST, then checks the
# published release. It refuses a draft whose tag is not at SHA or whose assets
# differ from the build: drafts are editable by anyone with write access, and
# a published release is immutable. The release notes come from NOTES (written
# by the run's prepare job), never from the draft.
#
# Needs GH_TOKEN, GH_REPO, TAG, SHA, NOTES, and DIST. A re-run after the
# release was published only checks it.
set -euo pipefail
: "${GH_REPO:?}" "${TAG:?}" "${SHA:?}" "${NOTES:?}" "${DIST:?}"

GLIBC_NOTE="Linux binaries need glibc 2.39 or newer (Ubuntu 24.04, Debian 13 or newer)."
notes_file="${RUNNER_TEMP:-/tmp}/release-notes.md"
printf '%s\n\n%s\n' "${NOTES}" "${GLIBC_NOTE}" >"${notes_file}"

fail() {
    echo "ERROR: $*" >&2
    exit 1
}

release_fields() {
    gh api "repos/${GH_REPO}/releases?per_page=100" --paginate \
        --jq ".[] | select(.tag_name == \"${TAG}\") | \"\(.id) \(.draft) \(.immutable)\""
}

expected_assets() {
    (
        cd "${DIST}"
        for f in monte-*.tar.gz monte-*.tar.gz.sha256 SHA256SUMS; do
            printf '%s sha256:%s\n' "$f" "$(sha256sum "$f" | cut -d' ' -f1)"
        done
    ) | LC_ALL=C sort
}

check_assets() {
    if ! diff <(expected_assets) <(gh api "repos/${GH_REPO}/releases/$1/assets?per_page=100" \
        --paginate --jq '.[] | "\(.name) \(.digest)"' | LC_ALL=C sort); then
        fail "release ${TAG} assets differ from the build (< build, > release)"
    fi
}

check_tag() {
    read -r type target < <(gh api "repos/${GH_REPO}/git/ref/tags/${TAG}" \
        --jq '"\(.object.type) \(.object.sha)"')
    if [ "${type}" = "tag" ]; then
        target=$(gh api "repos/${GH_REPO}/git/tags/${target}" --jq '.object.sha')
    fi
    [ "${target}" = "${SHA}" ] || fail "tag ${TAG} is at ${target}, not ${SHA}"
}

read -r id draft _ < <(release_fields) || fail "no release for ${TAG}"
check_tag
if [ "${draft}" = "true" ]; then
    gh release upload "${TAG}" "${DIST}"/monte-*.tar.gz "${DIST}"/monte-*.tar.gz.sha256 \
        "${DIST}/SHA256SUMS" --clobber
    check_assets "${id}"
    gh release edit "${TAG}" --notes-file "${notes_file}" --draft=false
else
    echo "release ${TAG} is already published; checking it"
fi

read -r id draft immutable < <(release_fields)
[ "${draft}" = "false" ] || fail "release ${TAG} is still a draft"
[ "${immutable}" = "true" ] || fail "release ${TAG} is not immutable (enable Immutable Releases)"
check_assets "${id}"
body=$(gh api "repos/${GH_REPO}/releases/${id}" --jq '.body')
[ "${body}" = "$(cat "${notes_file}")" ] || fail "release ${TAG} notes differ from the prepare job's"
echo "published ${TAG} at ${SHA}"
