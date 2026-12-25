#!/bin/sh
set -eu
dir=${0%/*}

case "$1" in prepared|committed) ;; *) exit 0 ;; esac
if [ ! -f "$dir/expected" ]; then
    [ "$1" = prepared ] || exit 0
    : > "$dir/probe-prepared"
    exit 1
fi
# Git may clean up AUTO_MERGE in a separate transaction after publishing HEAD.
[ ! -f "$dir/published" ] || exit 0
{ IFS= read -r expected_ref && IFS= read -r expected_old; } < "$dir/expected"

read_update() {
    candidate=
    target_seen=
    while IFS=' ' read -r old new ref; do
        case "$ref" in HEAD|"$expected_ref") ;; *) return 1 ;; esac
        case "$new" in ""|*[!0-9a-f]*) return 1 ;; esac
        [ "$old" = "$expected_old" ] && [ "${#new}" -eq "${#old}" ] || return 1
        [ -z "$candidate" ] || [ "$candidate" = "$new" ] || return 1
        candidate=$new
        [ "$ref" != "$expected_ref" ] || target_seen=1
    done
    [ -n "$target_seen" ]
}

if [ "$1" = prepared ]; then
    current=$(git -c core.hooksPath=/dev/null symbolic-ref -q HEAD) || {
        [ "$?" -eq 1 ] || exit 1
        current=HEAD
    }
    if [ "$current" != "$expected_ref" ] || ! read_update; then
        : > "$dir/source-changed"
        exit 1
    fi
    printf '%s\n' "$candidate" > "$dir/approving"
    mv -f -- "$dir/approving" "$dir/approved"
else
    IFS= read -r approved < "$dir/approved"
    read_update && [ "$candidate" = "$approved" ] || exit 1
    printf '%s\n' "$candidate" > "$dir/published"
fi
