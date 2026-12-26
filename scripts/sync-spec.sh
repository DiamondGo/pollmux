#!/usr/bin/env bash
# Replace spec/vectors/ with the vectors of the pollmux-spec revision named in
# spec/SPEC_VERSION. With --check, fail instead if the copy differs.
set -euo pipefail

repo="${POLLMUX_SPEC_REPO:-https://github.com/DiamondGo/pollmux-spec.git}"
root="$(cd "$(dirname "$0")/.." && pwd)"
rev="$(tr -d '[:space:]' < "$root/spec/SPEC_VERSION")"

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

git -C "$tmp" init -q
git -C "$tmp" fetch -q --depth 1 "$repo" "$rev"
git -C "$tmp" checkout -q FETCH_HEAD

if [[ "${1:-}" == "--check" ]]; then
	if ! diff -r "$tmp/vectors" "$root/spec/vectors"; then
		echo "spec/vectors differs from pollmux-spec $rev; run scripts/sync-spec.sh" >&2
		exit 1
	fi
	echo "spec/vectors matches pollmux-spec $rev"
	exit 0
fi

cp -r "$tmp/vectors" "$root/spec/vectors.new"
rm -rf "$root/spec/vectors"
mv "$root/spec/vectors.new" "$root/spec/vectors"
echo "spec/vectors synced to pollmux-spec $rev"
