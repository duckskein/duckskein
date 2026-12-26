#!/usr/bin/env bash
# Exports the seam commits of third_party/duckdb into patches/core for review; nothing is built from the patches.
# Fails unless the fork branch is the upstream base plus exactly the seams of scripts/core_seams.txt, one commit each
# and in this order, and unless the patches apply to the base (design doc 18 section 2.3).
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
DUCKDB="$ROOT/third_party/duckdb"
OUT="$ROOT/patches/core"
read -r BASE BASE_REF < "$OUT/UPSTREAM_BASE"

fail() {
	echo "ERROR: $1" >&2
	exit 1
}

git -C "$DUCKDB" merge-base --is-ancestor "$BASE" HEAD || fail "the fork branch does not contain $BASE_REF"
[ -z "$(git -C "$DUCKDB" rev-list --merges "$BASE..HEAD")" ] || fail "the fork branch has merge commits"
SEAMS=$(git -C "$DUCKDB" log --reverse --format='%(trailers:key=Seam,valueonly,separator=%x20)' "$BASE..HEAD")
diff <(echo "$SEAMS") "$ROOT/scripts/core_seams.txt" || fail "the fork branch has other seams than scripts/core_seams.txt"
for key in Seam-Tests Seam-Upstream Seam-Removal; do
	COUNT=$(git -C "$DUCKDB" log --format="%(trailers:key=$key,valueonly,separator=%x20)" "$BASE..HEAD" | grep -c . || true)
	[ "$COUNT" -eq "$(wc -l < "$ROOT/scripts/core_seams.txt")" ] || fail "a seam commit has no $key trailer"
done

find "$OUT" -maxdepth 1 -name '*.patch' -delete
git -C "$DUCKDB" format-patch --quiet --no-signature --zero-commit --no-stat --output-directory "$OUT" "$BASE..HEAD"

CHECKOUT=$(mktemp -d)
trap 'git -C "$DUCKDB" worktree remove --force "$CHECKOUT"' EXIT
git -C "$DUCKDB" worktree add --detach --quiet "$CHECKOUT" "$BASE"
git -C "$CHECKOUT" -c user.name=duckskein -c user.email=duckskein@local am --quiet "$OUT"/*.patch
echo "exported $(wc -l < "$ROOT/scripts/core_seams.txt" | tr -d ' ') seams on $BASE_REF"
