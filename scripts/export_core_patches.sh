#!/usr/bin/env bash
# Exports the seam commits of third_party/duckdb as patch files (review artifacts, never build inputs)
# and runs checks 1 and 2 of design doc 18 section 2.3: the patch count equals the seam commit count,
# and the patches apply cleanly in order onto the upstream base.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
DUCKDB="$ROOT/third_party/duckdb"
OUT="$ROOT/patches/core"
read -r BASE BASE_REF < "$OUT/UPSTREAM_BASE"
EXPECTED=$(grep -Ev '^[[:space:]]*(#|$)' "$ROOT/scripts/core_seams.txt" | wc -l | tr -d ' ')

find "${OUT:?}" -maxdepth 1 -name '*.patch' -delete
git -C "$DUCKDB" format-patch --quiet --no-signature --zero-commit --no-stat \
	--output-directory "$OUT" "$BASE..HEAD" >/dev/null
COUNT=$(find "$OUT" -maxdepth 1 -name '*.patch' | wc -l | tr -d ' ')
echo "exported $COUNT patch(es) from $BASE_REF@${BASE:0:12}..HEAD into patches/core/"

status=0
if [ "$COUNT" -ne "$EXPECTED" ]; then
	echo "check 1 FAILED: scripts/core_seams.txt expects $EXPECTED seam commits, the fork branch has $COUNT" >&2
	status=1
else
	echo "check 1 ok: $COUNT seam commits"
fi

if [ "$COUNT" -gt 0 ]; then
	WT=$(mktemp -d)
	git -C "$DUCKDB" worktree add --detach --quiet "$WT" "$BASE"
	trap 'git -C "$DUCKDB" worktree remove --force "$WT"' EXIT
	if git -C "$WT" am --quiet "$OUT"/*.patch; then
		echo "check 2 ok: patches apply cleanly onto $BASE_REF@${BASE:0:12}"
	else
		echo "check 2 FAILED: patches do not apply cleanly onto $BASE_REF@${BASE:0:12}" >&2
		status=1
	fi
fi

# the seam commits follow the order of scripts/core_seams.txt; seams that are not on the branch yet are skipped
i=1
while IFS=$'\t' read -r names kind; do
	case "$names" in '' | \#*) continue ;; esac
	patch=$(ls "$OUT"/"$(printf '%04d' "$i")"-*.patch 2>/dev/null | head -1 || true)
	[ -n "$patch" ] || break
	grep -q "^Seam: ${names%% *}\$" "$patch" || continue
	for n in $names; do
		if ! grep -q "^Seam: $n\$" "$patch"; then
			echo "check FAILED: patch $i lacks the trailer 'Seam: $n'" >&2
			status=1
		fi
	done
	i=$((i + 1))
done < "$ROOT/scripts/core_seams.txt"
if [ "$i" -le "$COUNT" ]; then
	echo "check FAILED: patch $i is not a seam of scripts/core_seams.txt in its order" >&2
	status=1
fi
exit $status
