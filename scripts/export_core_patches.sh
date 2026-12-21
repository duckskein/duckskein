#!/usr/bin/env bash
# Exports the seam commits of third_party/duckdb as patch files (review artifacts, never build inputs)
# and runs checks 1 and 2 of design doc 18 section 2.3: the patch count matches the required (plus any
# active conditional) seam commits, and the patches apply cleanly in order onto the upstream base.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
DUCKDB="$ROOT/third_party/duckdb"
OUT="$ROOT/patches/core"
read -r BASE BASE_REF < "$OUT/UPSTREAM_BASE"

if ! git -C "$DUCKDB" merge-base --is-ancestor "$BASE" HEAD; then
	echo "ERROR: HEAD of third_party/duckdb is not a descendant of $BASE_REF@$BASE" >&2
	exit 1
fi

STAGE=$(mktemp -d)
WT=""
cleanup() {
	if [ -n "$WT" ]; then
		git -C "$DUCKDB" worktree remove --force "$WT" 2>/dev/null || rm -rf "$WT"
	fi
	rm -rf "$STAGE"
}
trap cleanup EXIT

git -C "$DUCKDB" format-patch --quiet --no-signature --zero-commit --no-stat \
	--output-directory "$STAGE" "$BASE..HEAD" >/dev/null
COUNT=$(find "$STAGE" -maxdepth 1 -name '*.patch' | wc -l | tr -d ' ')

# Validate exact seam order and trailers using the authoritative Python manifest validator.
MANIFEST_SUMMARY=$(python3 "$ROOT/scripts/gen_core_seam_manifest.py" \
	--duckdb "$DUCKDB" --base "$OUT/UPSTREAM_BASE" --seams "$ROOT/scripts/core_seams.txt")

# Swap staged patches into patches/core/ only after ancestry, format-patch, and trailer validation succeed.
find "${OUT:?}" -maxdepth 1 -name '*.patch' -delete
if [ "$COUNT" -gt 0 ]; then
	cp "$STAGE"/*.patch "$OUT"/
fi
echo "exported $COUNT patch(es) from $BASE_REF@${BASE:0:12}..HEAD into patches/core/ ($MANIFEST_SUMMARY)"

REQUIRED_ROWS=$(awk -F '\t' '$0 !~ /^[[:space:]]*(#|$)/ && $2 == "required" { n++ } END { print n + 0 }' "$ROOT/scripts/core_seams.txt")
TOTAL_ROWS=$(awk -F '\t' '$0 !~ /^[[:space:]]*(#|$)/ { n++ } END { print n + 0 }' "$ROOT/scripts/core_seams.txt")

status=0
if [ "$COUNT" -lt "$REQUIRED_ROWS" ] || [ "$COUNT" -gt "$TOTAL_ROWS" ]; then
	echo "check 1 FAILED: scripts/core_seams.txt expects $REQUIRED_ROWS required ($TOTAL_ROWS max with conditional) seam commits, fork branch has $COUNT" >&2
	status=1
else
	echo "check 1 ok: $COUNT seam commit(s) ($REQUIRED_ROWS required, $TOTAL_ROWS max)"
fi

if [ "$COUNT" -gt 0 ]; then
	WT=$(mktemp -d)
	git -C "$DUCKDB" worktree add --detach --quiet "$WT" "$BASE"
	if git -C "$WT" -c user.name=duckskein -c user.email=duckskein@local am --quiet "$OUT"/*.patch; then
		echo "check 2 ok: patches apply cleanly onto $BASE_REF@${BASE:0:12}"
	else
		echo "check 2 FAILED: patches do not apply cleanly onto $BASE_REF@${BASE:0:12}" >&2
		status=1
	fi
fi

# Verify exported patch files themselves (header/trailers before "---") match scripts/core_seams.txt strictly.
i=1
while IFS=$'\t' read -r names kind; do
	case "$names" in '' | \#*) continue ;; esac
	patch=$(ls "$OUT"/"$(printf '%04d' "$i")"-*.patch 2>/dev/null | head -1 || true)
	[ -n "$patch" ] || break
	patch_seams=$(awk '/^---$/ { exit } /^Seam: / { print $2 }' "$patch" | sort)
	expected_seams=$(printf '%s\n' $names | sort)
	if [ "$patch_seams" != "$expected_seams" ]; then
		continue
	fi
	i=$((i + 1))
done < "$ROOT/scripts/core_seams.txt"
if [ "$i" -le "$COUNT" ]; then
	echo "check FAILED: exported patch $i does not match scripts/core_seams.txt order/trailers" >&2
	status=1
fi
exit $status
