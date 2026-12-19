#!/bin/sh
# Prints the tag of the images of the kind stand: the commit the tree is on,
# and when the tree differs from it, the tree's own hash as well, as
# 0123456789ab-fedcba987654. Two builds of the same files get the same tag,
# and an image of changes not committed never passes for the commit's.
#
# The tree is hashed as git would commit it, untracked files included and
# ignored ones left out: through an index of its own, so the index of the
# worktree stays as it is.
set -eu

commit=$(git rev-parse HEAD)
index=$(mktemp)
trap 'rm -f "$index"' EXIT

# Starting from the real index, git rehashes only the files changed since.
cp "$(git rev-parse --git-path index)" "$index"
GIT_INDEX_FILE=$index git add --all
tree=$(GIT_INDEX_FILE=$index git write-tree)

if [ "$tree" = "$(git rev-parse "$commit^{tree}")" ]; then
	echo "$commit" | cut -c1-12
else
	echo "$(echo "$commit" | cut -c1-12)-$(echo "$tree" | cut -c1-12)"
fi
