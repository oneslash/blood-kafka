#!/bin/sh
# Prints the text of one version in CHANGELOG.md, and fails if there is none.
# Usage: .github/release-notes.sh 0.3.1
set -eu
cd "$(dirname "$0")/.."

notes=$(awk -v heading="## [$1]" '
    /^## \[/ { found = index($0, heading) == 1; next }
    found
' CHANGELOG.md)
if [ -z "$notes" ]; then
    echo "CHANGELOG.md has no text for version $1" >&2
    exit 1
fi
echo "$notes" | sed '1{/^$/d;}'
