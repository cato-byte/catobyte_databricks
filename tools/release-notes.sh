#!/usr/bin/env bash
# Prints the CHANGELOG.md section of one version, for the GitHub release notes.
#   tools/release-notes.sh 0.1.0
set -euo pipefail
version=$1
notes=$(awk -v v="$version" '
  $0 ~ "^## \\[" v "\\]" { found = 1; next }
  found && /^## \[/       { exit }
  found                   { print }
' CHANGELOG.md)
[ -n "$(echo "$notes" | tr -d '[:space:]')" ] || { echo "no CHANGELOG.md notes for $version" >&2; exit 1; }
echo "$notes"
