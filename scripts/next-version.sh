#!/usr/bin/env bash
# Version arithmetic for .github/workflows/release.yml.
#
#   next-version.sh <vX.Y.Z> <major|minor|patch>   prints the bumped version
#   next-version.sh --bump-from-labels             reads pull request labels on
#                                                  stdin, one per line, and
#                                                  prints major, minor, patch
#                                                  or skip
#
# Label precedence: release:skip, release:major, release:patch, else minor.
set -euo pipefail

if [ "${1:-}" = --bump-from-labels ]; then
  labels=$(cat)
  for pair in release:skip=skip release:major=major release:patch=patch; do
    if printf '%s\n' "$labels" | grep -qxF "${pair%%=*}"; then
      echo "${pair##*=}"
      exit 0
    fi
  done
  echo minor
  exit 0
fi

if [ $# -ne 2 ]; then
  echo "usage: $0 <vX.Y.Z> <major|minor|patch> | --bump-from-labels" >&2
  exit 2
fi

if [[ ! $1 =~ ^v([0-9]+)\.([0-9]+)\.([0-9]+)$ ]]; then
  echo "not a vX.Y.Z version: $1" >&2
  exit 2
fi
major=${BASH_REMATCH[1]} minor=${BASH_REMATCH[2]} patch=${BASH_REMATCH[3]}

case $2 in
  major) echo "v$((major + 1)).0.0" ;;
  minor) echo "v$major.$((minor + 1)).0" ;;
  patch) echo "v$major.$minor.$((patch + 1))" ;;
  *) echo "not a bump: $2" >&2; exit 2 ;;
esac
