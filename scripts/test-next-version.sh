#!/usr/bin/env bash
# Tests scripts/next-version.sh. Run from anywhere; exits non-zero on a failure.
set -uo pipefail
script="$(dirname "$0")/next-version.sh"
fail=0

check() { # <want> <got> <what>
  if [ "$1" != "$2" ]; then
    echo "FAIL $3: want '$1', got '$2'"
    fail=1
  fi
}

check v0.1.0 "$(bash "$script" v0.0.9 minor)" "minor resets patch"
check v1.0.0 "$(bash "$script" v0.12.3 major)" "major resets minor and patch"
check v0.12.4 "$(bash "$script" v0.12.3 patch)" "patch"
check v0.1.0 "$(bash "$script" v0.0.0 minor)" "first release"
check v10.0.0 "$(bash "$script" v9.9.9 major)" "two-digit major"

check minor "$(printf 'bug\ndocumentation\n' | bash "$script" --bump-from-labels)" "no release label"
check minor "$(printf '' | bash "$script" --bump-from-labels)" "no labels"
check major "$(printf 'bug\nrelease:major\n' | bash "$script" --bump-from-labels)" "major label"
check patch "$(printf 'release:patch\n' | bash "$script" --bump-from-labels)" "patch label"
check major "$(printf 'release:patch\nrelease:major\n' | bash "$script" --bump-from-labels)" "major beats patch"
check skip "$(printf 'release:major\nrelease:skip\n' | bash "$script" --bump-from-labels)" "skip beats major"
check minor "$(printf 'xrelease:major\n' | bash "$script" --bump-from-labels)" "whole-line match only"

for bad in "0.1.0 minor" "v1.2 minor" "v1.2.3 huge" "v1.2.3"; do
  # shellcheck disable=SC2086
  if bash "$script" $bad >/dev/null 2>&1; then
    echo "FAIL rejects '$bad'"
    fail=1
  fi
done

[ "$fail" -eq 0 ] && echo "next-version: ok"
exit "$fail"
