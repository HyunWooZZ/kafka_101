#!/usr/bin/env bash
# Checks a commit or pull request title against the project's convention
# (Conventional Commits, see CONTRIBUTING.md). Used by CI for pull request
# titles and by the optional commit-msg hook.
#
#   scripts/check-title.sh "feat(L3): grow the topic mid-run"
set -euo pipefail

title="${1:-}"
types="feat|fix|docs|ci|test|refactor|perf|chore|revert"
pattern="^($types)(\([A-Za-z0-9][A-Za-z0-9._/-]*\))?!?: [^ ].*[^.]$"

fail() {
  echo "✗ $1" >&2
  echo "  title: $title" >&2
  echo "  want:  <type>(<scope>): <summary in the imperative, no trailing period>" >&2
  echo "  e.g.:  feat(L3): grow the topic mid-run" >&2
  echo "  types: ${types//|/, }   (see CONTRIBUTING.md)" >&2
  exit 1
}

[[ "$title" =~ $pattern ]] || fail "title does not follow the convention"
(( ${#title} <= 72 )) || fail "title is ${#title} characters; keep it to 72"
echo "✓ $title"
