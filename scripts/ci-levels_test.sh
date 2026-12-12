#!/usr/bin/env bash
# Tests scripts/ci-levels.sh: which levels CI plays for a set of changed files.
# Runs in the test job; when you change the rules there, add a case here.
#
#   scripts/ci-levels_test.sh
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PICK="$ROOT/scripts/ci-levels.sh"
ALL="$("$PICK" --list all)"
failures=0
cases=0

# expect <name> <want JSON or "all"> <changed path>...
expect() {
  local name="$1" want="$2" got
  shift 2
  [ "$want" = all ] && want="$ALL"
  got="$(printf '%s\n' "$@" | "$PICK" --files 2>/dev/null)"
  cases=$((cases + 1))
  if [ "$got" != "$want" ]; then
    echo "✗ $name"
    echo "    changed: $*"
    echo "    want:    $want"
    echo "    got:     $got"
    failures=$((failures + 1))
  fi
}

# One level: its directory or its guide.
expect "a level's code"       '["L3-the-dashboard-lies"]' levels/L3-the-dashboard-lies/consumer/src/main/java/consumer/DashboardConsumer.java
expect "a level's guide"      '["L5-exactly-once"]'       docs/levels/L5-exactly-once.md
expect "two levels and docs"  '["L2-event-night","L4-the-payment-topic"]' \
  docs/slo.md levels/L2-event-night/NOTES.md docs/levels/L4-the-payment-topic.md
expect "a deleted level"      '[]' levels/L9-gone/level.yaml

# Nothing: docs, contribution checks, this script.
expect "docs and markdown"    '[]' docs/slo.md docs/ko/design.md README.md CONTRIBUTING.md mkdocs.yml
expect "docs workflow"        '[]' .github/workflows/docs.yml
expect "dev container"        '[]' .devcontainer/devcontainer.json
expect "contribution checks"  '[]' .github/workflows/conventions.yml .github/pull_request_template.md \
  scripts/check-title.sh scripts/hooks/commit-msg scripts/hooks/pre-commit
expect "level selection"      '[]' scripts/ci-levels.sh scripts/ci-levels_test.sh
expect "no changes"           '[]'

# Everything: anything shared by the levels.
expect "Go code"              all internal/quest/run.go
expect "studio library"       all java/studio/src/main/java/studio/Fraud.java
expect "cluster manifests"    all k8s/kafka.yaml
expect "Makefile"             all Makefile
expect "cluster script"       all scripts/cluster.sh
expect "levels workflow"      all .github/workflows/levels.yml
expect "Go modules"           all go.mod
expect "shared beats a level" all levels/L1-first-events/NOTES.md internal/referee/topic.go

# --list, for dispatched runs.
cases=$((cases + 1))
got="$("$PICK" --list "L3-the-dashboard-lies, L1-first-events")"
[ "$got" = '["L1-first-events","L3-the-dashboard-lies"]' ] || { echo "✗ --list named levels: got $got"; failures=$((failures + 1)); }
cases=$((cases + 1))
if "$PICK" --list L9-nope >/dev/null 2>&1; then
  echo "✗ --list must reject an unknown level"
  failures=$((failures + 1))
fi

if [ "$failures" -gt 0 ]; then
  echo "$failures of $cases cases failed"
  exit 1
fi
echo "✓ ci-levels.sh: $cases cases"
