#!/usr/bin/env bash
# Tests scripts/ci-levels.sh (which levels CI plays for a set of changed
# files), scripts/ci-shards.sh (the jobs that play them), and how ci-plan.sh
# reads an earlier run's jobs.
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

# One level: its directory.
expect "a level's code"       '["L3-the-dashboard-lies"]' levels/L3-the-dashboard-lies/consumer/src/main/java/consumer/DashboardConsumer.java
expect "code the raid replays" '["L20-the-raid","L8-poison-pill"]' levels/L8-poison-pill/consumer/src/main/java/consumer/LiveOpsConsumer.java
expect "a level and docs"     '["L2-event-night"]' \
  docs/slo.md levels/L2-event-night/NOTES.md docs/levels/L4-the-payment-topic.md
expect "a deleted level"      '[]' levels/L9-gone/level.yaml

# Nothing: docs, contribution checks, this script.
expect "docs and markdown"    '[]' docs/slo.md docs/ko/design.md README.md CONTRIBUTING.md mkdocs.yml
expect "level guides"         '[]' docs/levels/L5-exactly-once.md docs/levels/L20-the-raid.md
expect "hints and reviews"    '[]' spoilers/L5-exactly-once.yaml .vscode/settings.json
expect "hints and a goal"     '["L2-event-night"]' spoilers/L2-event-night.yaml levels/L2-event-night/level.yaml
expect "docs workflow"        '[]' .github/workflows/docs.yml
expect "dev container"        '[]' .devcontainer/devcontainer.json
expect "contribution checks"  '[]' .github/workflows/conventions.yml .github/pull_request_template.md \
  scripts/check-title.sh scripts/hooks/commit-msg scripts/hooks/pre-commit
expect "level selection"      '[]' scripts/ci-levels.sh scripts/ci-levels_test.sh scripts/ci-plan.sh \
  scripts/ci-shards.sh scripts/ci-shards.txt
expect "unit tests"           '[]' internal/quest/level_test.go internal/referee/act1_status_test.go internal/act4/windows_test.go \
  java/studio/src/test/java/studio/FlagsTest.java java/studio/src/test/java/studio/FraudTest.java
expect "the quest brief"      '[]' internal/quest/brief.go internal/quest/brief_test.go
expect "a test and its code"  all internal/referee/topic_test.go internal/referee/topic.go

# Code one act owns plays that act's levels (L5 is Act 1).
# levels_of <n> prints the levels of act n as the JSON ci-levels.sh prints.
levels_of() {
  for f in "$ROOT"/levels/*/level.yaml; do
    grep -qE "^act: $1\s*$" "$f" && basename "$(dirname "$f")"
  done | sort | jq -Rsc 'split("\n") | map(select(length > 0))'
}
act1=$(levels_of 1)
act2=$(levels_of 2)
act3=$(levels_of 3)
act4=$(levels_of 4)
act5=$(levels_of 5)
expect "Act 1 Go file"        "$act1" internal/quest/act1_inspect.go
expect "Act 1 referee"        "$act1" internal/referee/act1_status.go
expect "Act 1 zone cluster"   "$act1" k8s/zones.yaml internal/quest/act1_zones.go
expect "Act 2 package"        "$act2" internal/act2/schema/schema.go internal/act2/schema/avsc/game_event_v2.avsc
expect "Act 2 Go files"       "$act2" internal/quest/act2_share.go internal/referee/act2_dlq.go
expect "Act 2 Java helpers"   "$act2" java/studio/src/main/java/studio/Schemas.java java/studio/src/main/java/studio/Fraud.java
expect "Act 2 and a level"    '["L3-the-dashboard-lies","L6-signing-the-contract","L7-contract-breach","L8-poison-pill"]' \
  internal/quest/act2_registry.go levels/L3-the-dashboard-lies/level.yaml
expect "Act 3 lab pieces"     "$act3" k8s/rustfs.yaml k8s/connect/Dockerfile scripts/lab-smoke.sh internal/act3/lake.go \
  internal/quest/act3_cluster.go
expect "Act 4 lab pieces"     "$act4" k8s/flink.yaml k8s/flink/Dockerfile internal/act4/flink.go internal/quest/act4_flink.go
expect "Act 5 lab pieces"     "$act5" k8s/monitoring.yaml k8s/cruise-control-patch.json k8s/kafka-tiered/Dockerfile k8s/dr.yaml internal/act5/prom.go internal/quest/act5_rebalance.go internal/quest/act5_storage.go internal/quest/act5_failover.go
expect "act file beside shared" all internal/quest/act2_share.go internal/quest/run.go
expect "no changes"           '[]'

# Everything: anything shared by the levels.
expect "Go code"              all internal/quest/run.go
expect "studio library"       all java/studio/src/main/java/studio/GameServer.java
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

# check <name> <want> <got>
check() {
  cases=$((cases + 1))
  [ "$2" = "$3" ] && return
  echo "✗ $1"
  echo "    want: $2"
  echo "    got:  $3"
  failures=$((failures + 1))
}

# ci-shards.sh: jobs, later levels first, split levels in several.
SHARDS="$ROOT/scripts/ci-shards.sh"
check "one job per level, later levels first" \
  '[{"level":"L10-small-file-hell","quests":""},{"level":"L2-event-night","quests":""}]' \
  "$(echo '["L10-small-file-hell","L2-event-night"]' | "$SHARDS")"
check "a split level" "$(grep -c '^L13-guard-the-state ' "$ROOT/scripts/ci-shards.txt")" \
  "$(echo '["L13-guard-the-state"]' | "$SHARDS" | jq length)"
check "only some quests" '[{"level":"L11-follow-the-database","quests":"L11-6"}]' \
  "$(echo '["L11-follow-the-database"]' | "$SHARDS" L11-6)"
check "no levels" '[]' "$(echo '[]' | "$SHARDS")"
check "every split level exists" "" \
  "$(grep -vE '^(#|$)' "$ROOT/scripts/ci-shards.txt" | while read -r l _; do [ -d "$ROOT/levels/$l" ] || echo "$l"; done)"

# ci-plan.sh: a split level's result comes from all its jobs.
check "results of split levels" "L1-a abc success
L2-b abc failure
L4-d abc failure" "$(printf '%s\t%s\n' \
  'test' success \
  'verify (L1-a L1-2)' success 'verify (L1-a L1-3,L1-4)' success \
  'verify (L2-b L2-2)' success 'verify (L2-b L2-3)' failure \
  'verify (L3-c L3-2)' success 'verify (L3-c L3-3)' cancelled \
  'verify (L4-d)' failure 'verify (L5-e)' skipped | "$ROOT/scripts/ci-plan.sh" --level-results abc)"

if [ "$failures" -gt 0 ]; then
  echo "$failures of $cases cases failed"
  exit 1
fi
echo "✓ level selection: $cases cases"
