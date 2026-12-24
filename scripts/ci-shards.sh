#!/usr/bin/env bash
# Turns a JSON array of levels (stdin, from ci-plan.sh) into the levels
# workflow's job matrix: a JSON array of {"level": ..., "quests": ...}. A
# level in scripts/ci-shards.txt becomes one job per line there; any other
# level is one job with quests "", which means all of them.
#
#   echo '["L1-first-events"]' | scripts/ci-shards.sh
#   echo '["L11-follow-the-database"]' | scripts/ci-shards.sh L11-6,L11-7
#                                       only these quests, in one job per level
#
# Later levels come first: they take longest, and GitHub starts jobs in this
# order when more are waiting than may run at once.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
only="${1:-}"

jq -r '.[]' | sort -t- -k1.2,1nr | while read -r level; do
  if [ -n "$only" ]; then
    printf '%s\t%s\n' "$level" "$only"
  elif grep -q "^$level " "$ROOT/scripts/ci-shards.txt"; then
    awk -v l="$level" '$1 == l {print $1 "\t" $2}' "$ROOT/scripts/ci-shards.txt"
  else
    printf '%s\t\n' "$level"
  fi
done | jq -Rnc '[inputs | split("\t") | {level: .[0], quests: .[1]}]'
