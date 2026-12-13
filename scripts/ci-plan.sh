#!/usr/bin/env bash
# Picks the levels a levels-workflow run plays, as a JSON array, and says
# why on stderr. Rules (scripts/ci-levels.sh decides which levels a set of
# changed files affects):
#
#   workflow_dispatch     the levels asked for
#   a push to a pull      only what changed since the previous push, if the
#   request               run for that push passed. Every level the earlier
#                         commits affected has passed on one of them since.
#                         If it did not pass (failed, or cancelled by a job
#                         timeout), the levels whose verify job did not pass
#                         in the latest run that played any, plus what
#                         changed since its commit: the others passed there
#                         (or before, by the same rule). Otherwise (first
#                         push, force push, rebase) everything the pull
#                         request changes against its base.
#   a push to main        nothing if it is a squash merge whose tree is the
#                         pull request's head, that head was up to date with
#                         main, and its run passed: that run already played
#                         this tree. Otherwise what the push changed.
#
# Inputs come from the environment: EVENT, ACTION, INPUT (dispatch), BASE
# (the pull request's base), BEFORE, SHA, REPO, and GH_TOKEN for gh.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
levels="$ROOT/scripts/ci-levels.sh"

# passed reports whether a levels run for commit $1 (event $2) succeeded.
passed() {
  local n
  n=$(gh run list -R "$REPO" --workflow levels.yml --commit "$1" --event "$2" \
    --json conclusion -q 'map(select(.conclusion == "success")) | length' 2>/dev/null || echo 0)
  [ "${n:-0}" -gt 0 ]
}

# lastplayed finds the latest earlier levels run of this pull request that
# planned and finished playing at least one level, walking back from $1
# through the commits since the base $2 (event $3). A run whose verify jobs
# were all cancelled (a newer push came) tells nothing and is skipped. It
# prints the run's commit, then the levels whose verify job did not pass
# there, one per line; it fails if there is no such run.
lastplayed() {
  local c id jobs
  for c in $(git -C "$ROOT" rev-list "$2..$1"); do
    id=$(gh run list -R "$REPO" --workflow levels.yml --commit "$c" --event "$3" --limit 1 \
      --json databaseId,status -q 'map(select(.status == "completed")) | .[0].databaseId // empty' 2>/dev/null) || continue
    [ -n "$id" ] || continue
    jobs=$(gh run view -R "$REPO" "$id" --json jobs -q '.jobs[] | "\(.name)\t\(.conclusion)"') || continue
    printf '%s\n' "$jobs" | grep -q $'^plan\tsuccess$' || continue
    printf '%s\n' "$jobs" | grep -qE $'^verify \(.+\)\t(success|failure)$' || continue
    echo "$c"
    printf '%s\n' "$jobs" | sed -nE 's/^verify \((.+)\)\t(.*)$/\1 \2/p' | awk '$2 != "success" {print $1}'
    return 0
  done
  return 1
}

# ancestor reports whether commit $1 is in the history of commit $2.
ancestor() {
  git -C "$ROOT" merge-base --is-ancestor "$1" "$2" 2>/dev/null
}

case "$EVENT" in
  workflow_dispatch)
    exec "$levels" --list "$INPUT" ;;
  pull_request)
    if [ "${ACTION:-}" = synchronize ] && [ -n "${BEFORE:-}" ] && ancestor "$BEFORE" HEAD && passed "$BEFORE" pull_request; then
      echo "the run for the previous push ($BEFORE) passed: playing what changed since" >&2
      exec "$levels" "$BEFORE" HEAD
    fi
    if [ "${ACTION:-}" = synchronize ] && [ -n "${BEFORE:-}" ] && ancestor "$BEFORE" HEAD && found=$(lastplayed "$BEFORE" "$BASE" pull_request); then
      since=$(head -1 <<<"$found")
      failed=$(tail -n +2 <<<"$found")
      echo "the levels run for $since did not pass: playing its unpassed levels (${failed//$'\n'/ }) and what changed since" >&2
      changed=$("$levels" "$since" HEAD)
      { jq -r '.[]' <<<"$changed"; printf '%s\n' "$failed"; } | sed '/^$/d' | sort -u | jq -Rsc 'split("\n") | map(select(length > 0))'
      exit 0
    fi
    echo "playing everything this pull request changes against its base" >&2
    exec "$levels" "$BASE" HEAD ;;
  push)
    pr=$(gh api "repos/$REPO/commits/$SHA/pulls" -q '.[0].number // empty' 2>/dev/null || true)
    if [ -n "$pr" ]; then
      head=$(gh api "repos/$REPO/pulls/$pr" -q .head.sha)
      git -C "$ROOT" fetch -q origin "+refs/pull/$pr/head:refs/remotes/origin/pr-head" || true
      if [ "$(git -C "$ROOT" rev-parse "$SHA^{tree}")" = "$(git -C "$ROOT" rev-parse "$head^{tree}" 2>/dev/null)" ] \
        && ancestor "$BEFORE" "$head" && passed "$head" pull_request; then
        echo "#$pr played this exact tree on $head and passed: nothing to play" >&2
        echo '[]'
        exit 0
      fi
    fi
    echo "playing what this push changed" >&2
    exec "$levels" "$BEFORE" HEAD ;;
  *)
    echo "unknown event $EVENT: playing every level" >&2
    exec "$levels" --list all ;;
esac
