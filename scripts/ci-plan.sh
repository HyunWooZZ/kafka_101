#!/usr/bin/env bash
# Picks the levels a levels-workflow run plays, as a JSON array, and says
# why on stderr. Rules (scripts/ci-levels.sh decides which levels a set of
# changed files affects):
#
#   workflow_dispatch     the levels asked for
#   schedule              every level: the weekly run finds what changed
#                         outside the repository (images, Maven, GitHub)
#   a push to a pull      only what changed since the previous push, if the
#   request               run for that push passed. Every level the earlier
#                         commits affected has passed on one of them since.
#                         If it did not pass (failed, or cancelled), per
#                         level by its newest finished result on this pull
#                         request: a level that failed, or passed on a
#                         commit whose later changes affect it, or never
#                         finished but is affected by the pull request.
#                         Otherwise (first push, force push, rebase)
#                         everything the pull request changes against its
#                         base.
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

# level_results turns one run's jobs (stdin, "<name>\t<conclusion>") into a
# line per level with a result: "<level> <commit $1> <success|failure>".
level_results() {
  sed -nE 's/^verify \(([^ )]+)[^)]*\)\t(.*)$/\1 \2/p' | awk -v c="$1" '
    !($1 in n) { order[++levels] = $1 }
    { n[$1]++; if ($2 == "success") ok[$1]++; if ($2 == "failure") bad[$1]++ }
    END {
      for (i = 1; i <= levels; i++) {
        l = order[i]
        if (bad[l]) print l, c, "failure"
        else if (ok[l] == n[l]) print l, c, "success"
      }
    }'
}

# results prints, for every level a levels run of this pull request
# finished (passed or failed), the newest such result: "<level> <commit>
# <success|failure>". It walks back from commit $1 through the commits since
# the base $2 (event $3). A level played in several jobs (ci-shards.txt)
# failed if one of them did, and passed if all did. Cancelled or skipped jobs
# are no result: the run before decides for that level.
results() {
  local c id
  for c in $(git -C "$ROOT" rev-list "$2..$1"); do
    for id in $(gh run list -R "$REPO" --workflow levels.yml --commit "$c" --event "$3" \
      --json databaseId,status -q '.[] | select(.status == "completed") | .databaseId' 2>/dev/null); do
      gh run view -R "$REPO" "$id" --json jobs -q '.jobs[] | "\(.name)\t\(.conclusion)"' 2>/dev/null |
        level_results "$c"
    done
  done | awk '!seen[$1]++'
}

# replay prints the levels to play after an earlier run of this pull
# request: those whose newest result failed, those that passed on a commit
# whose later changes affect them, and those never played that the pull
# request affects. $1 is the commit to walk back from, $2 the base.
replay() {
  local res commit level
  res=$(results "$1" "$2" pull_request)
  awk '$3 == "failure" {print $1}' <<<"$res"
  for commit in $(awk '$3 == "success" {print $2}' <<<"$res" | sort -u); do
    "$levels" "$commit" HEAD 2>/dev/null | jq -r '.[]' | while read -r level; do
      if grep -qxF "$level $commit success" <<<"$res"; then echo "$level"; fi
    done
  done
  # Levels with no result at all: whatever the pull request changes.
  "$levels" "$2" HEAD 2>/dev/null | jq -r '.[]' | while read -r level; do
    if ! awk -v l="$level" '$1 == l {found = 1} END {exit !found}' <<<"$res"; then echo "$level"; fi
  done
}

# ancestor reports whether commit $1 is in the history of commit $2.
ancestor() {
  git -C "$ROOT" merge-base --is-ancestor "$1" "$2" 2>/dev/null
}

# For scripts/ci-levels_test.sh.
if [ "${1:-}" = "--level-results" ]; then
  level_results "$2"
  exit 0
fi

case "$EVENT" in
  schedule)
    echo "the weekly run: playing every level" >&2
    exec "$levels" --list all ;;
  workflow_dispatch)
    exec "$levels" --list "$INPUT" ;;
  pull_request)
    if [ "${ACTION:-}" = synchronize ] && [ -n "${BEFORE:-}" ] && ancestor "$BEFORE" HEAD && passed "$BEFORE" pull_request; then
      echo "the run for the previous push ($BEFORE) passed: playing what changed since" >&2
      exec "$levels" "$BEFORE" HEAD
    fi
    if [ "${ACTION:-}" = synchronize ] && [ -n "${BEFORE:-}" ] && ancestor "$BEFORE" HEAD; then
      echo "the run for the previous push ($BEFORE) did not pass: per level, playing what failed last time or changed since it last passed" >&2
      replay "$BEFORE" "$BASE" | sort -u | jq -Rsc 'split("\n") | map(select(length > 0))'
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
