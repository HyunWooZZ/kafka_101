#!/usr/bin/env bash
# Picks the levels CI must verify and prints them as a JSON array, so each
# run starts clusters only for levels a change can affect.
#
#   scripts/ci-levels.sh <base-ref> [head-ref]   levels affected by base..head
#   scripts/ci-levels.sh --list <a,b|all>         named levels, checked to exist
#   scripts/ci-levels.sh --files < paths          levels affected by these changed
#                                                 paths (one per line); for tests
#   scripts/ci-levels.sh --hints-only old new     exit 0 if two level.yaml files
#                                                 differ only in hints; for tests
#
# Rules for a changed file:
#   levels/<L>/...                           verify level L
#   levels/<L>/level.yaml, hints only        nothing (hints change no grading;
#                                             needs a base and head to compare)
#   docs (level guides too), *.md,           nothing (the docs workflow builds them;
#   mkdocs.yml, the docs workflow             a guide's text changes no grading, and
#                                             CI's guide smoke tests live in the
#                                             workflow, not in the guides)
#   workflow, .devcontainer/, LICENSE,
#   contribution checks and their hooks,
#   this script, its test, ci-plan.sh         nothing (the plan job runs this
#                                             script on every pull request, and
#                                             the test job runs its test)
#   code one act owns: a path under an       the levels of act N (`act: N` in
#   actN/ directory or a file named actN_*,  level.yaml). Shared code calls into
#   Act 2's Java helpers, Act 3's lab        it only for that act's quests
#   anything else (internal/, cmd/, pkg/,    every level: shared code and the
#   k8s/, scripts/, go.mod, Makefile, ...)   cluster can break any of them
# An empty or unknown base (a new branch) also means every level.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
# Plain loops instead of mapfile and friends: this also runs on macOS bash 3.2.
ALL=()
for d in "$ROOT"/levels/*/; do ALL+=("$(basename "$d")"); done

json() {
  if [ $# -eq 0 ]; then echo '[]'; return; fi
  printf '%s\n' "$@" | sort -u | jq -Rsc 'split("\n") | map(select(length > 0))'
}

if [ "${1:-}" = "--list" ]; then
  if [ "${2:-all}" = "all" ]; then json "${ALL[@]}"; exit 0; fi
  picked=()
  IFS=',' read -ra names <<<"$2"
  for n in "${names[@]}"; do
    n="$(echo "$n" | xargs)"
    [ -n "$n" ] || continue
    [ -d "$ROOT/levels/$n" ] || { echo "unknown level: $n (have: ${ALL[*]})" >&2; exit 1; }
    picked+=("$n")
  done
  json ${picked[@]+"${picked[@]}"}
  exit 0
fi

# without_hints prints a level.yaml (stdin) without its quests' hints lists.
# Every hint is one line, so a hints list ends at the first line indented
# less than its items.
without_hints() {
  awk '/^    hints:[[:space:]]*$/ { skip = 1; next } skip && /^      / { next } { skip = 0; print }'
}

if [ "${1:-}" = "--hints-only" ]; then
  [ "$(without_hints <"$2")" = "$(without_hints <"$3")" ]
  exit
fi

# hints_only reports whether level.yaml path $1 changed only in its hints
# between $BASE_REF and $HEAD_REF.
BASE_REF=""
HEAD_REF=""
hints_only() {
  local old new
  [ -n "$BASE_REF" ] || return 1
  old=$(git -C "$ROOT" show "$BASE_REF:$1" 2>/dev/null) || return 1
  new=$(git -C "$ROOT" show "$HEAD_REF:$1" 2>/dev/null) || return 1
  [ "$(without_hints <<<"$old")" = "$(without_hints <<<"$new")" ]
}

# act_of prints the act that owns path, or nothing if it is shared.
act_of() {
  case "$1" in
    */act[0-9]/* | act[0-9]/*) echo "$1" | sed -E 's#(^|.*/)act([0-9])/.*#\2#' ;;
    */act[0-9]_* | act[0-9]_*) echo "$1" | sed -E 's#(^|.*/)act([0-9])_[^/]*$#\2#' ;;
    k8s/zones.yaml) echo 1 ;;
    java/studio/src/*/java/studio/Schemas*.java | java/studio/src/*/java/studio/Fraud*.java) echo 2 ;;
    k8s/rustfs.yaml | k8s/lakekeeper.yaml | k8s/connect.yaml | k8s/connect/* | scripts/lake.sql | scripts/lab-smoke.sh | .github/workflows/lab.yml) echo 3 ;;
    k8s/flink.yaml | k8s/flink/*) echo 4 ;;
    k8s/monitoring.yaml | k8s/security-patch.json | k8s/cruise-control-patch.json | k8s/kafka-tiered/* | k8s/dr.yaml) echo 5 ;;
  esac
}

# levels_of_act prints the levels whose level.yaml says `act: <n>`.
levels_of_act() {
  local l
  for l in "${ALL[@]}"; do
    grep -qE "^act: $1\s*$" "$ROOT/levels/$l/level.yaml" 2>/dev/null && echo "$l"
  done
  return 0
}

# classify reads changed paths on stdin and prints the levels to play.
classify() {
  local picked=() f l act
  while IFS= read -r f; do
    [ -n "$f" ] || continue
    act=$(act_of "$f")
    if [ -n "$act" ]; then
      for l in $(levels_of_act "$act"); do picked+=("$l"); done
      continue
    fi
    case "$f" in
      levels/*)
        case "$f" in
          levels/*/level.yaml)
            if hints_only "$f"; then
              echo "$f: only hints changed" >&2
              continue
            fi ;;
        esac
        l="${f#levels/}"; l="${l%%/*}"; picked+=("$l")
        # The raid replays these levels' code.
        case "$l" in
          L5-exactly-once | L8-poison-pill | L14-strange-players | L15-make-it-visible) picked+=(L20-the-raid) ;;
        esac ;;
      docs/* | *.md | mkdocs.yml | .github/workflows/docs.yml | .devcontainer/* | LICENSE | .gitignore)
        ;;
      .github/workflows/conventions.yml | .github/pull_request_template.md | scripts/check-title.sh | scripts/hooks/*)
        ;;
      scripts/ci-levels.sh | scripts/ci-levels_test.sh | scripts/ci-plan.sh)
        ;;
      *)
        echo "$f is shared: verifying every level" >&2
        json "${ALL[@]}"
        return ;;
    esac
  done

  # A deleted level has nothing left to verify.
  local existing=()
  for l in ${picked[@]+"${picked[@]}"}; do
    [ -d "$ROOT/levels/$l" ] && existing+=("$l")
  done
  json ${existing[@]+"${existing[@]}"}
}

if [ "${1:-}" = "--files" ]; then
  classify
  exit 0
fi

base="${1:-}"
head="${2:-HEAD}"
if [ -z "$base" ] || ! git -C "$ROOT" cat-file -e "$base^{commit}" 2>/dev/null; then
  echo "no usable base ($base): verifying every level" >&2
  json "${ALL[@]}"
  exit 0
fi
BASE_REF="$base"
HEAD_REF="$head"
git -C "$ROOT" diff --name-only "$base" "$head" | classify
