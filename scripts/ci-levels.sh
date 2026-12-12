#!/usr/bin/env bash
# Picks the levels CI must verify and prints them as a JSON array, so each
# run starts clusters only for levels a change can affect.
#
#   scripts/ci-levels.sh <base-ref> [head-ref]   levels affected by base..head
#   scripts/ci-levels.sh --list <a,b|all>         named levels, checked to exist
#   scripts/ci-levels.sh --files < paths          levels affected by these changed
#                                                 paths (one per line); for tests
#
# Rules for a changed file:
#   levels/<L>/... or docs/levels/<L>.md     verify level L
#   other docs, *.md, mkdocs.yml, the docs   nothing (the docs workflow builds them)
#   workflow, .devcontainer/, LICENSE,
#   contribution checks and their hooks,
#   this script and its test                  nothing (the plan job runs this
#                                             script on every pull request, and
#                                             the test job runs its test)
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

# classify reads changed paths on stdin and prints the levels to play.
classify() {
  local picked=() f l
  while IFS= read -r f; do
    [ -n "$f" ] || continue
    case "$f" in
      levels/*)
        l="${f#levels/}"; picked+=("${l%%/*}") ;;
      docs/levels/*.md)
        l="${f#docs/levels/}"; picked+=("${l%.md}") ;;
      docs/* | *.md | mkdocs.yml | .github/workflows/docs.yml | .devcontainer/* | LICENSE | .gitignore)
        ;;
      .github/workflows/conventions.yml | .github/pull_request_template.md | scripts/check-title.sh | scripts/hooks/*)
        ;;
      scripts/ci-levels.sh | scripts/ci-levels_test.sh)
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
git -C "$ROOT" diff --name-only "$base" "$head" | classify
