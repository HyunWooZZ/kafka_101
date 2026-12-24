#!/usr/bin/env bash
# Plays a level end to end with known code variants and checks that each
# quest passes or fails as expected. Used by CI to prove a level is fair:
# the starter code must fail, and the reference solution must pass.
#
#   scripts/verify-level.sh <level-dir-name> [quests]
#                           e.g. L2-event-night, or L11-follow-the-database L11-3,L11-4
#
# With quests (comma-separated), only their expectations are played.
# Expectations live in solutions/<level>/expect.txt, one per line:
#   <variant> <quest-id> pass|fail
# Variant "starter" is the code as shipped. Any other variant is a directory
# solutions/<level>/<variant>/ whose files are copied over levels/<level>/.
# If the variant has a setup.sh, it runs first (for quests solved with
# commands, such as creating or fixing a topic) and is not copied.
set -euo pipefail

LEVEL="$1"
QUESTS="${2:-}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
LEVEL_DIR="$ROOT/levels/$LEVEL"
SOL_DIR="$ROOT/solutions/$LEVEL"
cd "$ROOT"

# Answers every NOTES.md section so the run is not blocked on predictions.
fill_notes() {
  sed -i.bak -E 's/^(## .+)$/\1\n\nfilled by verify-level.sh\n/' "$LEVEL_DIR/NOTES.md"
  rm -f "$LEVEL_DIR/NOTES.md.bak"
}

# expectations prints the lines to play: all, or those of QUESTS.
expectations() {
  awk -v only="$QUESTS" '
    BEGIN { n = split(only, q, ","); for (i = 1; i <= n; i++) pick[q[i]] = 1 }
    /^[[:space:]]*(#|$)/ { next }
    only == "" || ($2 in pick)' "$SOL_DIR/expect.txt"
}

# A level split into several CI jobs must not lose a quest between them.
sharded=$(awk -v l="$LEVEL" '$1 == l {gsub(",", "\n", $2); print $2}' scripts/ci-shards.txt)
if [[ -n "$sharded" ]]; then
  for q in $(QUESTS="" expectations | awk '{print $2}' | sort -u); do
    if ! grep -qxF "$q" <<<"$sharded"; then
      echo "::error::$q is in $LEVEL's expect.txt, but no job in scripts/ci-shards.txt plays it"
      exit 1
    fi
  done
fi
want_runs=$(expectations | wc -l)
if [[ $want_runs -eq 0 ]]; then
  echo "::error::$LEVEL has no expectations for quests '$QUESTS'"
  exit 1
fi

failures=0
ran=0
# The loop reads expectations on fd 3 and every command gets /dev/null as
# stdin: a command that reads stdin (kubectl exec -i, for one) would
# otherwise swallow the remaining expectations and end the loop early.
while read -r variant quest want <&3; do
  ran=$((ran + 1))
  git checkout -q -- "levels/$LEVEL"
  if [[ "$variant" != "starter" ]]; then
    rsync -a --exclude setup.sh "$SOL_DIR/$variant/" "$LEVEL_DIR/"
    if [[ -f "$SOL_DIR/$variant/setup.sh" ]]; then
      echo "::group::$variant / $quest setup.sh"
      bash -euo pipefail "$SOL_DIR/$variant/setup.sh" </dev/null
      echo "::endgroup::"
    fi
  fi
  fill_notes

  echo "::group::$variant / $quest (want $want)"
  set +e
  bin/quest check "$quest" </dev/null
  code=$?
  if [[ $code == 3 ]]; then
    # The quest set up data to inspect; the answer is already in the notes.
    bin/quest check "$quest" </dev/null
    code=$?
  fi
  set -e
  echo "::endgroup::"

  case "$code" in
    0) got=pass ;;
    2) got=fail ;;
    *) echo "::error::$variant / $quest: quest exited with $code (environment error)"; exit 1 ;;
  esac
  if [[ "$got" == "$want" ]]; then
    echo "✅ $variant / $quest: $got as expected"
  else
    echo "::error::$variant / $quest: got $got, want $want"
    failures=$((failures + 1))
  fi
done 3< <(expectations)

git checkout -q -- "levels/$LEVEL"
if [[ $ran -ne $want_runs ]]; then
  echo "::error::ran $ran of $want_runs expectations"
  exit 1
fi
exit $((failures > 0))
