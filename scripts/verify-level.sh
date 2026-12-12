#!/usr/bin/env bash
# Plays a level end to end with known code variants and checks that each
# quest passes or fails as expected. Used by CI to prove a level is fair:
# the starter code must fail, and the reference solution must pass.
#
#   scripts/verify-level.sh <level-dir-name>    e.g. L2-event-night
#
# Expectations live in solutions/<level>/expect.txt, one per line:
#   <variant> <quest-id> pass|fail
# Variant "starter" is the code as shipped. Any other variant is a directory
# solutions/<level>/<variant>/ whose files are copied over levels/<level>/.
# If the variant has a setup.sh, it runs first (for quests solved with
# commands, such as creating or fixing a topic) and is not copied.
set -euo pipefail

LEVEL="$1"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
LEVEL_DIR="$ROOT/levels/$LEVEL"
SOL_DIR="$ROOT/solutions/$LEVEL"
cd "$ROOT"

# Answers every NOTES.md section so the run is not blocked on predictions.
fill_notes() {
  sed -i.bak -E 's/^(## .+)$/\1\n\nfilled by verify-level.sh\n/' "$LEVEL_DIR/NOTES.md"
  rm -f "$LEVEL_DIR/NOTES.md.bak"
}

failures=0
while read -r variant quest want; do
  [[ -z "$variant" || "$variant" == \#* ]] && continue
  git checkout -q -- "levels/$LEVEL"
  if [[ "$variant" != "starter" ]]; then
    rsync -a --exclude setup.sh "$SOL_DIR/$variant/" "$LEVEL_DIR/"
    if [[ -f "$SOL_DIR/$variant/setup.sh" ]]; then
      echo "::group::$variant / $quest setup.sh"
      bash -euo pipefail "$SOL_DIR/$variant/setup.sh"
      echo "::endgroup::"
    fi
  fi
  fill_notes

  echo "::group::$variant / $quest (want $want)"
  set +e
  bin/quest check "$quest"
  code=$?
  if [[ $code == 3 ]]; then
    # The quest set up data to inspect; the answer is already in the notes.
    bin/quest check "$quest"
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
done < "$SOL_DIR/expect.txt"

git checkout -q -- "levels/$LEVEL"
exit $((failures > 0))
