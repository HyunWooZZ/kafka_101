# The raid runs the learner's code from earlier levels, so its reference
# solution is theirs: copy each level's final variant into place.
for level in L5-exactly-once L8-poison-pill L14-strange-players L15-make-it-visible; do
  rsync -a --exclude setup.sh "solutions/$level/final/" "levels/$level/"
done
