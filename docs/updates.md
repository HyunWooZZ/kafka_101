# Course updates

Kafka Quest keeps growing: new quests, better hints, new lab pieces. This page says how to take an update without losing your work, and what each update asks of you.

## What an update keeps

- **Your record.** `record/` is git-ignored, so no update touches it. Quest IDs never change: a new quest takes the next free number (L4-5 after the L4-4 quiz, for example), so every result you have keeps pointing at the same quest. New quests appear in `quest status`.
- **Your scores.** `progress.json` keeps your best score per quest. When the scoring rules change, a score you already have stays as it is; the new rules apply to your next pass.
- **Your code and notes**, as long as you commit them first: they are files in git, and an update is a merge.

## Taking an update

Commit your work, then merge the course's `main`:

```bash
git add -A && git commit -m "my progress"   # your code and NOTES.md (record/ is ignored)
quest save                                  # optional: commit record/ too

git pull                                    # if you opened the course repository itself
git fetch upstream && git merge upstream/main   # if you work in a fork (gh repo fork --remote sets upstream)

make build                                  # rebuild quest with the new levels and rules
```

The lab needs nothing: `quest check` starts any new lab piece the first time a quest needs it.

**Conflicts** happen where the course changed a line you changed too, usually a starter file you already solved or a question in `NOTES.md`:

- Your code: keep your version (`git checkout --ours <file>`), then read the update's notes below in case the starter's comments changed what the quest expects.
- `NOTES.md`: keep both. Your answers stay under their headings, and the new sections the update adds go where it put them. A missing heading only matters for the quest that needs it: `quest check` tells you which section is empty.

Then `git add` the files and `git commit`.

## Updates

### 2026-12-18: zones, contract hints, weighted hint costs

- **L4-5 Read in your own zone** (🔵, 30 points) and **L4-6 Zones, racks, and the bill** (🗺️, 10 points) are new, after the L4-4 quiz. L4-5 runs on a new three-zone cluster that `quest check L4-5` (or `make zones`) starts next to the studio's; it needs about 2 GB more memory, which the 4-core Codespace has. New files: `levels/L4-the-payment-topic/zones/`. `NOTES.md` of L4 gains two sections at the end.
- **A last hint on every Java quest of L2-L11**: the "done when" checklist plus the Java the task needs. If you had opened every hint of such a quest, `quest hint` has one more to give.
- **Hint costs are weighted.** Hints share the points between the full score and a quarter of it, the first one cheapest (weights from 0.7 to 1.3), so opening every hint leaves a quarter. `quest hint` shows what the next hint costs.
