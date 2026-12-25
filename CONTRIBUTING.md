# Contributing

This page is for people who build Kafka Quest. Learners do not need it: commit your own code and `quest save` your record however you like in your fork.

## Pull requests

`main` takes squash merges by default: the pull request becomes one commit, with its title as the subject and its description as the body, so those two are what the history keeps. A pull request that bundles several finished items, one commit each (for example a stack of levels), is rebase-merged instead, so `main` keeps one commit per item. Then every commit in it needs a conventional title, and the fix commits CI needed land on `main` too.

**Title**: [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/), checked by the `conventions` workflow:

```
<type>(<scope>): <summary>
```

- **type**: what kind of change

  | Type | For |
  |---|---|
  | `feat` | a new level, quest, command, or capability |
  | `fix` | a bug, including an unfair level (a wrong answer passes, a right one fails) |
  | `docs` | guides, design docs, the level map, README |
  | `ci` | workflows and CI scripts |
  | `test` | tests only |
  | `refactor` | code changes that change no behavior |
  | `perf` | faster or lighter, same behavior |
  | `chore` | tooling, dependencies, repository settings |
  | `revert` | undoing an earlier change |

- **scope** (optional): where. A level (`L1` … `L20`), an act's shared code (`act3` … `act5`), or one of `quest`, `referee`, `sim`, `gen`, `cluster`, `lab`, `studio`, `solutions`, `docs`, `curriculum`, `ci`, `devcontainer`.
- **summary**: imperative mood ("add", not "added"), no trailing period, the whole title within 72 characters.
- **Breaking change**: add `!` after the type or scope, for example `feat(cluster)!: run a dedicated KRaft controller`, when learners must do something (such as `make down && make up`), and say what in the description.

Examples:

```
feat(L3): grow the topic mid-run and compare group protocols
fix(L5): register the transactional ID at startup
ci: play only the levels a change can affect
docs(curriculum): plan scaling out in Act 5
```

**Description**: fill in the template (Summary, Why, Checked, Follow-ups). The workflow requires a Summary.

**Branches**: name them `<type>/<short-topic>`, for example `feat/l3-partitions`. Branch from the latest `main`, and do not stack pull requests on other open branches: a squash merge gives the commits new identities, and a stacked branch would carry the old ones along. When several items are ready together, put them on one branch, one commit each, and open one pull request: CI then plays them once instead of once per pull request. Merged branches are deleted automatically.

**Keeping up with `main`: rebase, never merge.** When `main` moves, rebase your branch onto it (`git fetch && git rebase origin/main`, then `git push --force-with-lease`), or use *Update branch → Update with rebase* on the pull request. No merge commits on branches: together with squash and rebase merges, both your branch and `main` stay linear. "Rebase and merge" copies every commit of a pull request onto `main` with new identities, so use it only for the bundled pull requests above, and rebase other open branches onto `main` afterwards.

**Reference solutions**: `solutions` always matches `main`. If your pull request changes a level and its solution, push the solution to `solutions-pr/<your branch>` (for example `solutions-pr/feat/l3-partitions`, branched from `solutions`). CI uses it for your pull request only, and the `solutions-pr` workflow merges it into `solutions` when your pull request merges. Never push level-specific changes straight to `solutions` while they are not on `main`: every other open pull request would test against them. Do not push `solutions` by hand after a merge either: the workflow does it, and a hand push races it (the workflow's push is then rejected).

## Commits

Commits inside a squash-merged pull request disappear into the squash, so their messages are free. Use the same convention anyway: it makes the squash message easy to write, and a pull request that ends up rebase-merged needs it on every commit.

The `solutions` branch has no pull requests, so its commits are the history: use the convention there, usually with the level as scope (`fix(L3): rebuild the pgx batch on each retry`).

## Local checks (optional)

```bash
make hooks   # commit-msg: the title convention; pre-commit: gofmt and go vet on staged Go files
```

To check a title by hand: `scripts/check-title.sh "feat(L3): ..."`. To remove the hooks: `git config --unset core.hooksPath`.

## CI

The `levels` workflow plays only the levels a change can affect; `scripts/ci-levels.sh` holds the rules (a level's files play that level, docs play nothing, code one act owns plays that act's levels, other shared code plays every level). Code only one act uses goes in an `actN/` directory or an `actN_*.go` file, so changes to it skip the other acts. The raid (L20) replays L5, L8, L14, and L15's code, so changes to those levels play L20 too.

`scripts/ci-plan.sh` decides what a run plays from earlier runs:

- **A later push to a pull request whose previous run passed** plays only what changed since that push.
- **A later push after a run that failed or was cancelled** decides per level, from each level's newest finished result on the pull request. It plays a level that failed, a level that passed on a commit whose later changes affect it, and a level that never finished but is affected by the pull request. A cancelled job is no result: the run before decides for that level. So fixing two failed levels replays those two and what the fix touches, not everything.
- **A merge to `main` whose tree already passed on its pull request** plays nothing.
- **A first push, force push, or rebase** plays everything the pull request changes against its base.

When you change a rule, add a case to `scripts/ci-levels_test.sh`, which the `test` job runs. Changes to these two scripts alone play no level.

A transient failure (a 504 or 429 while downloading tools) needs no commit: once the run has finished, rerun its failed jobs (`gh run rerun <run> --failed`).

## Levels

A level is done when CI proves it is fair: the starter code fails, wrong variants fail, and the reference solution on the `solutions` branch passes (`solutions/<level>/expect.txt`). See [the design](docs/design.md) for how levels are built and graded.

**Quest IDs never change.** Learners' records (`record/progress.json`) and `NOTES.md` headings are keyed by quest ID, so a new quest takes the next free number in its level, even after the quiz (L4-5 came after the L4-4 quiz), and a removed quest's number is not reused. A change learners must act on (new quests, new lab pieces, new files, changed scoring) gets an entry in [Course updates](docs/updates.md) in the same pull request.

**One page to work from.** Every quest has a web page, `docs/quests/<ID>.md`, and `quest show` is its short version. Both are made from the level and the guide, so never edit a page: change the source, then run

```bash
go test ./internal/quest -run TestQuestPages -update
```

`TestQuestPages` and `TestQuestShowFits` check that every quest has the same parts in the same order, gives away no hint, and fits in 30 lines of 100 characters in the terminal. A new page also needs a line in `mkdocs.yml`. Each fact lives in one place:

- `goal` in `level.yaml` says what happens and what must hold; its first sentence is the page's headline. No file paths, `TODO` names, or traffic numbers: the page adds them from the starter and from `run`.
- What an SLI means in plain words is in `plainSLOs` (`internal/quest/brief.go`). A new SLI needs an entry.
- `read` lists the guide headings a quest needs. The page links to them and shows their pictures. The guide's Quests section keeps only commands, reading, and tables, under a heading with the quest's ID; the page repeats them.
- `steps` split a mission whose parts can be finished one at a time. Each step names its own SLOs and marks its code `TODO(L3-2b)`. Use them only if a step's SLO can hold while the other steps are not done; otherwise a failed check points at the wrong step. Boss fights have none.
- A `TODO` marks a place and asks a question. It does not repeat the task.
- Hints and reviews go in `spoilers/<level>.yaml`, by quest ID; `level.yaml` rejects them. Changes there play no level.
- Where many designs work, hints offer several with what each costs, and the last one says what must be true for any of them.

`TestBriefsMatchFiles` checks that steps, `TODO`s, SLOs, and headings agree.

**Pictures.** `docs/figures/*.go` draws two kinds, with the same colors and numbers, and red where it goes wrong:

- **Order** (`New`): if the result depends on which of two or more actors is first (a race, a crash between two steps, a rebalance, async work), the guide section needs a picture. One row per actor, time from left to right.
- **Structure** (`NewMap`): if the point is what is where, or which way something goes (partitions, zones, schemas, files), a picture helps. One row per place or case.

Settings, names, and lists are better as text or a table.

```bash
go test ./docs/figures -update                          # draw the .svg files again
```

Put the picture into the guide with an alternative text and a numbered list right below it, one item per number. The tests check that, that nothing overlaps or is cut off, and that a quest page shows the picture. A page shows the pictures of the sections in its `read` list; a section that no quest reads names one with `<!-- pictures for L18-2 -->` below its heading. Look at the picture in light and dark mode too, and draw it once with `GOARCH=amd64` (CI's architecture). On the site, `docs/assets/pictures.js` enlarges a picture on a click and gives it the colors of the light/dark button. A picture shows the problem and the mechanism the section explains, never a quest's solution.

**Learner programs are Java** ([design, section 9](docs/design.md#9-learner-code-in-java-decided-2026-12)). Each program is a Gradle subproject at `levels/<level>/<program>/` with its own `build.gradle.kts`, found by `settings.gradle.kts`; shared code for programs is in `java/studio`. `./gradlew build` compiles every program and runs the studio tests. Producer programs read the game servers' events with `studio.GameServer.events()`. A variant under `solutions/<level>/<variant>/` mirrors the level's layout, for example `final/shipper/src/main/java/shipper/Shipper.java`.
