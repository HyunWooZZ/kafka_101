# Contributing

This page is for people who build Kafka Quest. Learners do not need it: commit your own code and `quest save` your record however you like in your fork.

## Pull requests

`main` accepts squash merges only. Each pull request becomes one commit on `main`, with the pull request's title as its subject and its description as its body, so those two are what the history keeps.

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

- **scope** (optional): where. A level (`L1` … `L19`), or one of `quest`, `referee`, `sim`, `gen`, `cluster`, `studio`, `solutions`, `docs`, `curriculum`, `ci`, `devcontainer`.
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

**Branches**: name them `<type>/<short-topic>`, for example `feat/l3-partitions`. Branch from the latest `main`, and do not stack pull requests on other open branches: a squash merge gives the commits new identities, and a stacked branch would carry the old ones along. Merged branches are deleted automatically.

**Keeping up with `main`: rebase, never merge.** When `main` moves, rebase your branch onto it (`git fetch && git rebase origin/main`, then `git push --force-with-lease`), or use *Update branch → Update with rebase* on the pull request. No merge commits on branches: together with squash merges, both your branch and `main` stay linear. The "Rebase and merge" button stays off on purpose: it copies every commit of a pull request onto `main` with new identities, so every commit would need a conventional title and branches based on it would carry duplicates.

**Reference solutions**: `solutions` always matches `main`. If your pull request changes a level and its solution, push the solution to `solutions-pr/<your branch>` (for example `solutions-pr/feat/l3-partitions`, branched from `solutions`). CI uses it for your pull request only, and the `solutions-pr` workflow merges it into `solutions` when your pull request merges. Never push level-specific changes straight to `solutions` while they are not on `main`: every other open pull request would test against them.

## Commits

Commits inside a pull request disappear into the squash, so their messages are free. Use the same convention anyway if you can; it makes the squash message easy to write.

The `solutions` branch has no pull requests, so its commits are the history: use the convention there, usually with the level as scope (`fix(L3): rebuild the pgx batch on each retry`).

## Local checks (optional)

```bash
make hooks   # commit-msg: the title convention; pre-commit: gofmt and go vet on staged Go files
```

To check a title by hand: `scripts/check-title.sh "feat(L3): ..."`. To remove the hooks: `git config --unset core.hooksPath`.

## CI

The `levels` workflow plays only the levels a change can affect; `scripts/ci-levels.sh` holds the rules (a level's files play that level, docs play nothing, code one act owns plays that act's levels, other shared code plays every level). Code only one act uses goes in an `actN/` directory or an `actN_*.go` file, so changes to it skip the other acts. `scripts/ci-plan.sh` adds two shortcuts: a later push to a pull request plays only what changed since the previous push if that run passed, and a squash merge that already passed on its pull request plays nothing on `main`. When you change a rule, add a case to `scripts/ci-levels_test.sh`, which the `test` job runs. Changes to these two scripts alone play no level.

## Levels

A level is done when CI proves it is fair: the starter code fails, wrong variants fail, and the reference solution on the `solutions` branch passes (`solutions/<level>/expect.txt`). See [the design](docs/design.md) for how levels are built and graded.

**Learner programs are Java** ([design, section 9](docs/design.md#9-learner-code-in-java-decided-2026-12)). Each program is a Gradle subproject at `levels/<level>/<program>/` with its own `build.gradle.kts`, found by `settings.gradle.kts`; shared code for programs is in `java/studio`. `./gradlew build` compiles every program and runs the studio tests. Producer programs read the game servers' events with `studio.GameServer.events()`. A variant under `solutions/<level>/<variant>/` mirrors the level's layout, for example `final/shipper/src/main/java/shipper/Shipper.java`.
