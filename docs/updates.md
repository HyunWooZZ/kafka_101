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

git fetch origin && git merge origin/main       # if you opened the course repository itself (on any branch)
git fetch upstream && git merge upstream/main   # if you work in a fork (gh repo fork --remote sets upstream)

make build                                  # rebuild quest with the new levels and rules
```

The lab needs nothing: `quest check` starts any new lab piece the first time a quest needs it.

**Conflicts** happen where the course changed a line you changed too, usually a starter file you already solved or a question in `NOTES.md`:

- Your code: keep your version (`git checkout --ours <file>`), then read the update's notes below in case the starter's comments changed what the quest expects.
- `NOTES.md`: keep both. Your answers stay under their headings, and the new sections the update adds go where it put them. A missing heading only matters for the quest that needs it: `quest check` tells you which section is empty.

Then `git add` the files and `git commit`.

## Updates

### 2026-12-26: stop what you do not need, and tidier given code

- **`make stop c=<component>`** stops one optional lab component and frees its memory: `schema-registry`, `lakehouse`, `connect`, `flink`, `monitoring`, `dr`, or `zones`. `quest check` names the running ones a level does not need, and stops none itself. Run `make build` after merging.
- **Given code changed in three starters**: L6's `LiveOpsConsumer.java`, L7's `Upcaster.java`, and L8's `LiveOpsConsumer.java` and `Decoder.java`. The quests, SLOs, and scores are the same, so every pass still counts. L10's `TableMaintenance.java`, L11's `PurchaseService.java`, and L14's `detect.sql` got one more `TODO` question each, and so did L8's consumer.
- **If you have already changed one of these files**, commit your work before you merge. If Git reports a conflict, keep your version (`git checkout --ours <file>`): it still builds and is graded the same way.
- quest cleans up after itself in more places when a run fails. PostgreSQL limits the WAL a replication slot can keep, so it restarts once at the next `make up`; its data stays.

### 2026-12-25 (3): larger pictures

- **Click a picture on the site to enlarge it.** It opens in the full window with its numbered steps next to it. Esc or a click closes it.
- The pictures follow the site's light/dark button in every browser. In Safari they were always light.
- Only the site changes. Nothing to do; `make build` is not needed.

### 2026-12-25 (2): pictures of what is where

- **22 more pictures**, now 61: where keys, hot partitions, and replicas are, how a reader's schema meets the writer's, where a failed record goes, which files a snapshot keeps, where personal data is left, what an ACL and a quota cover, and more. They are in the guides and on the pages of the quests that need them.
- Only the guides and pages change. Nothing to do; `make build` is not needed.

### 2026-12-25: a page for every quest, and pictures for what happens in which order

- **Every quest has its own web page**, for example [L3-2](quests/L3-2.md), always in the same order: when you pass (in plain words), what to do in numbered steps, the details, and what to do when you are stuck. They are in the menu under each level.
- **`quest show` is the short version** in that order, on one screen, with a link to the page. The reading links and the prediction's question are on the page and in `quest show <id> --full`. Run `make build` after merging.
- **The guides have 39 pictures** of who does what in which order, and where it goes wrong: async sends and workers, commits and crashes, races, rebalances, zombies, open transactions, watermarks, checkpoints, and more. The pages show the ones their quest needs.
- Nothing else changes: quests, traffic, targets, points, hints, and starters are the same, so every pass you have still counts.

### 2026-12-25: fixes to the new quests

The reference answers and hints of the quests added yesterday were checked the same way as the others. Quests, SLOs, and scores stay the same. If you already did one of these, compare:

- **L11-6: do not use a publication with a column list on `accounts`**, as a hint and the guide suggested. The table has `REPLICA IDENTITY FULL`, and PostgreSQL then refuses the backend's updates and deletes.
- **L11-6, L11-7:** `accounts-source.yaml` has a replication slot of its own, so it needs a heartbeat too, as in L11-4. And the salt shows up in Kafka Connect's log, unlike the password.
- **L8-5:** the broker writes dead letters for share groups only. With `-dlq none`, a record that runs out of tries in your retry loop must not be written to a topic called `none`: keep it in the retry topic. Log why you reject a record, because the broker does not know.
- **L15-4:** if a rule keeps quiet while the metrics are old, add one that pages when they stay old.

### 2026-12-24 (3): personal data, rebalance storms, and dead letters from the broker

- **L11-6 Nobody needs the phone number** (🔵, 40 points) and **L11-7 The column nobody announced** (💀, 50 points) are new, after the L11-5 quiz: masking personal data while CDC reads it. New files: `connect/accounts-source.yaml` and `connect/accounts-changelog.yaml`.
- **L2-5 The busiest partition** (🔵, 20 points) is new, after the L2-4 quiz: choosing a key when one player makes most of the traffic. New program: `levels/L2-event-night/tournament/`.
- **L3-7 The report that never finishes** (🔵, 40 points) is new, after the L3-6 quiz, with its own program in `levels/L3-the-dashboard-lies/report/`. Your dashboard consumer is not touched.
- **L8-5 Let the broker keep the dead letters** (🔵, 30 points) is new, after the L8-4 quiz. It runs your L8-3 consumer with `-dlq none`, so you add that case to your own code. New files: `levels/L8-poison-pill/broker-dlq/`.
- `NOTES.md` of L2, L3, L8, and L11 gain sections at the end.
- **L15's metrics come from Strimzi's Extra Metrics**, which replaces the Kafka Exporter. Metric names are the same, so your rules keep working; the lab switches the next time it starts the monitoring. A broker that hangs is now noticed in about 20 to 30 seconds, so `broker_down` in L15-2, L15-4, and L20-4 is back to 50 seconds.
- Run `make build` after merging.

### 2026-12-24 (2): hints out of sight, fairer L15 and L17

- **Hints and reviews moved from `level.yaml` to `spoilers/`**, which VS Code hides, so opening a level file no longer spoils it. `quest hint` works as before, with the hints you already opened. `quest show` prints a quest's review again once you have passed it. Run `make build` after merging.
- **L15-2, L15-4, and L20-4: a broker now stays down for 80 seconds** instead of 50. The alert needs 40 to 52 seconds, so a right answer sometimes failed. L20-4's later incidents moved back by 30 seconds.
- **L17 no longer hangs or fails a right answer.** Cruise Control could start in a rhythm that never gave it a usable load window, so no proposal ever came; its windows are 30 seconds now. If you have already started Cruise Control, run `make down` and `make up` once to get the new setting. And when its plan leaves a few replicas on broker 4 in L17-4, quest runs your rebalance once more.
- **`quest check` says so when your program did not finish cleanly**, also in quests without steps, and `quest show` lists the other files a run uses.

### 2026-12-24: safer reference answers

The reference solutions and the hints behind them were checked against the current docs. Nothing you passed changes, and scores stay. If you keep using your code (the raid runs your L5, L8, L14, and L15), these are worth a look:

- **L5, L7:** a `commitTransaction` that times out must be called again, not aborted.
- **L6, L8:** a registry that answers 503 or times out shows up as a `RetriableException`, or as a `RestClientException` among the causes, not only as an `IOException`. L8's `Decoder.java` (given code) handles both now.
- **L8-3:** a record you `RELEASE` comes back at once and is dropped after five deliveries. Park records that must wait in the retry topic.
- **L10:** `rewriteManifests()` needs `clusterBy`, and expiry must keep the sink's newest snapshot, which holds its offsets.
- **L15:** the given `BrokerDown` rule could miss a broker that hangs. Copy the new expression into your `rules.yaml`.

### 2026-12-24: one screen to work from

- **`quest show` is now all you need while you work on a quest.** It prints the traffic, the guide section to read first (as a link), the prediction question, the steps with their SLOs, and the file and line of each `TODO`. Without an ID it shows the quest you are on. The SLA and why each SLO has its target moved to `quest show <id> --full`. Run `make build` after merging.
- **`quest check` says what to look at next** when a quest does not pass: the step that is not done and where its code is. Boss fights only name the SLOs you missed and why they matter.
- **L5-2, L10-2, and L16-2 have steps** too, like L3-2 and L3-4.
- **Guides are shorter**: they keep the ideas and the commands. What a quest asks for is only in `quest show`.
- **More hints offer several designs** (L2-2, L5-2, L6-3, L7-2, L8-2, L10-2, L14-4, L15-2, L15-4). Their number is the same.
- **Only comments changed in the starters.** Traffic, SLOs, and points are the same, so every pass you have still counts. If a merge conflicts in a file you already solved, keep your version (`git checkout --ours <file>`); where your file has none of the new `TODO` marks, `quest show` prints the file without a line.

### 2026-12-22: L3 in smaller steps, with more ideas

- **L3-2 and L3-4 are split into steps a and b**, each with the SLO to watch (`quest show L3-2`). The quests, their IDs, the traffic, and the grading are the same, so a pass you have still counts.
- **The hints of L3-2, L3-3, and L3-4 offer several designs** instead of one. Their number is the same; hints you already opened show their new text in `quest show`.
- **Only comments changed in the starter** `DashboardConsumer.java`: the `TODO`s now say which part of the code they are about. If the merge conflicts there, keep your version (`git checkout --ours <file>`).

### 2026-12-20: levels in number order

- **`quest status` lists levels in number order** (L2 before L10; it listed L10-L19 right after L1). Run `make build` after merging; nothing else changes.

### 2026-12-18 (2): Kafka 4.4, active-active, failback

- **The lab runs Kafka 4.4.0 on Strimzi 1.4.0** (was 4.3.2 on 1.3.1). After merging, run `make down` and `make up` once: the operator and the brokers move to the new versions, and `quest` expects them. Your record and code are not affected; the Java programs rebuild with `kafka-clients` 4.4.0 the next time `quest check` builds them.
- **L19-6 Both regions live** (💀, 50 points) and **L19-7 Coming home** (🗺️, 20 points) are new, after the L19-5 quiz. New file: `levels/L19-the-region-is-gone/active-active.yaml`. `NOTES.md` of L19 gains three sections at the end.
- **L17 is faster**: Cruise Control samples every 15 seconds, so proposals come within a minute.

### 2026-12-18: zones, contract hints, weighted hint costs

- **L4-5 Read in your own zone** (🔵, 30 points) and **L4-6 Zones, racks, and the bill** (🗺️, 10 points) are new, after the L4-4 quiz. L4-5 runs on a new three-zone cluster that `quest check L4-5` (or `make zones`) starts next to the studio's; it needs about 2 GB more memory, which the 4-core Codespace has. New files: `levels/L4-the-payment-topic/zones/`. `NOTES.md` of L4 gains two sections at the end.
- **A last hint on every Java quest of L2-L11**: the "done when" checklist plus the Java the task needs. If you had opened every hint of such a quest, `quest hint` has one more to give.
- **Hint costs are weighted.** Hints share the points between the full score and a quarter of it, the first one cheapest (weights from 0.7 to 1.3), so opening every hint leaves a quarter. `quest hint` shows what the next hint costs.
