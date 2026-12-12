# L10 Small-File Hell — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.
> Wrong predictions are fine. They are the ones you will remember.

## L10-1 Prediction

> The sink commits every 10 seconds for an hour, with one task and one partition. How many data files, manifests, and snapshots do you expect? And with a 5-minute interval?

## L10-1 Observation

> What did DuckDB's metadata functions show? Sketch freshness against files per hour for both intervals.

## L10-2 Prediction

> Your job rewrites a partition's files while the sink commits new ones into the same partition. What could go wrong, and what should Iceberg check before your commit wins?

## L10-3 Comparison

> Spark's rewrite_data_files against your job: time, memory, how it splits the work, how it handles conflicts. When does a team need Spark (or a managed service) for this?

## L10-4 Prediction

> Offline clients sync days of play at once. Where do their events land, and why does compacting only today's partition stop being enough?

## L10-4 Retrospective

> What did your job compact, how often, and what did it leave alone? How did you keep freshness and the file count together?

## L10-5 Quiz 1

> Copy-on-write versus merge-on-read deletes: what does each cost writers and readers?

## L10-5 Quiz 2

> What does Iceberg v3's deletion vector change about merge-on-read?

## L10-5 Quiz 3

> Why is expiring snapshots not enough to free the storage of files written by a failed commit?
