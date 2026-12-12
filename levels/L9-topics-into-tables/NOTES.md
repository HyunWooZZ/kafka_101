# L9 Topics into Tables — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.
> Wrong predictions are fine. They are the ones you will remember.

## L9-1 Prediction

> You insert two rows into an empty Iceberg table, then two more. How many metadata.json files, manifest lists, manifests, and data files do you expect in RustFS? What will a third insert add?

## L9-1 Observation

> Follow the chain in RustFS's console: metadata.json → manifest list → manifest → data file. What does each level record, and why does nothing get rewritten in place?

## L9-2 Prediction

> The starter sink reads game.events with the JsonConverter. What will happen to the first record, and what will quest report?

## L9-3 Prediction

> The Connect worker is killed while the sink has written files but not committed them, and v3 events (price instead of amount) start arriving. What could go wrong with the table, row by row and column by column?

## L9-3 Retrospective

> Why did no event get lost or duplicated when the worker died? What did you change so v3 events could land, and why did a column that v3 no longer has get in the way?

## L9-4 Quiz 1

> How can a sink commit offsets and data atomically when the destination is not Kafka?

## L9-4 Quiz 2

> Two writers commit to the same Iceberg table at once. What does optimistic concurrency do, and when does a retry fail for good?

## L9-4 Quiz 3

> Hidden partitioning: what does `day(event_time)` save the people who query the table, compared with a `dt` column that writers fill in?
