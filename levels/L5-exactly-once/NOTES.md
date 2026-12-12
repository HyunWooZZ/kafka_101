# L5 Exactly Once — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.

## L5-1 Prediction

> A transaction has written records but not committed yet. What does a read_uncommitted consumer see? A read_committed one?

## L5-1 Observation

> Paste the open transactions you saw and what each isolation level showed. What surprised you?

## L5-2 Prediction

> With the starter code, an instance is killed and restarted. Which purchases end up in game.purchases twice, and why?

## L5-3 Prediction

> An instance freezes for 15 seconds, its partitions move, and then it wakes up. Without fencing, what would its pending writes do?

## L5-3 Retrospective

> What did you change, and how does the broker know the woken-up instance is a zombie? Which other options did you consider?

## L5-4 Quiz 1

> "Kafka supports exactly-once." Exactly-once from where to where? What does it not cover?

## L5-4 Quiz 2

> What does a transactional producer add on top of an idempotent one?

## L5-4 Quiz 3

> What do transactions cost, and how would you reduce that cost?
