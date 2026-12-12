# L13 Guard the State — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.
> Wrong predictions are fine. They are the ones you will remember.

## L13-1 Prediction

> You stop the job with a savepoint, send more events, and start it again from the savepoint. Do the counts continue, restart from zero, or double?

## L13-1 Observation

> Paste the savepoint path and the counts for one player before and after. Where did Flink keep the state?

## L13-2 Prediction

> The starter job runs without errors. What will the table look like after the run, and why?

## L13-3 Comparison

> Parallelism 1, 2, and 6 with a 6-partition topic: which subtasks are busy, idle, or backpressured? How long do checkpoints take?

## L13-4 Prediction

> The TaskManager dies twice. Which events are processed twice, and what does the table show afterwards?

## L13-4 Retrospective

> Which checkpoint interval did you choose, and why? What would change for a table that is read every minute, or once a day?

## L13-5 Quiz 1

> Checkpoint versus savepoint: who takes it, who owns it, what is it for?

## L13-5 Quiz 2

> How does Flink's Kafka sink give exactly-once, and what does it cost the consumers?

## L13-5 Quiz 3

> You change the SQL of a running job. Why might its savepoint not restore, and what do you do then?
