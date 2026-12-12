# L17 Scaling Out — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.
> Wrong predictions are fine. They are the ones you will remember.

## L17-1 Prediction

> A fourth broker joins a cluster with existing topics. What does it hold an hour later, if nobody does anything?

## L17-1 Observation

> Paste a topic's replica assignment and a dry-run proposal. How many replicas would move, and how much data?

## L17-2 Prediction

> What will the starter's rebalance (only the leader distribution goal) change?

## L17-3 Comparison

> Which broker settings did you change without a restart, and which need one?

## L17-4 Prediction

> quest scales the broker pool down to three right after your rebalance. What does Strimzi do with a broker that still holds replicas?

## L17-4 Retrospective

> How would you scale a production cluster in? What would you watch while replicas move?

## L17-5 Quiz 1

> Why does a new broker stay empty, and why is adding partitions not the fix?

## L17-5 Quiz 2

> What happens when a reassignment is not throttled, and when it is throttled too much?

## L17-5 Quiz 3

> What is preferred leader election, and when do you need it?
