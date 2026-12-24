# L3 The Dashboard Lies — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.

## L3-1 Prediction

> The topic has 6 partitions. How will they be split across 1, 3, and 7 consumers in one group? What will the 7th consumer do?

## L3-1 Observation

> Paste the kafka-consumer-groups.sh output for each case and note what surprised you.

## L3-2 Prediction

> The starter handles one record at a time at about 1 ms each, and two instances run. The game servers send 3,000 events per second. What will the lag do? And what will the dashboard show for an event delivered twice?

## L3-3 Prediction

> An instance is killed with SIGKILL while it is in the middle of a poll. With autocommit on, which records are lost, which are read twice, and how long do its partitions sit unread?

## L3-3 Retrospective

> What did you change, and what did each change prevent? Which other options did you consider?

## L3-4 Prediction

> Operations grows game.events from 6 to 12 partitions while the consumers are behind. Which players move to a new partition, and what can their status show afterwards? When will your consumers start reading the new partitions?

## L3-4 Retrospective

> What did you change, and what did each change prevent? Which other options did you consider (more partitions from the start, a new topic)?

## L3-5 Prediction

> Which protocol will start reading the new partitions sooner, and why?

## L3-5 Comparison

> Write both plays' max_partition_stall_seconds and drain_seconds. Explain the difference, and when it matters in production.

## L3-6 Quiz 1

> Your consumer group lags behind. Will adding more consumer instances always help?

## L3-6 Quiz 2

> Should you alert on consumer lag in records or in time? Why?

## L3-6 Quiz 3

> Explain at-most-once, at-least-once, and exactly-once in terms of when offsets are committed.

## L3-7 Prediction

> One poll returns up to 500 records, a fraud check takes 20 ms, and max.poll.interval.ms is 6 s. What happens to an instance on its first full poll, and what does the next owner of its partitions do?

## L3-7 Retrospective

> What did you change, and why does the group still notice an instance whose call never returns? What would have happened with max.poll.interval.ms at 5 minutes?
