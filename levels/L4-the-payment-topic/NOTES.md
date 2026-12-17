# L4 The Payment Topic — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.

## L4-1 Prediction

> A topic with replication factor 3 has one partition. How many copies of its log files exist, and on which brokers? Which of them do producers write to?

## L4-1 Observation

> Paste the controller quorum status, a partition's leader and ISR, and a few lines of a dumped segment. What surprised you?

## L4-2 Prediction

> After the first check creates payments, describe it. What is wrong with it for payment data, and which of those things can a config change fix?

## L4-3 Prediction

> Brokers 0 and 1 freeze. Then 0 and 1 come back as 2 freezes. With the previous owner's settings, what happens to payments acknowledged while only broker 2 was answering? With yours?

## L4-3 Retrospective

> Walk through the timeline with your settings: when were writes refused, when was a partition offline, and why was nothing lost?

## L4-4 Quiz 1

> With replication factor 3 and min.insync.replicas=2, what happens to writes and reads when one broker is down? When two are?

## L4-4 Quiz 2

> What is the high watermark, and why can consumers not read past it?

## L4-4 Quiz 3

> What does unclean leader election trade, and when would you turn it on?

## L4-5 Prediction

> The dashboard in zone-a reads all six partitions. Without any change, what share of the bytes it reads comes from another zone? After your change, which replica serves each partition, and what still crosses zones?

## L4-6 Exploration

> The studio grows to six brokers, two per zone. What does broker.rack change about where a new topic's replicas go, and what happens to RF 3 topics when a whole zone fails? Why three controllers in three zones rather than two zones?
