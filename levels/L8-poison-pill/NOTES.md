# L8 Poison Pill — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.
> Wrong predictions are fine. They are the ones you will remember.

## L8-1 Prediction

> The starter consumer exits when it cannot apply a record. There are three instances. What happens after the first poison record, and after a minute?

## L8-1 Observation

> What did you see in the output and in the SLIs? Why did restarting (or rebalancing) not help?

## L8-2 Prediction

> List every way a record can fail in this consumer. For each: will trying again later help? Where should the record go?

## L8-2 Retrospective

> Where does each kind of failure go now, and what makes sure a crash in the middle loses nothing? What did you give up by retrying out of order?

## L8-3 Prediction

> With 12 instances on 6 partitions, which of the two groups finishes first, and by how much? What will the share group do to the order of a player's events?

## L8-3 Comparison

> Paste the side-by-side table. When would you choose a share group, and when a consumer group?

## L8-4 Quiz 1

> When must you not use a share group?

## L8-4 Quiz 2

> Retry in place or through a retry topic: what does each cost?

## L8-4 Quiz 3

> What does a dead-letter topic need around it so that it is not just a slow way to lose data?

## L8-5 Prediction

> Your consumer rejects a poison record and writes nothing itself. Which settings decide whether the record is kept, and what happens to it if one of them is missing?

## L8-5 Comparison

> Look at one dead letter the broker wrote and one your code wrote in L8-3. What does each tell the person who has to repair it?
