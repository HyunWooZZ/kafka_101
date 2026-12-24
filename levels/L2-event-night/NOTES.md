# L2 Event Night — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.
> Wrong predictions are fine. They are the ones you will remember.

## L2-1 Prediction

> If you raise linger.ms from 0 to 50, what happens to throughput and to average latency? And if you turn on compression?

## L2-1 Observation

> Paste your measurement table and note where it differs from your prediction.

## L2-2 Prediction

> If you run the code as it is, how many of the 50,000 events will end up in Kafka? Why?

## L2-3 Prediction

> If the leader broker suddenly dies in the middle of the run, what happens with the previous owner's settings? Predict loss, duplicates, and latency separately.

## L2-3 Retrospective

> What did you change, and what did each setting prevent? Which other options did you reject, and why?

## L2-4 Quiz 1

> With acks=all, can data never be lost?

## L2-4 Quiz 2

> Which duplicates does the idempotent producer prevent, and which does it not?

## L2-4 Quiz 3

> Why do throughput and latency pull against each other? What decides the balance?

## L2-5 Prediction

> Three players make 80% of the events, and the key is the player ID. How big is the busiest partition's share with 12 partitions, and what does it become with 24?
