# L6 Signing the Contract — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.
> Wrong predictions are fine. They are the ones you will remember.

## L6-1 Prediction

> A login event is about 200 bytes as JSON. How many bytes do you expect it to take in Avro, and what will the first 5 bytes be?

## L6-1 Observation

> Paste the first bytes of a record (hexdump) and label them. How did the Avro and JSON sizes compare, and what would Protobuf or JSON Schema put in the bytes instead?

## L6-2 Prediction

> The shipper still sends the game server's JSON. What will the referee say about it, and why does "it arrived" no longer count?

## L6-3 Prediction

> Schema Registry crashes, then the game servers start writing v2. Which of your instances notice, when, and what do they do with the records they cannot read yet?

## L6-3 Retrospective

> What did you cache, what did you wait for, and why is skipping not an option? Where did "unknown" come from for v1 events?

## L6-4 Quiz 1

> Under BACKWARD, FORWARD, and FULL compatibility, who deploys first: consumers or producers? Why?

## L6-4 Quiz 2

> Why do the TRANSITIVE modes exist? Give an example where checking only the latest version is not enough.

## L6-4 Quiz 3

> When would you pick Avro, Protobuf, or JSON Schema?
