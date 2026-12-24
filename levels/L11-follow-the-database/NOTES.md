# L11 Follow the Database — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.
> Wrong predictions are fine. They are the ones you will remember.

## L11-1 Prediction

> Debezium starts on a table that already has 2000 rows. What will the first records in the topic be, and what happens to the rows changed while the snapshot runs?

## L11-1 Observation

> Paste one snapshot record, one update, and the two records a delete produced. What is the second one for?

## L11-2 Prediction

> The starter sink writes Debezium's events as they are. What will the table's columns be, and why can nobody compute "latest row per player" from it?

## L11-3 Prediction

> The starter sends the event to Kafka, then saves the order and charges the player. What ends up in game.purchases when a payment is declined? And if the service crashes right after send?

## L11-4 Prediction

> The connector is paused for 15 seconds during a burst, then the database writes 64 MB to a table the connector does not read. What happens to the replication slot, and to the database's disk?

## L11-4 Retrospective

> What made the slot move forward again? What would you monitor and alert on in production, and when would you set max_slot_wal_keep_size?

## L11-5 Quiz 1

> Why not just poll the table with `updated_at`? What do you lose?

## L11-5 Quiz 2

> A changelog table versus upserts into Iceberg: what does each cost writers and readers?

## L11-5 Quiz 3

> What does max_slot_wal_keep_size protect, and what does it cost you when it triggers?

## L11-6 Prediction

> The table shows empty emails and phone numbers, and the privacy review signed it off. Name every place between the database and the table that still holds a copy of a player's phone number, and who can read it.

## L11-7 Prediction

> Halfway through, the backend team adds a column to accounts and tells nobody. What does your source connector do with it, and where does it end up?

## L11-7 Retrospective

> Which list did you choose, what does it cost you when analytics asks for a new column, and how would you delete what had already leaked: from the topic, and from the Iceberg table and its old snapshots?
