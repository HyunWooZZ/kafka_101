# L18 The Bottomless Log — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.
> Wrong predictions are fine. They are the ones you will remember.

## L18-1 Prediction

> What files does a partition directory hold, and which of them could be moved to object storage?

## L18-1 Observation

> Paste the segment listing and the bucket listing. What did you find in the bucket for one segment?

## L18-2 Prediction

> With the starter topic, how much of game.events stays on the brokers? And if you only lower retention.ms?

## L18-3 Comparison

> Tiered storage, diskless topics, or neither: which for game.events, payments, and a 2-year audit log?

## L18-4 Prediction

> A broker crashes while it copies segments. What happens to a segment it had copied but not yet recorded?

## L18-4 Retrospective

> What would you set in production (segment size, local retention), and what would you monitor?

## L18-5 Quiz 1

> Which data does tiered storage never move, and why?

## L18-5 Quiz 2

> What does a consumer replaying from the beginning notice?

## L18-5 Quiz 3

> Name a topic you would not tier, and why.
