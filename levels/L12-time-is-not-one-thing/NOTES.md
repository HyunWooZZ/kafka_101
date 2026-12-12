# L12 Time Is Not One Thing — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.
> Wrong predictions are fine. They are the ones you will remember.

## L12-1 Prediction

> For a live event stream, how far apart will event_time and PROCTIME() be? Where will the watermark be, compared with the newest event_time?

## L12-1 Observation

> Paste a few rows of event_time, PROCTIME(), and CURRENT_WATERMARK(event_time). Which ones are out of order?

## L12-2 Prediction

> The starter windows by PROCTIME(). With 20% of events arriving up to 3 s late, which windows will be wrong, and by how much?

## L12-3 Comparison

> Kafka Streams versus your Flink job: state, lateness, when results come out, what you run and operate.

## L12-4 Prediction

> Events now arrive up to 30 s late. What happens to your L12-2 job: wrong counts, late counts, or both? What would a 35 s watermark do?

## L12-4 Retrospective

> How does your job keep windows both right and fast? What does it cost (records, state), and how would the dashboard read the topic?

## L12-5 Quiz 1

> One partition of game.events stops receiving events. What happens to the windows, and how do you fix it?

## L12-5 Quiz 2

> Which sinks can take an updating result, and which only append-only ones?

## L12-5 Quiz 3

> A phone's clock is six hours ahead. What does one of its events do to an event-time job?
