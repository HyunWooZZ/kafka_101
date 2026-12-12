# L7 Contract Breach — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.
> Wrong predictions are fine. They are the ones you will remember.

## L7-1 Prediction

> Look at the seven proposals in levels/L7-contract-breach/proposals/. Which ones would the registry's default (BACKWARD) accept? Which of those would break a reader, and which reader?

## L7-1 Retrospective

> Which compatibility did you choose, and which proposal ruled out each of the others?

## L7-2 Prediction

> Your check asks the registry about a proposed schema. Name three ways the answer can be something other than "yes" or "no", and what CI should do with each.

## L7-3 Prediction

> v3 removes amount and adds price. Why can it not go into game.events, even with a migration plan? What happens to finance's dashboard on the day it switches to game.events.v3?

## L7-3 ADR

> Write an architecture decision record: Context (what forces the change), Decision (new topic + upcaster, and how readers move), Alternatives you rejected and why, Consequences (what it costs, and when game.events can be retired).

## L7-4 Quiz 1

> How do you rename a field without breaking readers?

## L7-4 Quiz 2

> Why do many teams turn off auto.register.schemas in production?

## L7-4 Quiz 3

> Give a change that passes every compatibility mode and still breaks finance. What catches it?
