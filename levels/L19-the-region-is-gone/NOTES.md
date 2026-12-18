# L19 The Region Is Gone — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.
> Wrong predictions are fine. They are the ones you will remember.

## L19-1 Prediction

> Which topics will MirrorMaker 2 create on the DR cluster, and what will they be called?

## L19-1 Observation

> Paste both topic lists. What are the extra topics for?

## L19-2 Prediction

> live-ops starts on the DR cluster with the starter's mirror. What happens?

## L19-3 Comparison

> MirrorMaker 2, cluster linking, a stretched cluster, or active-active for the studio: which, and why?

## L19-4 Prediction

> Without offset sync, where does live-ops start on the DR cluster, and how many events does it process twice?

## L19-4 Retrospective

> Write the failover runbook for the on-call engineer, step by step.

## L19-5 Quiz 1

> What are RPO and RTO, and what bounds each in this setup?

## L19-5 Quiz 2

> Why can a consumer not reuse its committed offsets on another cluster as they are?

## L19-5 Quiz 3

> How do you fail back once the region returns?

## L19-6 Prediction

> With the starter (identity naming both ways), what happens to an event the studio's game servers write? How many copies does each region hold after a minute?

## L19-6 Retrospective

> Which topics does each region's live-ops read now, and what happened while the studio's region was gone and when it came back?

## L19-7 Runbook

> The studio's region is back after a one-way failover (L19-4). Write the failback runbook step by step, and say what goes wrong if you mirror DR back with identity naming.
