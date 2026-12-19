# LineProjectionLagging

**Warning.** Dashboard: Line, realtime and site (`pocketbook-line`).

## What it means

The copy of the line in wallet-service has been more than 10 seconds behind `line.odds`
for a minute. wallet-service accepts bets against that copy: it refuses with
`ODDS_CHANGED` bets whose odds are current, or accepts odds that have changed in the
meantime.

## What to check

- line-service: is it writing `line.odds` (`feed_published_total` of the feed,
  `line_selections`)? An empty topic reads as a lag of zero, not as behind.
- wallet-service: the reader of the copy, its CPU against its limit, the lag of
  realtime-service's copy beside it on the dashboard (the same topic).
- Kafka: the broker pod ready.

## What to do

- Bring back what is slow or down; the copy catches up on its own.
- A copy that falls behind under load only: the stand is at its limit.
