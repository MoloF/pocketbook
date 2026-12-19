# SlowBetPlacement

**Warning.** Dashboard: Bet path (`pocketbook-bets`).

## What it means

The 99th percentile of `POST /bets` in BFF has been above 200 ms for ten minutes. The
histogram has buckets at 0.1 and 0.25 s, and the percentile between them is interpolated:
the alert fires once 1% of the bets take longer than 0.25 s, or about 3% longer than 0.1 s.

## What to check

- Where the time goes: a slow trace of a bet in Tempo (the Collector keeps every trace
  slower than its threshold) shows BFF, the call, the transaction of wallet-service.
- wallet-service: CPU against its limit, pools (ConnectionPoolWaiting), the waits of
  PgBouncer, PostgreSQL on the dashboard Service internals.
- The rate of bets against the limit the load runs found.

## What to do

- A pool that waits or a CPU at its limit: that is the bottleneck; more replicas of
  wallet-service (`wallet_replicas`) only help while PostgreSQL has room.
- Load above the limit: lower it.
