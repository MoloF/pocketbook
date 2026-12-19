# ConnectionPoolWaiting

**Warning.** Dashboard: Service internals (`pocketbook-runtime`).

## What it means

The callers of a pool of PostgreSQL connections of a service waited more than a second in
all over five minutes. A pool is starved when its callers wait, not when it is full: a
pool whose every loop holds its own connection is full and keeps no one waiting.

## What to check

- Which pool: the label `pool` (`requests`, `worker` or `settlement` of wallet-service,
  `settlement`, `player`).
- Its size against its demand: `db_pool_acquired_connections` against
  `db_pool_max_connections` and the rate of requests.
- PgBouncer behind it: the pool of the alias may wait for a server connection in turn.
- Slow queries or long transactions in PostgreSQL that hold connections.

## What to do

- A transaction held too long is a finding for the code.
- A pool too small for the load: its size and the limits of PgBouncer and of the role
  change together (MEC-CONNECTION-LIMITS); raise none of them alone.
