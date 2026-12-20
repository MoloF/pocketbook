# ConnectionPoolWaiting

**Warning.** Dashboard: Service internals (`pocketbook-runtime`).

## What it means

Each acquire of a connection from a pool of PostgreSQL connections of a service waited
more than 0.25 ms on average over five minutes, and its callers waited a second or more in
all. A pool is starved when each of its callers waits, not when it is full: a pool whose
every loop holds its own connection is full and keeps no one waiting.

The rule divides `db_pool_acquire_wait_seconds_total`, the time acquires waited because
the pool had no idle connection, by `db_pool_acquires_total`, every acquire that got a
connection. The mean does not tighten with traffic as a total would: at 100 acquires a
second, 0.25 ms an acquire is 7.5 s of waiting in five minutes, at 1000 a second 75 s. The
second in all keeps a quiet pool from firing on the opening of a connection, which counts
as a wait: 50 ms over 60 acquires is 0.8 ms each and no starved pool.

## How to read it

- The panel "Mean wait of an acquire" is the measure the rule judges. Above 0.25 ms only
  for the five minutes after one spike is a single stall: callers waited at once, for
  example while PostgreSQL could not commit. Above it for long is a pool too small for
  its load or transactions held too long.
- "Waiting for a connection" is the wait in seconds a second. Beside the mean it tells a
  busy pool that waits a little on every acquire from a quiet one where one caller waited
  long.
- For reference on the kind stand at 100 bets a second: hiccups of the host came to 0.05
  ms an acquire, stalls of a second of PostgreSQL to 0.39 to 2.5 ms.

## What to check

- Which pool: the label `pool` (`requests`, `worker` or `settlement` of wallet-service,
  `settlement`, `player`).
- Its size against its demand: `db_pool_acquired_connections` against
  `db_pool_max_connections` and the rate of requests.
- PgBouncer behind it: the pool of the alias may wait for a server connection in turn.
- Slow queries or long transactions in PostgreSQL that hold connections, and its commits:
  a stall of the disk or of WAL makes every caller wait at once.

## What to do

- A transaction held too long is a finding for the code.
- A pool too small for the load: its size and the limits of PgBouncer and of the role
  change together (MEC-CONNECTION-LIMITS); raise none of them alone.
