# GoroutinesGrowing

**Warning.** Dashboard: Service internals (`pocketbook-runtime`).

## What it means

The goroutines of a Go service have grown by more than one a minute over the last half
hour, counted as the soak counts them: less the requests in flight of BFF and the two
goroutines of each connection of realtime-service. A goroutine that never ends holds its
memory and whatever it waits on.

## What to check

- The curve on the dashboard, and the connections and requests of the service beside it.
- A goroutine dump: the watchdog writes one when a loop stalls; otherwise the stack of
  every goroutine shows what the new ones wait on.

## What to do

- The fix is in the code: a goroutine that is not stopped with its context or its
  connection. A test with goleak reproduces it.
