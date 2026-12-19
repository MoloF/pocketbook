# WatchdogStall

**Critical.** Dashboard: Service internals (`pocketbook-runtime`).

## What it means

A watchdog saw work that did not end in its time: a loop of a Go service (the label
`loop`), or the event loop of the server of the site. A hang is a critical defect even
when the process later goes on.

## What to check

- The warn line of the watchdog names the loop and its timeout; the stack dump is in the
  temporary directory of the pod: `kubectl exec -n pocketbook <pod> -- ls /tmp`, then
  `kubectl cp` it out. A Go dump holds every goroutine; the site's, the stack of
  JavaScript.
- What the loop waited on: a query, a call to Kafka or Redis, a lock.

## What to do

- Keep the dump and the logs before any restart; the fix is in the code, with a test that
  reproduces the stall.
