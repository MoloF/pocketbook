# LedgerReconcileStale

**Critical.** Dashboard: Money (`pocketbook-money`).

## What it means

No pass of the reconciliation of the ledger has ended for three minutes, three passes of
the default `WALLET_RECONCILE_INTERVAL`; the rule counts the minutes, whatever the interval. While it does not run, `ledger_invariant_violations`
keeps its last value, so a zero there proves nothing.

## What to check

- The error lines of the failed passes: `kubectl logs -n pocketbook deploy/wallet | grep 'ledger check'`
  says whether a pass failed or ran out of its time (`WALLET_RECONCILE_TIMEOUT`).
- Whether its pool waits: alert ConnectionPoolWaiting, pool `worker`.
- PostgreSQL and PgBouncer in `data`: pods ready, connections on the dashboard Service
  internals.
- A stall of the loop `ledger-reconcile` (alert WatchdogStall) and its stack dump.

## What to do

- A database that is down or full: bring it back; the next pass runs on its own.
- A pass that outgrew its timeout: the ledger has grown past what a pass reads in time,
  which is a finding for the code, not a timeout to raise.
