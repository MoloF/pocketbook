# LedgerInvariantViolated

**Critical.** Dashboard: Money (`pocketbook-money`).

## What it means

The last full pass of the reconciliation of wallet-service found entries that break an
invariant of the ledger: an operation whose entries do not sum to zero, a balance that
differs from the sum of its entries, or an operation in more than one currency. Money is
wrong somewhere, or the code that writes it is.

## What to check

- The error line of the pass names the three counts:
  `kubectl logs -n pocketbook deploy/wallet | grep 'ledger invariants are broken'`.
- When it started: the panel of violations on the dashboard, against the deployments and
  the failure scenarios run at that time.
- The rows, with the read-only account of the stand, against the queries of
  `internal/wallet/ledger` that the reconciliation runs.

## What to do

- Do not restart wallet-service and do not edit rows: the next pass would find the same,
  and the evidence would be gone.
- Find the operation and the code path that wrote it; the fix is a code change and a
  compensating operation, both reviewed.
- The alert ends when a pass finds nothing.
