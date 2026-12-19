# BetErrorBudgetBurn

**Critical.** Dashboard: Bet path (`pocketbook-bets`).

## What it means

`POST /bets` of BFF answers 5xx to more than 1.44% of the bets, over the last hour and over
the last five minutes: 14.4 times the rate the objective allows (99.9% without a 5xx over
30 days). At this rate the budget of the month is gone in about two days.

## What to check

- Which status: the panel of answers by status. 503 with `bff_requests_overloaded_total`
  growing is the limit of requests in flight; 503 or 504 from the call to wallet-service
  is wallet-service down or slow (alerts ServiceDown, SlowBetPlacement).
- The error lines of BFF carry the method and code of the failed call:
  `kubectl logs -n pocketbook deploy/bff | grep '"level":"ERROR"'`, and their `trace_id`
  leads to the trace in Tempo.
- wallet-service: pods, pools (ConnectionPoolWaiting), PostgreSQL.

## What to do

- Bring back what is down. A client that got a 5xx sends the bet again with the same key
  and gets one bet: nothing to repair by hand.
- Load above the limit of the stand: lower it; the limit is measured by the load runs.
