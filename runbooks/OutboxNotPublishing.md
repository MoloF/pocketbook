# OutboxNotPublishing

**Critical.** Dashboard: Event pipeline (`pocketbook-events`).

## What it means

The oldest event of the outbox of a service has waited more than 30 seconds for two
minutes: its relay does not publish. Bets are still accepted and their money held, but
nothing downstream hears of them: settlement, realtime-service and the projections wait.
Nothing is lost: the events stay in the table.

## What to check

- Kafka: the broker pod in `data` ready, alert ServiceDown of the processes that use it.
- The relay: `kubectl logs -n pocketbook deploy/<service> | grep -i outbox` for errors of
  the send; a stall of the loop `outbox-relay` (alert WatchdogStall).
- The lease of the relay: only the holder of the row of the lease publishes. A holder that
  is gone gives up the lease when it expires.
- `outbox_pending_rows` on the dashboard: how much waits.

## What to do

- Bring Kafka or the relay back. The relay publishes the backlog in order, and the outbox
  empties on its own: watch the age fall to zero.
- Do not delete or mark rows by hand: a row marked published is an event no one gets.
