# ConsumerLagGrowing

**Warning.** Dashboard: Event pipeline (`pocketbook-events`).

## What it means

A consumer group has fallen further behind its topics at every evaluation for five
minutes: it reads slower than the topic is written, or it is stuck on a message.

## What to check

- One partition or all: the lag by partition. One partition stuck behind a message that
  fails again and again is a temporary error retried in place (its later messages wait).
- The error lines of the consumer: `kubectl logs -n pocketbook deploy/<service>`.
- A stall of the loop `kafka-consumer` (WatchdogStall), its pool (ConnectionPoolWaiting),
  its CPU against its limit.

## What to do

- A message retried forever: fix what fails; a message that can never succeed belongs in
  the dead-letter topic, which is a change of the code.
- Load above what the group processes: the stand is at its limit.
