# ServiceDown

**Critical** for a service of the core: BFF, wallet-service, settlement-service,
line-service, player-service, feed-simulator. **Warning** for realtime-service and the
server of the site. Dashboard: Service internals (`pocketbook-runtime`).

## What it means

For a minute Prometheus has either got no answer from the process (`up` is 0) or found no
pod of it to ask: a deleted pod takes its target away, and a service at zero replicas has
none. What clients see depends on the service: no bets without BFF or wallet-service
(503 or 504), no live odds without realtime-service, the site rendering from its catalog
and then answering 503 without BFF.

## What to check

- The pods: `kubectl get pods -n pocketbook -l app.kubernetes.io/name=<job>`, their events
  and the logs of the last run: `kubectl logs -n pocketbook <pod> --previous`.
- A restart or a kill for memory: alert ContainerRestarted.
- The Deployment's replicas: a service scaled to zero on purpose, as the failure
  scenarios do.
- What the service needs: PostgreSQL, PgBouncer, Kafka, Redis, Keycloak in `data`.

## What to do

- Bring the service back: `kubectl rollout restart` after you kept its logs, or
  `make infra-up`, which puts every release back as Terraform has it.
- Then check what it left: the outboxes empty, no dead letters.
