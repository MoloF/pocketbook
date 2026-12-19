# Runbooks

One page per alert of `infra/alerts/rules.yaml`, named after the alert. Each says what
the alert means, what to look at and what to do. The alert itself carries the link to its
page (`runbook_url`) and the UID of the Grafana dashboard to open first (`dashboard`).

On the kind stand (`make infra-up`):

- Grafana: <http://127.0.0.1:3000>, folder Pocketbook; a dashboard by its UID:
  `http://127.0.0.1:3000/d/<uid>`.
- Prometheus: <http://127.0.0.1:9090/alerts>. Alertmanager: <http://127.0.0.1:9093>.
- `kubectl` with the kubeconfig of the stand:
  `export KUBECONFIG=infra/envs/local/01-platform/kubeconfig`. The processes run in the
  namespace `pocketbook`, Kafka, PostgreSQL, PgBouncer, Redis and Keycloak in `data`.
- A watchdog writes its stack dumps into the temporary directory of the pod.

Two rules hold on every page: the ledger only appends, so money is never fixed by an
`UPDATE` or a `DELETE`; and a restart is a way to get a process back, never a fix:
note what the alert showed before you restart anything.
