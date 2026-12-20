---
class: decision
id: ADR-100027
rev: 2
title: "Three Terraform layers; kind reuses the compose files"
status: accepted
date: "2026-12-19"
scope: [platform]
canon: MEC-INFRA
---

# ADR-100027. Three Terraform layers; kind reuses the compose files

## Context

Stage 13 (RM-0011) raises the full stand in kind through Terraform. Two things shape it. First, Terraform checks the manifest of a custom resource at plan time, and its CRD appears only once the operator is installed. A provider, by contrast, may take its settings from a resource of the same apply: the first layer configures kubernetes and helm from the cluster it creates. Second, the compose stand already holds the files the project trusts: `pgbouncer.ini` and `pg_hba.conf` with every alias bound to its own user (ADR-100011), `redis.conf` and `users.acl` with the limits and users of MEC-INFRA-REDIS, the realm with placeholders instead of secrets, and the `nginx.conf` of the proxy, one origin per brand (DEC-100162). Tests of `pkg/standtest` and the CI job `stand` check them. The module table of MEC-INFRA named other tools for the same pieces: a CloudNativePG pooler, a Helm chart of Redis, the keycloak provider, a public Ingress and Vault. The owner chose in DEC-100156 and DEC-100207.

## Decision

**Three layers, applied in order by `make infra-up`.** `01-platform`: the cluster, the namespaces, the operators and their CRDs. `02-data`: Kafka, PostgreSQL, PgBouncer, Redis, Keycloak and the observability stack. Then `make migrate` straight into PostgreSQL, past PgBouncer, as on compose. `03-workloads`: topics, Kafka users, secrets, the services, the site, the proxy, dashboards and alerts. A second `make infra-up` changes nothing. `make infra-down` deletes the cluster with kind first and then clears the state of each layer, in reverse order: taken down resource by resource, the stand hung, because Helm removes the operator of Prometheus together with the Prometheus whose finalizer only that operator lifts.

**kind runs the compose files, not a second description of them** (DEC-100156). PgBouncer is a Deployment of the image of DEC-100108 with `pgbouncer.ini`, `pg_hba.conf` and `start.sh` from a ConfigMap; the host `postgres` in them is a Service in front of the CloudNativePG instance. Redis is a Deployment with `redis.conf`, `users.acl` and `start.sh`. Keycloak is `start-dev --import-realm` with the same realm. The proxy is the same nginx with the same `nginx.conf` (DEC-100207); only the upstreams differ, so they move to `upstreams.conf`: `host.docker.internal` on compose, the Services in kind. The back-office build is baked into the proxy's image; the site has its own image.

**Entry: NodePort on 127.0.0.1 through kind's `extraPortMappings`, no Ingress controller** (DEC-100156). The browser and k6 go through the proxy on port 8000 with the same hosts as on compose, so the origins, the realm's redirect address and the cookies do not change.

**One Dockerfile and one Helm chart.** Every image comes from one `Dockerfile` and reaches the node by `kind load`; one chart serves every process, a release each.

**Secrets: Kubernetes Secrets from `.env` through `TF_VAR_*`.** The passwords of the Kafka users are the exception: Terraform generates them (`random_password`) and puts one value into the `KafkaUser` and into the service's Secret. No Vault: the stand's secrets live in `.env` already, and a key store for the data keys stays an idea outside the plan (C-0014).

## Rejected options

- **One Terraform layer.** The plan of a custom resource fails while its CRD does not exist.
- **The tools of the old module table**, declined in DEC-100156. A CloudNativePG pooler uses the alias `*` and `auth_query`: it breaks ADR-100011 and the limits of every alias. A Redis chart and the keycloak provider describe the rights of Redis and the realm a second time, and the two descriptions drift. +6–10 h.
- **An Ingress controller**, declined in DEC-100156 and DEC-100207. +6–10 h and about 150 MiB for three ports; the nonce of the back-office, the replaced `X-Forwarded-For` and the log without the query string would become annotations, a second description of the proxy that the checks of `nginx.conf` do not cover.

## Consequences

- A change to a compose file reaches both stands, and the tests of `pkg/standtest` check the files kind runs.
- compose and kind are never up together: they take the same ports of the host, and the laptop has no memory for both. `make infra-up` refuses when the ports are taken.
- The local Terraform state holds the stand's secrets; it stays out of git (`.gitignore`).
- `make migrate` runs between the second and the third layer.
- The module table of MEC-INFRA follows this record.
