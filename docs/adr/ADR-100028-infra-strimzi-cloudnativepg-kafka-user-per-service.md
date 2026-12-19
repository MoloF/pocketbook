---
class: decision
id: ADR-100028
title: "Strimzi and CloudNativePG; a Kafka user per service"
status: accepted
date: "2026-12-19"
scope: [platform]
canon: MEC-INFRA
---

# ADR-100028. Strimzi and CloudNativePG; a Kafka user per service

## Context

The kind stand (RM-0011) runs Kafka and PostgreSQL in the cluster; MEC-INFRA named the operators Strimzi and CloudNativePG for them. The owner's rules hold there as on compose: every service and role has its own written limits at every layer, and no more rights than it needs. On compose nothing holds them in Kafka: the clients of `pkg/kafkax` speak PLAINTEXT, so any client may write to any topic and take the whole bandwidth of the broker. The stand's own account in PostgreSQL is a superuser. Kubernetes adds a layer of its own: a pod without a memory limit can take the node, and with it the whole cluster. The owner chose in DEC-100157.

## Decision

**Strimzi for Kafka.** KRaft, one node, auto-creation of topics off; the topics are `KafkaTopic` manifests built from the table of `deploy/compose/kafka/topics.sh`. Clients authenticate with SCRAM-SHA-512.

**A Kafka user per service.** Every service that uses Kafka has its `KafkaUser`, with ACL on exactly its topics and consumer groups and with quotas: producer and consumer bytes per second and a share of request time. A service that reaches for a topic of another gets `TOPIC_AUTHORIZATION_FAILED`. `pkg/kafkax` gets SASL SCRAM for its producer, consumer, reader and DLQ: `<SERVICE>_KAFKA_SASL_USERNAME` and `<SERVICE>_KAFKA_SASL_PASSWORD`, both or neither. Without them the client speaks PLAINTEXT, and compose stays as it is.

**CloudNativePG for PostgreSQL.** One instance with `fsync=off`, like compose (DEC-100101). The roles of the services carry the `CONNECTION LIMIT` of MEC-CONNECTION-LIMITS; schemas and `search_path` are those of compose. The stand's account is a role with `pg_read_all_data` and its own connection limit instead of a superuser. PgBouncer reaches the instance through the Service `postgres` (ADR-100027).

**Limits and rights in Kubernetes.** Every container, operators and the observability stack included, has requests and limits for CPU and memory; a Go service has `GOMEMLIMIT` below its limit. Every namespace has a ResourceQuota and a LimitRange. Every process has its own ServiceAccount without a token, runs as non-root with a read-only root filesystem.

## Rejected options

- **Kafka without users.** 6–8 h less, but any service writes to a topic of another and may take the broker: the owner's rule would hold on neither stand.
- **Kafka quotas by `client.id`.** 4 h less, but any client may name itself as another: the quota is bypassed by a renamed client, and there are no rights.
- **Kafka and PostgreSQL as Deployments of the compose images**, like PgBouncer and Redis. Users, ACL and quotas of Kafka and roles with connection limits would be scripts of our own; the operators keep them as manifests that Terraform applies and a second apply leaves as they are.

## Consequences

- SASL in `pkg/kafkax` is shared code of six services on the hot path: the change goes with paired soaks (PRA-ENG-STABILITY).
- compose keeps Kafka without users and quotas; the gap goes to a card.
- A new topic or group needs its ACL; without it the service is refused at once, not later.
- The versions of the operators are pinned and must support Kafka 4.4.0, PostgreSQL 19 and Kubernetes 1.37.
- PostgreSQL in kind runs only with `fsync=off`; if the operator cannot set it, no load runs in kind.
