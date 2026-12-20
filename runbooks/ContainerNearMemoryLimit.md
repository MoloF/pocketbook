# ContainerNearMemoryLimit

**Warning.** Dashboard: Service internals (`pocketbook-runtime`).

## What it means

The resident memory of a container of the stand, its anonymous memory
(`container_memory_rss`), has stood above 90% of its memory limit for five minutes. At the
limit the kernel kills it. The working set is not what the alert reads: it counts the
cache of the files the container reads, which the kernel gives back first.

## What to check

- Whether it grows (MemoryGrowing) or sits high. A Go service keeps its heap under
  `GOMEMLIMIT`, below its limit; resident memory at the limit means memory outside the
  heap.
- A JVM (Keycloak, Kafka, the operators): its maximum heap, metaspace and code cache
  against the limit. A JVM commits its heap up to its maximum and seldom gives it back,
  so one whose maxima exceed the limit climbs to it.
- PostgreSQL's shared buffers are shared memory, outside the resident memory the alert
  reads: their size is fixed by its configuration.
- The limits of `infra/stand.yaml` against the peak the soak measured.

## What to do

- A leak: see MemoryGrowing.
- A limit below what the process needs at its load: change the row of `infra/stand.yaml`
  with the measurements that justify it, and the quota of its namespace with it.
