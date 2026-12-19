# ContainerNearMemoryLimit

**Warning.** Dashboard: Service internals (`pocketbook-runtime`).

## What it means

A container of the stand has used more than 90% of its memory limit for five minutes. At
the limit the kernel kills it.

## What to check

- Whether it grows (MemoryGrowing) or sits high. A Go service keeps its heap under
  `GOMEMLIMIT`, below its limit; a working set at the limit means memory outside the heap.
- For PostgreSQL and Kafka the working set counts the page cache they touch, which the
  kernel can give back.
- The limits of `infra/stand.yaml` against the peak the soak measured.

## What to do

- A leak: see MemoryGrowing.
- A limit below what the process needs at its load: change the row of `infra/stand.yaml`
  with the measurements that justify it, and the quota of its namespace with it.
