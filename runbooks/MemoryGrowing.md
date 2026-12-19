# MemoryGrowing

**Warning.** Dashboard: Service internals (`pocketbook-runtime`).

## What it means

The working set of a container of `pocketbook` has grown by more than 1 MiB a minute over
the last half hour, judged by the minima of five-minute windows, and the container has
run for more than 40 minutes. A leak is a critical defect: memory that grows without end
ends in a kill.

## What to check

- The curve on the dashboard: a steady rise, or steps.
- For a Go service: the heap (`go_memstats_heap_inuse_bytes`) against the working set. A
  growing heap is held objects; a flat heap with a growing working set is the runtime or
  native memory.
- For the server of the site: its heap of V8 against its memory outside it
  (`site_resident_memory_bytes`, `site_external_memory_bytes`, `site_malloced_memory_bytes`).
- What grows with it: goroutines (GoroutinesGrowing), connections, the size of the line.

## What to do

- Take a heap profile before the process is restarted. The fix is in the code, and a soak
  of at least five minutes judges it.
