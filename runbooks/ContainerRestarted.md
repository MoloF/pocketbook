# ContainerRestarted

**Critical.** Dashboard: Service internals (`pocketbook-runtime`).

## What it means

A container of the stand restarted in the last five minutes, or the kernel killed a
container that does not restart, as the pod of a job, for its memory. A crash is a
critical defect.

## What to check

- Why it ended: `kubectl describe pod -n <namespace> <pod>` (last state, reason,
  `OOMKilled`, exit code) and the logs of the run before:
  `kubectl logs -n <namespace> <pod> --previous`.
- A panic or a fatal line in those logs; a failed liveness probe in the events.
- Memory near the limit before the kill (ContainerNearMemoryLimit).

## What to do

- Keep the logs of the previous run: the next restart overwrites them. The fix is in the
  code or, with measurements, in the limits of `infra/stand.yaml`.
