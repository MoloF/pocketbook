# WebProxyDown

**Critical.** Dashboard: Service internals (`pocketbook-runtime`).

## What it means

The Deployment of web-proxy has had no ready pod for a minute, or is gone. Every page,
API call and WebSocket of the stand comes through it, so clients get nothing, and no
alert of a request (BetErrorBudgetBurn, SiteServerErrors) can fire: no request arrives.
web-proxy has no `/metrics`, so ServiceDown does not see it; kube-state-metrics does.

## What to check

- The pod: `kubectl get pods -n pocketbook -l app.kubernetes.io/name=web-proxy`, its
  events and the logs of its last run: `kubectl logs -n pocketbook <pod> --previous`.
- nginx resolves its upstreams once, when it starts, and stops when one has no address:
  BFF, realtime-service and the site must have their Services.
- The Deployment: `kubectl get deployment web-proxy -n pocketbook`, scaled to zero or
  deleted.

## What to do

- Bring it back with `make infra-up`, which puts the release back as Terraform has it,
  after you kept its logs.
