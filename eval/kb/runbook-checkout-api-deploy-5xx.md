# Checkout API Deployment 5xx Spike and Canary Rollback

service: checkout-api
owner: commerce-platform
doc_type: runbook

## Diagnostics

When `checkout-api` exhibits a sudden spike in HTTP `500`, `502`, or `503` responses, `checkout unavailable`, or `CrashLoopBackOff` pods right after a rollout:

```bash
kubectl -n commerce rollout history deploy/checkout-api
kubectl -n commerce get pods -l app=checkout-api -o wide
kubectl -n commerce logs -l app=checkout-api --since=10m | grep -E "UnhandledException|500|502|503|NullReference|KeyError"
```

Compare error rates between the canary revision and stable pods in Prometheus (`rate(http_requests_total{service="checkout-api",status=~"5.."}[2m])`).

## Mitigation

1. Halt progressive delivery immediately to prevent the bad revision from taking 100% of checkout traffic.
2. Drain unhealthy canary endpoints by scaling the canary replica set to `0` if using weighted ingress routing.
3. Verify upstream `inventory-grpc` and `pricing-engine` dependencies are healthy before declaring a pure application regression.

## Rollback

Revert `checkout-api` to the last known-good revision and verify readiness probes pass:

```bash
kubectl -n commerce rollout undo deploy/checkout-api
kubectl -n commerce rollout status deploy/checkout-api --timeout=120s
```

Post the reverted release tag and diff link in `#inc-commerce` and block further deploys until a post-incident regression test is added.
