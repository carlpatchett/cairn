# Auth Token Service JWKS Signing Key Rotation and 401/403 Spikes

service: auth-token-service
owner: identity-platform
doc_type: runbook

## Diagnostics

When `auth-token-service` alerts on `401 spike`, `403 spike`, `cannot authenticate`, `JWKS kid not found`, or `TLS certificate expired`:

```bash
curl -fsS https://auth-token-service.internal/.well-known/jwks.json | jq '.keys[].kid'
kubectl -n identity logs deploy/auth-token-service --tail=200 | grep -E "invalid_signature|kid_not_found|cert_expired|401|403"
```

Verify that all active JWT signing keys (`kid`) are published in the JWKS endpoint and that downstream API gateways are not serving a stale cached keyset.

## Mitigation

1. Re-publish the previous signing public key into the active JWKS bundle (`JWKS_INCLUDE_PREVIOUS_KEY=true`) so tokens issued before rotation remain valid until their TTL expires.
2. Trigger a controlled JWKS cache refresh on edge gateways (`POST /internal/jwks/refresh`).
3. If an mTLS or OIDC signing certificate expired, force cert-manager renewal and restart pods with a rolling update:

```bash
kubectl -n identity delete secret auth-token-signing-tls
kubectl -n identity rollout restart deploy/auth-token-service
```

## Rollback

Revert the `auth-token-service` key-rotation config or deployment immediately:

```bash
kubectl -n identity rollout undo deploy/auth-token-service
kubectl -n identity rollout status deploy/auth-token-service --timeout=120s
```

Confirm `401`/`403` authentication error rates return to baseline (`< 0.05%`) across all dependent services.
