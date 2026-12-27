# Postmortem: Auth Token Service JWKS Key Rotation 401 Outage

service: auth-token-service
owner: identity-platform
doc_type: postmortem

## Summary

On 2026-10-19, an automated signing key rotation on `auth-token-service` removed the outgoing RSA public key from `/.well-known/jwks.json` 55 minutes before existing access tokens expired, causing a 19-minute `401 Unauthorized` outage across API gateways.

## Root Cause

The key rotation job immediately replaced the active `kid` entry in the JWKS payload instead of keeping the previous public key published for at least `2x` the maximum JWT TTL (`120 minutes`). Edge gateways refreshed JWKS within 60 seconds and rejected valid user tokens with `kid_not_found`.

## Remediation

- Updated `auth-token-service` to publish both active and previous signing keys (`JWKS_INCLUDE_PREVIOUS_KEY=true`) for a mandatory 4-hour overlap window.
- Added a pre-publish CI check asserting that no key with unexpired issued tokens can be dropped from `/.well-known/jwks.json`.
- Documented emergency rollback and gateway cache refresh procedures in `runbook-auth-token-service-signing`.
