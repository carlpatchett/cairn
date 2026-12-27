# Postmortem: Checkout API PgBouncer Connection Pool Exhaustion

service: checkout-api
owner: commerce-platform
doc_type: postmortem

## Summary

On 2026-09-14, `checkout-api` suffered a 28-minute outage with `503 Service Unavailable` errors across 85% of order submissions after `release v3.18.0` introduced an unindexed lookup on `checkout_orders`, exhausting the PgBouncer transaction pool (`SQLSTATE 53300`).

## Root Cause

A newly added coupon validation query inside `checkout-api` performed a sequential scan on `checkout_orders(customer_id, created_at)` inside an open transaction while awaiting an external tax-calculation RPC. Under peak traffic, active database connections pinned all 60 PgBouncer slots and queued 400+ waiting clients until requests timed out.

## Remediation

- Rolled back `checkout-api` to `v3.17.4` and terminated idle-in-transaction backends.
- Added composite index `idx_checkout_orders_customer_created` concurrently and moved external tax RPC calls outside the Postgres transaction boundary.
- Enforced `idle_in_transaction_session_timeout = '15s'` and automated PgBouncer `cl_waiting` burn-rate alerting.
