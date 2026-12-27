# Postmortem: Notification Worker Consumer Backlog and SMTP Throttling

service: notification-worker
owner: messaging-platform
doc_type: postmortem

## Summary

On 2026-11-22, a promotional email campaign triggered `SMTP 429` provider rate limiting on `notification-worker`, creating a 65,000-message `queue backlog` that delayed transactional order-confirmation emails by 35 minutes.

## Root Cause

Transactional and bulk promotional notifications shared a single JetStream queue and outbound SMTP connection pool. When the primary SMTP relay throttled the campaign burst, retries consumed all worker concurrency and head-of-line blocked high-priority checkout receipts.

## Remediation

- Split `notification-worker` queues into `notifications.transactional` and `notifications.bulk` with isolated concurrency budgets.
- Added per-channel token-bucket rate limiting and automatic failover to the secondary SMTP relay on sustained `421`/`429` responses.
- Added consumer lag SLO alerting when transactional backlog exceeds `500` messages for 3 minutes.
