# Architecture and failure handling

## Acceptance and publication

The API renders a stored Jinja2 template and writes the job, audit event, and outbox entry in one PostgreSQL transaction. A unique constraint on the submission key handles concurrent retries. The relay publishes the job ID to a channel-and-priority Kafka topic and deletes the outbox entry after the broker acknowledges it. If the relay crashes between those operations, it can publish the same ID again.

## Scheduling and delivery

The consumer marks a queued job ready before committing its Kafka offset. Reprocessing the event leaves a completed job unchanged. Workers select due jobs in priority order within their channel. Row locks with `SKIP LOCKED` let other workers claim different jobs. Priority applies to available work and does not preempt a send already in progress.

Redis uses an atomic sliding-window check to admit five distinct jobs per recipient and channel per hour. Retries reuse the job's admission while it remains in the window. The simulated provider commits a unique receipt and the final job state in the same database transaction.

## Failures and recovery

A recipient ID starting with `fail:` triggers a simulated provider rejection. After delays of 1, 5, and 25 seconds, a fourth failed attempt records terminal failure and schedules a dead-letter event. Inspect failures with `GET /admin/dead-letters`. After addressing the cause, use `POST /admin/retry/{job}` to reset the attempt count and requeue the job. Audit history is retained.

To observe worker recovery, stop the email service with `docker compose stop email`, submit a new email request, then run `docker compose up -d email`. Check the original tracking ID as the restarted worker processes the queued request.

## Operational limits

The relay acknowledges one publication at a time. Long-lived workloads would benefit from measuring relay backlog and database connection overhead. A real external provider can accept a message before a worker records success. Such an integration needs provider-side idempotency or reconciliation to handle ambiguous outcomes.
