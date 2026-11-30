# How the engine works

Follow order 456 from submission through delivery. Your first MVP handled these steps in one process. This version lets each process stop and restart independently.

1. **Accept.** In api.py, FastAPI validates the channel, priority and request fields. The API reads a trusted template from PostgreSQL and Jinja2 fills in its variables. Missing variables return HTTP 422. The rendered text is saved so a later template edit cannot change an accepted message.
2. **Identify duplicates.** PostgreSQL enforces one row per idempotency key, even if two clients submit simultaneously. Identical submissions return the existing ID. Changing the content while reusing that key returns HTTP 409. Keys are global for this local demo.
3. **Commit the intent.** One database transaction inserts the notification, its audit entry and an outbox row. The API can acknowledge the request once that transaction commits. A temporarily unavailable broker delays publication while accepted work remains durable.
4. **Publish.** The relay in worker.py locks an outbox row, publishes the job ID to a Kafka topic such as email.high, waits for the broker acknowledgement and deletes the row. A crash between acknowledgement and deletion can repeat the event.
5. **Consume.** Each channel worker subscribes to its three priority topics in its own consumer group. It marks a queued job ready in PostgreSQL before committing the Kafka offset. Reprocessing an event for a delivered job does nothing. The database provides a durable list of ready jobs even after a consumer restart.
6. **Schedule.** The worker selects the highest-priority ready job whose due time has arrived. FOR UPDATE SKIP LOCKED allows another worker to select a different job. Priority operates among visible ready jobs within the channel. A running low-priority job finishes, and sustained high-priority traffic can starve lower priorities.
7. **Admit.** Redis runs one Lua script per recipient and channel. It removes admissions older than one hour, recognizes the same job on retry, and admits at most five distinct jobs per rolling hour. A sixth job waits until the oldest admission expires. Failures consume an admission too. Redis errors trigger transaction rollback and a later retry.
8. **Deliver.** The simulated provider inserts a receipt indexed by job ID. Receipt, status and audit commit together. A fail: prefix deliberately simulates a provider rejection. Attempts one through three schedule another try after 1, 5 and 25 seconds. Attempt four records failure and schedules publication to the dead-letters topic. The admin list reads PostgreSQL so investigating failures requires no Kafka client. Manual replay resets the attempt count and preserves the audit trail.
9. **Observe.** GET /status/{job} gives the message and ordered history. Sending is an audit event in a short transaction. GET /analytics/summary counts jobs by current state. Prometheus scrapes backlog gauges, per-channel attempt counters and end-to-end delivery latency histograms. Grafana plots them. Counters are per process and can reset at restart.

## Read the source
Start with schema.sql to identify the jobs, audit, templates, receipts and outbox tables. Read submit in api.py. Follow publish_later in common.py into relay, consume and deliver in worker.py. compose.yaml connects the services. The monitoring directory provisions Grafana. verify.py is an executable example of the client contract.

## Experiments
Stop the email worker with docker compose stop email. Submit an email and a push notification with fresh keys. The push worker can still deliver. Start email with docker compose start email and observe the backlog drain. Submit six welcome messages to the same new recipient and channel using distinct keys. Five can proceed immediately. The sixth stays ready until quota expires. Use a different channel to demonstrate independent quotas.

## Design limits
PostgreSQL owns idempotency and status so losing cached data cannot create a duplicate job. Redis owns time-sensitive admissions. The single Kafka broker uses KRaft and one replica. A named volume survives container recreation but cannot survive disk loss. Publishing one message at a time, opening database connections per transaction and polling ready jobs trade throughput for understandable code. Horizontal scaling is possible with docker compose up -d --scale email=2. Monitor database connections and lock contention before increasing concurrency.

A real provider introduces a failure window between remote acceptance and local commit. Use provider idempotency keys, delivery receipts and reconciliation. Move network calls outside long-held database transactions and add renewable leases. Production deployment also needs authentication, tenant-scoped keys, secrets management, encrypted transport, PII retention rules, replication and backup recovery drills.

## Measuring outcomes
Record hardware, client count, test duration, accepted rate and errors from benchmark.py. Compare ingestion p95 with the Grafana delivery p95; the former stops when the API replies and the latter includes queue time. Use distinct recipients to test capacity and repeated recipients to test throttling. Record measured results before citing numbers on a résumé. The blueprint throughput and latency figures are targets.
