# Event-driven notification engine

A local notification service for email, SMS, and push. FastAPI accepts a request and returns a tracking ID after PostgreSQL commits the job and its outbox event. Kafka routes the event to a channel worker. Redis enforces a rolling quota per recipient and channel. Delivery is simulated by recording a receipt in PostgreSQL.

## Run locally

Install Docker with Compose and start the Docker engine. From a terminal:

```sh
git clone https://github.com/Himanshu007205/event-driven-notification-engine.git
cd event-driven-notification-engine
docker compose up --build -d
docker compose ps -a
```

When the API is running, open [interactive API docs](http://localhost:8001/docs). The volume and topic initialization containers exit after successful setup. Stop the stack with `docker compose down`. Named volumes retain data between runs.

## Submit and track a notification

In the API docs, submit this JSON to `POST /notify`:

```json
{
  "recipient_id": "customer-42",
  "channel": "email",
  "template": "welcome",
  "priority": "high",
  "data": {"name": "Sam"},
  "idempotency_key": "welcome-customer-42"
}
```

A new submission returns HTTP 202 and a `notification_id`. Use that ID with `GET /status/{job}` to inspect attempts, timestamps, and delivery history. Resubmitting the identical payload returns the existing ID. Reusing its key with different content returns HTTP 409.

## Verify and observe

With Python 3 installed on the host and the stack running:

```sh
python verify.py
python benchmark.py --count 200 --clients 8
```

The integration check covers all three simulated channels, duplicate submissions, conflicting keys, retry exhaustion, and manual replay acceptance. For delivery latency and worker metrics, open the [Grafana dashboard](http://localhost:3000/d/b2-delivery). See [architecture and failure handling](docs/architecture.md) for transaction boundaries, priority scheduling, and retry behavior.

## Local benchmark

Each run submitted 200 requests with eight concurrent clients on Docker Desktop. HTTP latency measures time to API acknowledgement. End-to-end delivery includes additional queue and worker time.

| Run | Accepted | Requests/s | HTTP p95 |
| --- | ---: | ---: | ---: |
| 1 | 200/200 | 76.94 | 152.09 ms |
| 2 | 200/200 | 111.82 | 90.70 ms |

This configuration is intended for local development. The administrative endpoints are unauthenticated, and Kafka runs with one replica.
