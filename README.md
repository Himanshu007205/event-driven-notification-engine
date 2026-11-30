# Event-Driven Notification Engine

![Python](https://img.shields.io/badge/Python-3.x-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-009688?logo=fastapi&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache_Kafka-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-DC382D?logo=redis&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)
![Grafana](https://img.shields.io/badge/Grafana-F46800?logo=grafana&logoColor=white)

A local, production-style notification service for **email, SMS, and push**. FastAPI accepts a request and returns a tracking ID only after PostgreSQL has committed both the job and its outbox event. Kafka routes the event to a channel worker, Redis enforces a rolling quota per recipient and channel, and delivery is simulated by recording a receipt in PostgreSQL.

The goal of this project is to demonstrate reliable asynchronous messaging patterns: no lost events, safe retries, duplicate protection, and observable delivery.

---

## Features

- **Reliable acceptance** using the transactional outbox pattern: a request is acknowledged only after the job and its event are committed together.
- **Idempotent API**: resubmitting the same payload returns the existing ID; reusing a key with different content returns `409 Conflict`.
- **Channel routing** over Kafka for email, SMS, and push, each handled by a dedicated worker.
- **Per-recipient rate limiting** with a rolling quota per channel, enforced in Redis.
- **Priority scheduling** so high-priority notifications are processed ahead of low-priority ones.
- **Retries and manual replay** for failed deliveries, with full attempt history.
- **Status tracking** with attempts, timestamps, and delivery receipts via `GET /status/{job}`.
- **Observability** with Prometheus metrics and a Grafana delivery dashboard.
- **One-command setup** with Docker Compose.

---

## Architecture

```mermaid
flowchart LR
    Client([Client]) -->|POST /notify| API[FastAPI]
    API -->|job + outbox event<br/>single transaction| PG[(PostgreSQL)]
    PG -->|outbox event| K{{Kafka}}
    K --> W[Channel workers<br/>email / SMS / push]
    W -->|quota check| R[(Redis)]
    W -->|delivery receipt| PG
    W -->|metrics| P[Prometheus]
    P --> G[Grafana]
```

**Request flow**

1. The client sends `POST /notify`.
2. The API writes the notification job and an outbox event in one PostgreSQL transaction, then returns `202` with a `notification_id`.
3. The outbox event is published to Kafka.
4. A channel worker consumes it and checks the recipient's quota in Redis.
5. The worker simulates delivery and records a receipt in PostgreSQL. Failures are retried; exhausted retries are recorded and can be replayed manually.

For transaction boundaries, priority scheduling, and retry behavior in detail, see [docs/architecture.md](docs/architecture.md).

---

## Tech Stack

| Layer | Technology |
| --- | --- |
| API | FastAPI (Python) |
| Messaging | Apache Kafka |
| Database | PostgreSQL |
| Rate limiting | Redis |
| Monitoring | Prometheus, Grafana |
| Packaging | Docker, Docker Compose |

---

## Key Design Decisions

| Decision | Why |
| --- | --- |
| **Transactional outbox** | Writing the job and event in one transaction means an event is never lost if Kafka is briefly unavailable, and never published for a job that failed to save. |
| **Idempotency keys** | Clients can safely retry requests without sending duplicate notifications. Conflicting reuse of a key is rejected with `409`. |
| **Redis rolling quota** | Fast, shared counters let multiple workers enforce per-recipient, per-channel limits consistently. |
| **Kafka between API and workers** | The API stays fast (acknowledges after commit) while slower delivery work scales independently per channel. |
| **Receipts in PostgreSQL** | Every attempt and outcome is queryable, so delivery history is auditable through the status endpoint. |

---

## Getting Started

### Prerequisites

- Docker with Compose, with the Docker engine running
- Python 3 on the host (only needed for `verify.py` and `benchmark.py`)

### Run locally

```bash
git clone https://github.com/Himanshu007205/event-driven-notification-engine.git
cd event-driven-notification-engine
docker compose up --build -d
docker compose ps -a
```

When the API is running, open the interactive docs at <http://localhost:8001/docs>.

The volume and topic initialization containers exit after successful setup, which is expected. Stop the stack with:

```bash
docker compose down
```

Named volumes retain data between runs.

---

## Usage

### Submit a notification

In the API docs, send this JSON to `POST /notify`:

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

A new submission returns **HTTP 202** and a `notification_id`.

### Track it

Use the returned ID with `GET /status/{job}` to inspect attempts, timestamps, and delivery history.

### Idempotency behavior

| Scenario | Result |
| --- | --- |
| New payload | `202` with a new `notification_id` |
| Identical payload resubmitted | Returns the existing ID |
| Same `idempotency_key`, different content | `409 Conflict` |

### API overview

| Method | Endpoint | Purpose |
| --- | --- | --- |
| `POST` | `/notify` | Submit a notification |
| `GET` | `/status/{job}` | View attempts, timestamps, and delivery history |
| `GET` | `/docs` | Interactive Swagger documentation |

---

## Screenshots

| API docs | Grafana delivery dashboard |
| --- | --- |
| ![Swagger UI](docs/images/swagger.png) | ![Grafana dashboard](docs/images/grafana.png) |

---

## Verify and Observe

With Python 3 installed on the host and the stack running:

```bash
python verify.py
python benchmark.py --count 200 --clients 8
```

The integration check covers:

- all three simulated channels
- duplicate submissions
- conflicting idempotency keys
- retry exhaustion
- manual replay acceptance

For delivery latency and worker metrics, open the [Grafana dashboard](http://localhost:3000/d/b2-delivery).

---

## Local Benchmark

Each run submitted 200 requests with eight concurrent clients on Docker Desktop. HTTP latency measures time to API acknowledgement. End-to-end delivery includes additional queue and worker time.

| Run | Accepted | Requests/s | HTTP p95 |
| --- | -------- | ---------- | --------- |
| 1 | 200/200 | 76.94 | 152.09 ms |
| 2 | 200/200 | 111.82 | 90.70 ms |

Results vary between runs with machine resources and container warm-up. Treat these as indicative local numbers, not production capacity figures.

---

## Project Structure

```text
.
├── api.py             # FastAPI service (POST /notify, GET /status/{job})
├── worker.py          # Kafka consumer / channel worker
├── common.py          # Shared helpers and configuration
├── schema.sql         # PostgreSQL schema (jobs, outbox, receipts)
├── verify.py          # Integration checks
├── benchmark.py       # Load generator
├── compose.yaml       # Full local stack
├── Dockerfile
├── prometheus.yml     # Prometheus scrape config
├── monitoring/        # Grafana dashboards and provisioning
├── docs/              # Architecture and failure-handling notes
└── requirements.txt
```

---

## Limitations

This configuration is intended for local development.

- Administrative endpoints are unauthenticated.
- Kafka runs with a single replica.
- Delivery is simulated; no real email, SMS, or push provider is called.

## Roadmap

- [ ] API-key authentication for administrative endpoints
- [ ] Dead-letter queue for exhausted retries
- [ ] Real provider adapters (for example SendGrid and Twilio)
- [ ] Multi-broker Kafka with replication
- [ ] Automated tests with pytest and a GitHub Actions CI pipeline
- [ ] Per-template validation and versioning

---

## Author

**Himanshu Yadav**
GitHub: [@Himanshu007205](https://github.com/Himanshu007205)
