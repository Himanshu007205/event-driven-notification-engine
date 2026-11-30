# B2 · Event-driven notification delivery engine

A FastAPI service accepts email, SMS and push notification requests. PostgreSQL stores the job and its outgoing event together, Kafka routes the event to channel workers, and Redis enforces a rolling per-recipient quota. The providers simulate delivery locally.

## Local benchmark

Two runs submitted 200 requests each with eight concurrent clients on a local Docker Desktop stack. Both runs accepted all 200 requests.

| Run | Accepted requests/s | HTTP p95 |
| --- | ---: | ---: |
| 1 | 76.94 | 152.09 ms |
| 2 | 111.82 | 90.70 ms |

HTTP latency ends at API acknowledgement. Worker delivery time is measured separately. See [the design walkthrough](EXPLANATION.md) for retry behavior, duplicate protection and failure recovery.

## Start on Windows
Start Docker Desktop with Linux containers. Extract the entire ZIP into a new folder. Open PowerShell in the folder containing compose.yaml and run:

    docker compose up --build -d
    docker compose ps -a

The first start downloads images, builds Python dependencies, creates tables and creates Kafka topics. The topics setup container should exit successfully. Open http://localhost:8001/docs for the API. Your original SQLite demo uses port 8000 and can keep running. This project creates its own database.

## Send your first notification
In the interactive docs expand POST /notify, choose Try it out, and paste:

    {"recipient_id":"user123","channel":"email","template":"order_confirm","priority":"high","data":{"name":"Himanshu","order_id":"456","amount":"2499"},"idempotency_key":"order-456-confirm"}

Execute and copy notification_id into GET /status/{job}. Expect delivered and one attempt. Execute the same POST again and expect the original ID with created=false. The mock provider records a receipt in PostgreSQL. It never contacts a real recipient.

## Verify and inspect
Run these in the same folder after startup:

    python verify.py
    python benchmark.py --count 200 --clients 8
    docker compose logs --tail 50 api relay email
    docker compose exec pg psql -U demo -c "select * from receipts limit 5"

The integration check uses all the actual Compose services and deliberately exhausts retries for one recipient. Allow at least 31 seconds. The benchmark measures ingestion only. Open http://localhost:3000/d/b2-delivery for the Grafana dashboard and http://localhost:9090/targets for scrape health. Docker logs and the targets page help distinguish a startup delay from a worker failure.

Stop with docker compose down. Named volumes preserve jobs and Kafka offsets on restart. Use only on your own computer. The admin APIs have no login. See EXPLANATION.md and INTERVIEW.md.
