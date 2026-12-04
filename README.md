# Webhook Delivery Engine

A service that apps send events to (`order.paid`, `user.signed_up`). It delivers each event to every customer URL that subscribed to it: **signed**, **retried** when it fails, and **never silently lost**. PostgreSQL is both the database and the queue: no Kafka, no RabbitMQ.

## 65-second walkthrough


https://github.com/user-attachments/assets/4353b0a1-0e97-46d0-9d5c-4e097609baa3



Java 21 · Spring Boot 3.5 · PostgreSQL 16 · Testcontainers · Docker Compose · GitHub Actions

---

## What it guarantees

| Guarantee | How |
|---|---|
| Once the API answers `202`, the event will be delivered or end up in the dead-letter list. It is never dropped. | The event and its delivery rows are written in **one transaction** before the API answers. |
| **At-least-once** delivery. | A worker can crash after the receiver got the request but before the result is saved; the request is then sent again. Every request carries the same `webhook-id` so receivers can ignore repeats. Exactly-once over HTTP is not possible, so the design does not pretend. |
| Retrying the same API call never creates a duplicate event. | `Idempotency-Key` header, unique per tenant. |
| A slow or dead customer URL cannot slow down the others. | Hard timeouts, a per-endpoint concurrency cap, fair claiming, and a per-endpoint circuit breaker. |
| Receivers can prove a request came from us and is fresh. | HMAC-SHA256 signature in the [Standard Webhooks](https://www.standardwebhooks.com/) format, 5-minute timestamp window, two secrets during key rotation. |

Not guaranteed: ordering (two events to the same URL may arrive in either order).

## How the parts fit

```mermaid
flowchart LR
    C[Client app] -- "POST /events + Idempotency-Key" --> A[Ingest API]
    A -- "one transaction: event + one delivery row per endpoint" --> P[("PostgreSQL<br/>events · deliveries · delivery_attempts")]
    W["Delivery workers (N copies)"] -- "claim due rows: FOR UPDATE SKIP LOCKED<br/>record result" --> P
    W -- "HMAC-signed POST" --> R["Customer URL<br/>(dedupes by webhook-id)"]
    O[Admin API] -- "dead letters, replay, stats" --> P
```

* **Ingest API** (`POST /events`): validates, stores the event and its delivery rows, returns `202`. It never calls a customer URL.
* **PostgreSQL as the queue**: each unfinished `deliveries` row is a job with a `next_attempt_at` time.
* **Delivery workers**: several copies of the same app. Each one claims a batch of due rows, sends them on virtual threads, and records the results.
* **Retry scheduler**: a failed delivery gets a new `next_attempt_at` (exponential backoff with jitter). Nothing else is needed: the row becomes due again on its own.
* **Circuit breaker per endpoint**: after repeated failures the endpoint is paused; after a cooldown exactly one test request decides whether it reopens.
* **Dead letters + admin API**: after the last attempt the delivery is parked as `DEAD`; an admin can replay one or many.
* **Mock receiver** (`mock-receiver/`): a test receiver that fails or answers slowly on purpose and checks every signature with its own HMAC code.

The same jar runs as the API (`WORKER_ENABLED=false`) or as a worker.

## The hard problems and how they are solved

| Problem | Solution | Code | Proven by |
|---|---|---|---|
| Two workers grab the same job | `SELECT … FOR UPDATE SKIP LOCKED` in a short transaction marks rows `IN_FLIGHT` with a lease and commits **before** sending. Other workers skip locked rows instead of waiting. | `DeliveryQueue.CLAIM_SQL` | `DeliveryClaimIntegrationTest` (8 threads, 1,200 rows, none claimed twice) |
| A worker crashes mid-delivery | Claiming sets `next_attempt_at` to the end of the lease, so a dead worker's rows become due again by themselves; the next claimer logs a "lease expired" attempt. No separate reaper process. | `DeliveryQueue` | `CrashRecoveryIntegrationTest` |
| A stalled worker wakes up and overwrites the real result | Every claim writes a new random `lease_token`; results are saved only if the token still matches (a fencing token). | `SUCCESS_SQL`, `FAILURE_SQL` | `CrashRecoveryIntegrationTest` |
| A message that crashes every worker (poison pill) | Attempts are counted when a row is claimed, not when a result arrives, so crash loops still run out of attempts and end in `DEAD`. | `DeliveryProcessor` | `CrashRecoveryIntegrationTest` |
| One dead endpoint blocks everyone | Hard total deadline per request; at most `per-endpoint-batch` rows per endpoint in a batch; at most `max-in-flight-per-endpoint` in flight across all workers; circuit breaker that skips paused endpoints without even scanning their rows. | `CLAIM_SQL`, `PROBE_SQL`, `WebhookSender` | `DeliveryClaimIntegrationTest`, `CircuitBreakerIntegrationTest` |
| Many workers send the half-open test request at once | Probing locks the endpoint row (`SKIP LOCKED`) and pushes `paused_until` out by one lease, so exactly one test request goes out. | `PROBE_SQL` | `CircuitBreakerIntegrationTest.halfOpenLetsExactlyOneTestDeliveryThrough` |
| Retry storms after an outage | Backoff `1s, 2s, 4s …` capped, with "equal jitter" (half fixed, half random) so retries spread out. `Retry-After` on 429/503 is respected (up to the cap). | `Backoff` | `BackoffTest` |
| Fake or replayed requests | `HMAC-SHA256(secret, id + "." + timestamp + "." + body)`; receivers reject bad signatures and timestamps older than 5 minutes. Each retry is signed fresh. During a rotation both secrets sign. | `WebhookSigner`, `WebhookVerifier` | `WebhookSignerTest` (Standard Webhooks reference vector), `WebhookVerifierTest` |
| An event saved but never queued | The event row and its delivery rows are inserted in the same transaction. | `EventService`, `DeliveryRepository.fanOut` | `EventIngestIntegrationTest` |
| Client retries create duplicate events | `INSERT … ON CONFLICT (tenant_id, idempotency_key) DO NOTHING`; the same key with a different payload gets `422`. Payloads compare as `jsonb`, so key order does not matter. | `EventRepository` | `EventIngestIntegrationTest` (12 concurrent retries → 1 event) |
| Customers point a webhook at internal services (SSRF) | URLs must be http(s), no credentials; hosts that resolve to private, loopback, link-local or metadata addresses are blocked at registration **and** before every send. Redirects are never followed. | `UrlPolicy`, `WebhookSender` | `UrlPolicyTest`, `WebhookSenderTest` |
| A receiver answers with a huge or never-ending body | Only the first 1 KB is kept; a hard deadline covers the whole exchange, because the JDK client's own timeout stops at the response headers. | `CappedBodySubscriber`, `WebhookSender` | `WebhookSenderTest` |

### Where this differs from the original plan, and why

* **Signed content is `id.timestamp.body`, not `timestamp.body`.** If the id were not signed, an attacker who captured a request could replay it within the 5-minute window with a new `webhook-id` and get past the receiver's duplicate check.
* **No "transactional outbox".** The outbox pattern solves writing to a database *and* a message broker. Here the queue is the database, so one transaction is the whole solution.
* **Index:** a partial index on `(endpoint_id, next_attempt_at) WHERE status IN ('PENDING','IN_FLIGHT')` instead of `(status, next_attempt_at)`. Claiming walks endpoints for fairness, and finished rows (most of the table over time) never enter the index. A second partial index counts in-flight rows per endpoint without scanning its backlog.
* **Crash recovery has no reaper job.** The lease is the `next_attempt_at` time.

## Run it

Requirements: Java 21 and Docker (Docker Desktop on Windows/macOS).

```bash
# Unit + integration tests (Testcontainers starts PostgreSQL in Docker)
./mvnw test            # Windows: mvnw.cmd test  (or ./mvnw in Git Bash)

# Whole stack: PostgreSQL, API on :8080, 4 workers, mock receiver on :9090
docker compose up -d --build
```

Try it (bash or Git Bash; the admin token is set in `docker-compose.yml`):

```bash
# 1. Create a tenant. The API key is shown once.
curl -s -X POST localhost:8080/admin/tenants \
  -H "Authorization: Bearer local-admin-token" -H "Content-Type: application/json" \
  -d '{"name":"acme"}'
export API_KEY=whk_...   # from the response

# 2. Register an endpoint (here: the mock receiver inside Docker). Save the "secret".
curl -s -X POST localhost:8080/endpoints \
  -H "Authorization: Bearer $API_KEY" -H "Content-Type: application/json" \
  -d '{"url":"http://receiver:9090/hooks/demo","eventTypes":["order.paid"]}'

# 3. Publish an event. Run it twice: the second call returns the same eventId.
curl -s -X POST localhost:8080/events \
  -H "Authorization: Bearer $API_KEY" -H "Idempotency-Key: order-42-paid" \
  -H "Content-Type: application/json" \
  -d '{"type":"order.paid","payload":{"orderId":42,"amountCents":1999}}'

# 4. Watch it arrive, then look at its delivery history
curl -s localhost:9090/_stats
curl -s localhost:8080/events/<eventId> -H "Authorization: Bearer $API_KEY"
```

Port clash with a local PostgreSQL? `POSTGRES_PORT=5433 docker compose up -d`.

## API

Tenant API: `Authorization: Bearer <api key>`

| Method | Path | Notes |
|---|---|---|
| `POST` | `/events` | Body `{"type","payload"}`; header `Idempotency-Key` required. `202` → `{"eventId","deliveries","replayed"}`. Same key + different event → `422`. |
| `GET` | `/events/{id}` | Event and the status of each of its deliveries. |
| `POST` | `/endpoints` | Body `{"url","eventTypes":[]}` (empty list = all types). `201` with the signing `secret`, shown only here. |
| `GET` | `/endpoints`, `/endpoints/{id}` | Includes circuit state `CLOSED` / `OPEN` / `HALF_OPEN`. Never includes secrets. |
| `POST` | `/endpoints/{id}/rotate-secret` | New secret; the old one keeps signing for 24h. |
| `POST` | `/endpoints/{id}/disable`, `/enable` | Disabled endpoints get no new deliveries. |

Admin API: `Authorization: Bearer <admin token>` (`ADMIN_TOKEN`; blank = admin API off)

| Method | Path | Notes |
|---|---|---|
| `POST` | `/admin/tenants` | `{"name"}` → `{"id","apiKey"}`. Keys are stored as SHA-256 only. |
| `GET` | `/admin/dead-letters?endpointId=&limit=` | Newest first. |
| `POST` | `/admin/deliveries/{id}/replay` | `DEAD` or `DELIVERED` → back to `PENDING` with a fresh attempt budget. `409` if still queued. |
| `POST` | `/admin/dead-letters/replay` | Optional body `{"endpointId","limit"}`. |
| `GET` | `/admin/deliveries/{id}` | Delivery plus full attempt history. |
| `GET` | `/admin/stats?endpointId=` | Counts per status and every endpoint's circuit. |

Errors are [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457) problem responses with a stable `code`. Metrics: `/actuator/prometheus`.

### What a receiver gets

Example (values shortened, signature illustrative):

```http
POST /your/webhook HTTP/1.1
Content-Type: application/json
webhook-id: 01938f0e-6b2a-7c41-9d3e-5f1a2b3c4d5e
webhook-timestamp: 1764792840
webhook-signature: v1,K5oZfzN95Z9UVu1EsfQmfVNQhnkZ2pj9o9NDN/H/pI4=

{"id":"01938f0e-…","type":"order.paid","created_at":"2026-12-03T19:54:00.123456Z","data":{"orderId":42}}
```

Verify: `base64(HMAC-SHA256(base64decode(secret without "whsec_"), id + "." + timestamp + "." + raw body))` must equal one of the `v1,` entries; reject timestamps more than 5 minutes off; skip ids you have already processed. `WebhookVerifier.java` and `mock-receiver/MockReceiver.java` are two independent implementations.

## Chaos test

```bash
docker compose --profile chaos run --rm --build chaos
```

What it does (`tools/LoadTool.java`, running in a container with the Docker socket mounted):

1. Creates a tenant and an endpoint on the mock receiver that answers `500` to 5% of requests and is too slow for 0.2% (so the engine times out and retries a webhook that was in fact processed). 1% of events go to a second endpoint that always fails, to show the circuit breaker isolating it.
2. Publishes 100,000 events (client retries reuse the same `Idempotency-Key`) while **killing a random worker container with SIGKILL every ~5 seconds** and restarting it 3 seconds later.
3. Waits until nothing is pending or in flight, then compares every event id the API accepted with every id the receiver got.

**Pass = 0 lost, 0 dead-lettered, 0 signature rejections.** Duplicates are allowed (at-least-once) and counted. The report, with machine specs, is written to `results/chaos-<time>.md`; the command exits non-zero on failure.

Tune with environment variables, e.g. `EVENTS=20000 KILL_INTERVAL_SECONDS=2 docker compose --profile chaos run --rm chaos`. CI runs a 5,000-event version on every push.

## Throughput test

```bash
docker compose --profile throughput run --rm --build throughput
```

For 1, 2 and 4 workers: 20,000 deliveries are queued with the workers stopped, then N workers start and the drain is timed using the receiver's first and last arrival (worker startup excluded). The report in `results/throughput-<time>.md` includes `docker stats` taken halfway through each run, to show which container is the bottleneck when adding workers stops helping.

Where it should stop scaling: each delivery costs three writes (claim, result, attempt log). Once PostgreSQL's CPU or WAL is saturated, more workers only add lock and connection contention.

## Results

Every number here must come from a report in `results/`, together with the machine line it prints. The engine's speed depends heavily on the host (CPU cores given to Docker, disk), so a number without its machine line means nothing.

## Configuration

All settings are in `src/main/resources/application.yml` (Spring relaxed binding: `app.worker.lease` ↔ `APP_WORKER_LEASE`).

| Setting | Default | Meaning |
|---|---|---|
| `app.worker.enabled` (`WORKER_ENABLED`) | `true` | Run the delivery loop in this process. |
| `app.worker.max-concurrency` | `64` | Deliveries in flight per worker (virtual threads). |
| `app.worker.lease` | `30s` | How long a claim lasts; must exceed connect + request timeout. |
| `app.delivery.request-timeout` / `connect-timeout` | `10s` / `3s` | Per attempt. |
| `app.delivery.max-attempts` | `15` | Then `DEAD`. With the backoff below, about 1.5–3 hours. |
| `app.delivery.backoff-initial` / `backoff-max` / `backoff-multiplier` | `1s` / `1h` / `2.0` | Exponential backoff with jitter. |
| `app.delivery.per-endpoint-batch` | `20` | Fair claiming: max rows from one endpoint per batch. |
| `app.delivery.max-in-flight-per-endpoint` | `50` | Across all workers (a soft cap: concurrent claims can overshoot briefly). |
| `app.circuit-breaker.failure-threshold` | `5` | Consecutive failures that open the circuit. |
| `app.circuit-breaker.cooldown` / `max-cooldown` | `30s` / `10m` | Pause length; doubles with each further failure. |
| `app.security.allow-private-networks` | `false` | SSRF guard. Only `true` for local Docker setups. |
| `app.api.admin-token` (`ADMIN_TOKEN`) | blank | Blank disables the admin API. |

## Project layout

```
src/main/java/dev/khuzaima/webhooks/
  event/      POST /events, idempotency, fan-out
  delivery/   DeliveryQueue (all queue SQL), DeliveryWorker (loop), DeliveryProcessor,
              WebhookSender, Backoff, metrics
  signing/    WebhookSigner, WebhookVerifier, WebhookSecrets
  endpoint/   endpoint registration, secret rotation
  admin/      dead letters, replay, stats, tenants
  security/   API key + admin token checks, UrlPolicy (SSRF)
src/main/resources/db/migration/V1__create_schema.sql
src/test/java/...   unit tests + Testcontainers integration tests
mock-receiver/      MockReceiver.java + Dockerfile
tools/              LoadTool.java (chaos + throughput) + Dockerfile
docker-compose.yml, Dockerfile, .github/workflows/ci.yml
```

## Known limitations and next steps

* **At-least-once only.** Receivers must de-duplicate on `webhook-id`.
* **No per-endpoint ordering.** Would need one in-flight delivery per endpoint (or per key), at a large throughput cost.
* **Polling.** Idle workers poll every 250 ms; `LISTEN/NOTIFY` would cut idle latency.
* **Tables grow forever.** `delivery_attempts` and finished deliveries need time-based partitioning plus a retention job.
* **DNS rebinding.** The SSRF check resolves the host, but the HTTP client resolves it again; closing this fully needs an egress proxy that enforces the same rules.
* **An endpoint that stays down holds its deliveries.** While the circuit is open nothing is attempted, so they do not use up attempts. Production systems also auto-disable endpoints that have failed for days.
* **Auth is minimal.** One shared admin token, no roles, no rate limiting on ingest.
* **Throughput ceiling.** Three writes per delivery. Batching result writes, or `synchronous_commit = off` for result writes only (safe here: a lost result just means a re-send, which at-least-once already allows), are the next levers.
* **Spring Boot 3.5.16** is the last open-source 3.5 release (June 2026). Upgrading to 4.x (Jackson 3, Testcontainers 2, modular starters) is a contained follow-up.
