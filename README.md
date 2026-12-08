# Distributed Webhook Delivery Service

A fault-tolerant, at-least-once webhook delivery system built with **Java 21**, **Spring Boot 3.3.5**, **Redis 7** (Lists, Sorted Sets, Lua scripts), **PostgreSQL 16** (Flyway + JPA), and **Prometheus/Micrometer** observability.

## Key Engineering Highlights & Measured Results

| Area | Verified Behavior & Metrics |
|---|---|
| **Test Suite** | **128 unit & slice tests** (`common`: 13, `producer`: 61, `worker`: 54) passing in `mvn clean verify` |
| **Code Coverage (JaCoCo)** | **62.23% overall** (`463/744` lines): `producer` **93.3%**, `common` **80.0%**, `worker` **52.2%** |
| **Chaos / Crash Recovery** | **0 lost events** (`4/4` mid-flight 3s deliveries recovered and logged `200` in Postgres) after force-killing a worker mid-delivery (`Stop-Process -Force`); `RecoverySweep` reclaimed stranded jobs within the `60s` staleness window |
| **Front-Door Idempotency** | Atomic Redis `SET webhooks:seen:<uuid> 1 NX EX 86400` (`24h` TTL) returns `202 Accepted` on first submission, `409 Conflict` on duplicates, and rolls back the claim if `LPUSH` fails |
| **Retry & DLQ Routing** | Capped exponential backoff (`1s, 2s, 4s, 8s, 16s`) with `±20%` `ThreadLocalRandom` jitter across **6 total attempts** (`5` retries); permanent `4xx`/`3xx` dead-lettered on attempt `1`; poison pills dead-lettered immediately as `UNPARSEABLE` |
| **SSRF & Outbound Security** | `UrlSafety` resolves all DNS A/AAAA records (`InetAddress.getAllByName`), blocks private/loopback/IMDS (`169.254.169.254`)/CGNAT (`100.64.0.0/10`)/IPv6 ULA (`fc00::/7`), and leaks zero IPs in `400` responses; every outbound POST is signed per attempt with `HMAC-SHA256` (`X-Webhook-Signature: t=...,v1=...`) and bounded by a hard `10s` `WebClient` timeout |
| **Observability** | Bounded-cardinality Prometheus metrics (`MeterFilter` collapses `uri` and `client.name` on `http.client.requests*` to `"subscriber"`), 4 Redis depth gauges (`webhook.{queue,processing,retry,dlq}.depth`), domain counters (`webhook.retries.scheduled`, `webhook.dlq.entries{reason}`), and JVM thread liveness probe (`pollLoop`) |

---

## Architecture

```
                 POST /events (@Valid + UrlSafety SSRF + SET NX EX idempotency)
  Caller ────────────────────────────────────────────────────────────────────────► Producer (:8080)
                                                                                       │ LPUSH
                                                                                       ▼
                                                                               ┌───────────────┐
   ┌── RetryScheduler (1s, claim-due-retries.lua) ◄── webhooks:retry (ZSET) ───│               │
   │                                                                           │    Redis 7    │
   ├── RecoverySweep (10s, reclaim-stale-jobs.lua) ◄─ webhooks:inflight (ZSET) │               │
   │                                                                           │ webhooks:queue│
   ▼                                                                           └───────┬───────┘
  webhooks:queue ──(BRPOPLPUSH 5s)──► webhooks:processing ──► JobPoller ◄──────────────┘
                                                                │  │
                                 1. Sign & POST (10s cap) ──────┘  │ 2. Save metadata (no payload)
                                    X-Webhook-Signature            ▼
                                    X-Webhook-Event-Id      PostgreSQL 16 (delivery_attempts)
                                                                   │
                                 3. Ack (LREM 1 exact JSON) ───────┘
                                    or schedule retry / LPUSH webhooks:dlq
```

### Modules
- **`common`**: Plain library JAR (`Event`, `DeliveryJob`, `DlqEntry`, `DlqReason`, `JobCodec`, `RedisKeys`, `HmacSigner`) so producer and worker share one compile-time contract and wire format.
- **`producer`**: Spring Boot Web MVC ingest service (`:8080`) with Bean Validation, DNS-resolving SSRF gate, Redis `SET NX EX` idempotency, and `202`/`409`/`400` responses.
- **`worker`**: Background daemon (`:8081` Netty management port for probes & `/actuator/prometheus`) running `JobPoller` (non-daemon), `RetryScheduler` (daemon), and `RecoverySweep` (daemon) with ordered `SmartLifecycle` shutdown before Redis disconnects.

---

## Quick Start

### Prerequisites
- Java 21, Maven 3.9+, Docker Desktop

### 1. Configure & Start Backing Services
```powershell
cp .env.example .env          # or use generated .env
docker compose up -d          # Redis 7 (auth enabled) + Postgres 16
docker compose ps             # verify both are (healthy)
```

### 2. Build & Run All Unit Tests
```powershell
mvn clean verify
```
JaCoCo coverage reports are generated in `*/target/site/jacoco/index.html`.

### 3. Run End-to-End & Chaos Verification
Runs `producer` (`:8080`) and two `worker` instances (`:8081`, `:8082`) against Docker Redis & Postgres, verifying happy-path `200`, immediate `404` DLQ, `503` exponential backoff retries, `UNPARSEABLE` poison-pill handling, and mid-flight worker crash recovery:
```powershell
pwsh -NoProfile -ExecutionPolicy Bypass -File .\scripts\verify-phase6.ps1
```

### 4. Example API Call
```bash
# First request -> 202 Accepted
curl -i -X POST http://localhost:8080/events \
  -H "Content-Type: application/json" \
  -d '{
    "event_id": "3f2504e0-4f89-11d3-9a0c-0305e82c3301",
    "subscriber_url": "https://httpbingo.org/status/200",
    "payload": "{\"order_id\":101,\"status\":\"shipped\"}"
  }'

# Duplicate event_id within 24h -> 409 Conflict
```

---

## Design Trade-Offs & Scope Notes
- **At-least-once delivery:** Front-door `SET NX EX` stops duplicate submissions at ingest; `X-Webhook-Event-Id` lets subscribers deduplicate rare delivery-side duplicates (e.g., if a worker delivers and crashes before `LREM`).
- **Data minimization:** `delivery_attempts` stores no `payload` column—only `event_id`, `attempt_number`, nullable `status_code`, `success`, `duration_ms`, `failure_reason`, and `attempted_at`.
- **Unit vs. live tests:** `mvn clean verify` mocks Redis, Postgres, and `WebClient` so CI passes offline; end-to-end persistence, Lua atomicity, and worker-kill recovery are verified via [verify-phase6.ps1](file:///d:/BACKEND/JAVA/scripts/verify-phase6.ps1).
