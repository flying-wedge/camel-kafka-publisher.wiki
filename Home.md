# Camel Kafka Publisher — Project Wiki

Camel Kafka Publisher is a production-oriented middleware service built with
**Spring Boot 4** and **Apache Camel 4** (Java 21). It validates, enriches, and
publishes events to Apache Kafka over HTTP, while providing an authenticated
Admin Metrics Dashboard, Prometheus metrics, structured logs, health probes,
durable dead-letter handling, and Kubernetes deployment assets.

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Quick Start](#quick-start)
- [Configuration](#configuration)
- [API Reference](#api-reference)
- [Security](#security)
- [Reliability and Kafka Pipeline](#reliability-and-kafka-pipeline)
- [Observability and Admin UI](#observability-and-admin-ui)
- [Deployment](#deployment)
- [Operations Runbook](#operations-runbook)
- [Development and Testing](#development-and-testing)
- [Project Structure](#project-structure)
- [Known Limitations](#known-limitations)
- [Documentation Index](#documentation-index)

---

## Overview

### What the service does

1. Accepts single or batched event publication requests over HTTP.
2. Validates the request, topic allowlist, payload size, and idempotency key.
3. Enriches the event with correlation ID, timestamp, event type, and metadata.
4. Routes it through an Apache Camel route using a fixed Kafka endpoint and the
   `KafkaConstants.OVERRIDE_TOPIC` header.
5. Records latency, success/failure, and throughput metrics.
6. Routes failed deliveries to a dead-letter route with a durable local fallback
   when the configured DLQ endpoint is unavailable.
7. Exposes operational telemetry through a separate management port, a public
   landing page, and an admin-only dashboard.

### Key features

- **Event publishing API** — single and batch JSON publication with validation.
- **Apache Camel routing** — header enrichment, JSON marshalling, metrics
  interceptors, retries, and DLQ handling.
- **Targeted Kafka delivery** — per-request topic selection guarded by an
  allowlist; the topic is never interpolated into a Camel endpoint URI.
- **Optional log-only Kafka consumer** — disabled by default.
- **Reliability controls** — circuit breaker, publish bulkhead, batch budget,
  delivery timeouts, optional idempotency keys, and DLQ replay.
- **Security hardening** — split stateless machine API and session/CSRF browser
  UI, login lockout, spoof-resistant rate limiting, body limits, strict headers,
  optional OIDC resource server, and fail-closed production credentials.
- **Observability** — structured JSON logs, correlation IDs, Micrometer /
  Prometheus metrics, cached health indicators, startup preflight, OTLP tracing
  profile, Prometheus alerts, and a Grafana dashboard.
- **Admin dashboard** — live KPIs, charts, event distribution, test publisher
  console, recent event table, and component health.
- **Operations-ready delivery** — multi-stage hardened container image, Docker
  Compose stack, Kubernetes manifests, NetworkPolicy, HPA, PDB, ServiceMonitor,
  SBOM, and CI security gates.

---

## Architecture

```text
                         ┌──────────────────────────────────────┐
                         │         Client Applications          │
                         └──────────────────┬───────────────────┘
                                            │ HTTP REST
                                            ▼
                         ┌──────────────────────────────────────┐
                         │   Spring Boot Web & Security Layer   │
                         │   (Role-Based Access Control)        │
                         └──────────────────┬───────────────────┘
                                            │
                                            ▼
┌────────────────────────────────────────────────────────────────────────────┐
│                     Apache Camel 4 Middleware Pipeline                     │
│                                                                            │
│  direct:publish-to-kafka                                                   │
│    ├─ Header enrichment (correlation ID, event type, timestamp, key)       │
│    ├─ Payload serialization (Jackson JSON)                                 │
│    ├─ Fixed Kafka endpoint + validated OVERRIDE_TOPIC header               │
│    ├─ Latency and metric interceptors                                      │
│    └─ Error handling / DLQ route (direct:kafka-dlq)                        │
└────────────────────────────────────┬───────────────────────────────────────┘
                                     │ Kafka protocol
                                     ▼
                         ┌──────────────────────────────────────┐
                         │            Apache Kafka              │
                         └──────────────────┬───────────────────┘
                                            ▲
                                            │ Query and observe
┌───────────────────────────────────────────┴────────────────────────────────┐
│                      Admin Metrics Portal (/admin)                         │
│  KPI cards • Event/topic charts • Test publisher • Live event table        │
│  Restricted to authenticated ROLE_ADMIN users                              │
└────────────────────────────────────────────────────────────────────────────┘
```

### Runtime components

| Component | Responsibility | Path |
| :--- | :--- | :--- |
| Security layer | Two filter chains: stateless `/api/**` (Basic or OIDC) and session/CSRF browser chain | `config/SecurityConfig.java` |
| Event API | Single and batch publishing endpoints | `controller/EventPublishingController.java` |
| Publishing service | Validation, idempotency, circuit breaker, bulkhead, batch execution | `service/EventPublisherService.java` |
| Camel producer route | Enrichment, JSON marshalling, fixed Kafka endpoint, DLQ dispatch | `route/KafkaProducerRoute.java` |
| Camel consumer route | Optional log-only topic consumer | `route/KafkaConsumerRoute.java` |
| Dead-letter service | DLQ fallback files, retention, listing, and replay | `service/DeadLetterService.java` |
| Metrics and observability | In-memory metrics, Micrometer registry, snapshots, health | `service/`, `observability/`, `health/` |
| Admin UI | Server-rendered dashboard and browser API | `templates/`, `static/`, `controller/Admin*` |

---

## Quick Start

### Prerequisites

- Java 21 (required by the build; Maven Enforcer rejects older versions)
- Docker (for Testcontainers and the local Compose stack)
- GNU Make (optional convenience targets)

The Maven Wrapper pins Maven 3.9.9 and verifies its checksum; no global Maven
installation is required.

### Run the full local stack with Docker Compose

```bash
docker compose up --build
# or:
make up
```

The stack starts Kafka (KRaft), topic initialization, the application, and
Prometheus.

| Service | URL |
| :--- | :--- |
| Application / landing page | `http://localhost:8080` |
| Admin dashboard | `http://localhost:8080/admin` |
| Login page | `http://localhost:8080/login` |
| Management / Actuator | `http://127.0.0.1:8081` |
| Prometheus UI | `http://127.0.0.1:9090` |
| Kafka (host listener) | `localhost:9092` |

Run the end-to-end smoke test and tear down the stack:

```bash
make smoke
make down
```

### Run locally against a broker

```bash
set -a
source .env.example
set +a
./mvnw spring-boot:run -Dspring-boot.run.profiles=local
```

> The `local` profile must be activated explicitly. Its default credentials
> live only in `application-local.yml`; a bare run without a profile fails
> closed instead of using `admin/admin123`.

### Local-only credentials

| User | Password | Roles | Access |
| :--- | :--- | :--- | :--- |
| `admin` | `admin123` | `ROLE_ADMIN`, `ROLE_USER` | Dashboard, admin API, event API |
| `user` | `user123` | `ROLE_USER` | Event API |

These credentials are **local profile only** and must never be used in
production.

### First publish request

```bash
curl -sS -u admin:admin123 \
  -H 'Content-Type: application/json' \
  -H 'X-Correlation-ID: demo-001' \
  -d '{
    "eventType": "ORDER_CREATED",
    "topic": "events.orders",
    "key": "ORD-10023",
    "source": "checkout-service",
    "payload": {
      "orderId": "ORD-10023",
      "amount": 149.99,
      "currency": "USD"
    },
    "metadata": {
      "region": "us-east-1",
      "version": "1.0"
    }
  }' \
  http://localhost:8080/api/v1/events/publish
```

Example response:

```json
{
  "correlationId": "demo-001",
  "status": "SUCCESS",
  "message": "Event published successfully to Kafka via Camel middleware",
  "topic": "events.orders",
  "eventType": "ORDER_CREATED",
  "timestamp": 1795829100000,
  "durationMs": 4
}
```

### Swagger / OpenAPI

API documentation is **disabled by default** and enabled only by the
`local`/`dev` profiles:

- Swagger UI: `http://localhost:8080/swagger-ui.html`
- OpenAPI JSON: `http://localhost:8080/v3/api-docs`
- OpenAPI YAML: `http://localhost:8080/v3/api-docs.yaml`

Never enable Swagger UI or OpenAPI in production.

---

## Configuration

Runtime configuration is defined in
`src/main/resources/application.yml` and can be overridden with environment
variables. `.env.example` contains the full list of supported variables and
their local defaults.

### Spring profiles

| Profile | Purpose | Notable behavior |
| :--- | :--- | :--- |
| `local` | Local development and Compose | Local credentials, Swagger/OpenAPI enabled, health details visible, metric reset allowed, plain-HTTP session cookie, DLQ endpoint is a log endpoint |
| `prod` | Production deployment | Requires explicit strong credentials, Swagger disabled, metric reset disabled, rate limiting enabled, Kafka startup preflight enabled, SASL_SSL + SCRAM-SHA-512 defaults, Kafka DLQ topic, `__Host-CKSESSION` secure cookie |
| `tracing` | Optional tracing overlay | Enables OTLP export via `OTEL_EXPORTER_OTLP_ENDPOINT` (default sampling 10%) |
| `plain` | Optional log formatting overlay | With `local`: human-readable console logs instead of JSON |
| none | Fails closed | No users/passwords configured; startup validation rejects blank or weak credentials |

Example:

```bash
SPRING_PROFILES_ACTIVE=prod,tracing ./mvnw spring-boot:run
```

### Core configuration groups

#### Server and management

| Variable | Default | Description |
| :--- | :--- | :--- |
| `SERVER_PORT` | `8080` | Public application port |
| `MANAGEMENT_PORT` | `8081` | Dedicated Actuator/Prometheus port; never expose through public ingress |
| `SERVER_SHUTDOWN` | `graceful` | Graceful shutdown mode |
| `SHUTDOWN_TIMEOUT` | `35s` | Spring shutdown phase timeout |
| `MANAGEMENT_ENDPOINTS` | `health,info,metrics,prometheus` | Actuator endpoints exposed on the management port |
| `MANAGEMENT_HEALTH_PROBES` | `true` | Enables `/actuator/health/liveness` and `/readiness` |
| `TRUSTED_PROXY_RANGES` | empty | Comma-separated trusted proxy CIDRs for `X-Forwarded-For`; empty ignores the header |
| `TRUSTED_PROXY_REGEX` | empty | Tomcat internal-proxies regex aligned with the trusted ranges |

#### Kafka and Camel

| Variable | Default | Description |
| :--- | :--- | :--- |
| `KAFKA_BROKERS` | `localhost:9092` | Kafka bootstrap servers |
| `DEFAULT_TOPIC` | `events.general` | Fallback topic when a request omits `topic` |
| `KAFKA_DLQ_TOPIC` | `events.dlq` | DLQ topic in the `prod` profile |
| `KAFKA_DLQ_ENDPOINT` | `log:dead-letter-queue?...` | DLQ endpoint in non-prod profiles; `prod` uses `kafka:${KAFKA_DLQ_TOPIC}` |
| `KAFKA_RETRIES` | `3` | Kafka producer retries |
| `KAFKA_ACKS` | `all` | Producer required acks |
| `KAFKA_CLIENT_ID` | `camel-kafka-producer` | Kafka client ID |
| `KAFKA_COMPRESSION_TYPE` | `snappy` | Producer compression |
| `KAFKA_ENABLE_IDEMPOTENCE` | `true` | Kafka producer idempotence |
| `KAFKA_MAX_IN_FLIGHT` | `5` | Max in-flight requests per connection |
| `KAFKA_DELIVERY_TIMEOUT_MS` | `30000` | Delivery timeout, below ingress proxy timeout |
| `KAFKA_REQUEST_TIMEOUT_MS` | `20000` | Kafka request timeout |
| `KAFKA_MAX_BLOCK_MS` | `10000` | Max wait for metadata when the broker is unavailable |
| `KAFKA_HEALTH_TIMEOUT_MS` | `3000` | Health/preflight Kafka access timeout |
| `KAFKA_PREFLIGHT_ENABLED` | `false` (prod: `true`) | Startup check that default and DLQ topics exist and are accessible |
| `KAFKA_CONSUMER_ENABLED` | `false` | Enables the optional log-only consumer route |
| `KAFKA_CONSUMER_TOPIC` | `events.consumer` | Consumer topic |
| `KAFKA_CONSUMER_GROUP` | `camel-kafka-consumer` | Consumer group |
| `KAFKA_CONSUMER_AUTO_OFFSET_RESET` | `earliest` | Consumer offset reset policy |

#### Publishing limits and reliability

| Variable | Default | Description |
| :--- | :--- | :--- |
| `ALLOWED_TOPIC_PATTERN` | `^[A-Za-z0-9._-]{1,249}$` | Topic allowlist (local profile) |
| `KAFKA_ALLOWED_TOPIC_PATTERN` | `^[A-Za-z0-9._-]{1,249}$` | Topic allowlist (production profile); keep aligned with `ALLOWED_TOPIC_PATTERN` |
| `MAX_BATCH_SIZE` | `100` | Maximum events per batch request |
| `KAFKA_MAX_REDELIVERIES` | `0` | Camel redelivery attempts |
| `KAFKA_REDELIVERY_DELAY_MS` | `500` | Initial redelivery delay |
| `KAFKA_REDELIVERY_BACKOFF_MULTIPLIER` | `2.0` | Redelivery backoff multiplier |
| `PUBLISH_BATCH_BUDGET_MS` | `45000` | Wall-clock budget for a batch |
| `PUBLISH_MAX_CONCURRENT` | `16` | Concurrent publish bulkhead size |
| `PUBLISH_BULKHEAD_WAIT_MS` | `0` | Wait time before a saturated bulkhead rejects |
| `PUBLISH_CIRCUIT_FAILURES` | `5` | Consecutive failures before opening the circuit |
| `PUBLISH_CIRCUIT_OPEN_MS` | `30000` | Circuit open duration before retrying |
| `IDEMPOTENCY_ENABLED` | `true` | Enables idempotency key suppression |
| `IDEMPOTENCY_TTL_MS` | `86400000` | Idempotency entry TTL (24 hours) |
| `IDEMPOTENCY_MAX_ENTRIES` | `10000` | Maximum in-memory idempotency entries |
| `DLQ_FALLBACK_ENABLED` | `true` | Enables local fallback persistence |
| `DLQ_FALLBACK_DIR` | `data/dlq` | Fallback directory |
| `DLQ_MAX_RETRIES` | `0` | DLQ endpoint retries |
| `DLQ_MAX_FILES_PER_DAY` | `10` (`24` in `.env.example`) | Hourly fallback file cap |
| `DLQ_RETENTION_DAYS` | `7` | Fallback retention |
| `DLQ_PAYLOAD_EXPOSURE` | `truncate` | Admin list payload policy: `full`, `truncate`, `redact` |
| `DLQ_MAX_PAYLOAD_CHARS` | `512` | Maximum characters shown when truncating |

#### Request protection and security

| Variable | Default | Description |
| :--- | :--- | :--- |
| `RATE_LIMIT_ENABLED` | `true` | Enables per-client request rate limiting |
| `RATE_LIMIT_PER_MINUTE` | `600` | Requests per minute per client |
| `MAX_REQUEST_BYTES` | `1048576` | Maximum request body size (1 MiB) |
| `ALLOW_METRICS_RESET` | `false` (`true` in `local`) | Allows resetting in-memory metrics |
| `LOGIN_MAX_ATTEMPTS` | `5` | Failed login attempts before lockout |
| `LOGIN_LOCKOUT_MS` | `900000` | Lockout duration (15 minutes) |
| `LOGIN_ATTEMPT_WINDOW_MS` | `300000` | Failure counting window (5 minutes) |
| `APP_SECURITY_ADMIN_USERNAME` / `_PASSWORD` / `_ROLES` | local only: `admin` / `admin123` / `ADMIN,USER` | Admin account |
| `APP_SECURITY_USER_USERNAME` / `_PASSWORD` / `_ROLES` | local only: `user` / `user123` / `USER` | Standard user account |
| `OIDC_ENABLED` | `false` | Enables OIDC bearer-token auth on the machine API |
| `OIDC_ISSUER_URI` | `https://issuer.invalid` | Token issuer |
| `OIDC_JWK_SET_URI` | empty | Optional explicit JWK set URI |
| `OIDC_AUDIENCES` | empty | Required audience values |
| `OIDC_AUTHORITIES_CLAIM` | `scope` | Claim used to derive authorities |
| `OIDC_AUTHORITY_PREFIX` | `ROLE_` | Prefix applied to authorities |
| `SESSION_COOKIE_SAME_SITE` | `lax` | Session cookie SameSite policy |
| `SESSION_COOKIE_SECURE` | `true` (`false` in `local`) | Secure session cookie flag |
| `SESSION_TIMEOUT` | `30m` | Dashboard session timeout |

Outside `local`/`dev`, supply strong credentials from a secret manager.
Startup fails for blank, well-known default, or shorter-than-12-character
passwords.

#### Observability, OpenAPI, and application metadata

| Variable | Default | Description |
| :--- | :--- | :--- |
| `APP_NAME` | `camel-kafka-publisher` | Application name |
| `APP_VERSION` | project version | Application version |
| `APP_ENV` | `local` (`prod` in production profile) | Environment label |
| `APP_BASE_URL` | `/` | OpenAPI server URL |
| `OBSERVABILITY_CACHE_MS` | `1000` (`2000` in `prod`) | Snapshot cache TTL |
| `UI_REFRESH_INTERVAL_MS` | `3000` (`5000` in `prod`) | Dashboard refresh interval |
| `SPRINGDOC_ENABLED` | `false` (`true` in `local`) | Enables Swagger UI and OpenAPI |
| `LOG_LEVEL_ROOT` / `LOG_LEVEL_APP` / `LOG_LEVEL_CAMEL` / `LOG_LEVEL_AUDIT` | `INFO` | Log levels |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://localhost:4318/v1/traces` | OTLP endpoint for the `tracing` profile |
| `OTEL_SAMPLING_PROBABILITY` | `0.1` | Tracing sample rate |

#### Production Kafka security

The `prod` profile defaults to `SASL_SSL` with `SCRAM-SHA-512`:

| Variable | Description |
| :--- | :--- |
| `KAFKA_SECURITY_PROTOCOL` | Defaults to `SASL_SSL` |
| `KAFKA_SASL_MECHANISM` | Defaults to `SCRAM-SHA-512` |
| `KAFKA_SASL_JAAS_CONFIG` | Required JAAS configuration; supply from a secret store |

---

## API Reference

### Authentication boundaries

| Boundary | Paths | Mechanism |
| :--- | :--- | :--- |
| Machine API | `/api/v1/events/**`, `/api/v1/admin/**` | Stateless HTTP Basic by default, or OIDC bearer tokens when `OIDC_ENABLED=true`; no cookies, no CSRF |
| Browser UI | `/admin/**`, `/admin/api/**` | Form login session cookie + CSRF token on state-changing requests |
| Public | `/api/v1/observability/health`, `/`, `/login`, static assets, SEO endpoints | Unauthenticated |

Authorization rules:

- Event endpoints require `ROLE_USER` or `ROLE_ADMIN`.
- Admin API endpoints under `/api/v1/admin/**` require `ROLE_ADMIN`.
- The browser dashboard requires an authenticated `ROLE_ADMIN` user.

### `POST /api/v1/events/publish`

Publishes a single event.

**Headers**

| Header | Required | Notes |
| :--- | :--- | :--- |
| `Content-Type` | yes | `application/json` |
| `Authorization` | yes | Basic or Bearer credentials |
| `X-Correlation-ID` | no | Validated against `^[A-Za-z0-9._:-]{1,128}$`; a UUID is generated if omitted and echoed on the response |

**Request body**

| Field | Type | Required | Constraints |
| :--- | :--- | :--- | :--- |
| `eventType` | string | yes | Non-blank, max 100, `^[A-Za-z0-9._:-]+$` |
| `topic` | string | no | Max 249, `^[A-Za-z0-9._-]{1,249}$`, must also match the configured allowlist; defaults to `DEFAULT_TOPIC` |
| `key` | string | no | Max 256, `^[A-Za-z0-9._:@/-]*$`; used as Kafka partition key |
| `payload` | JSON value | yes | Non-null; non-string bodies are JSON-marshalled by Camel |
| `source` | string | no | Max 100, `^[A-Za-z0-9._:-]*$` |
| `metadata` | string map | no | Max 20 entries; keys max 64 matching `^[A-Za-z0-9._-]+$`, values non-null max 256; promoted to `X-Meta-*` Camel headers |
| `idempotencyKey` | string | no | Max 128, `^[A-Za-z0-9._:-]+$`; duplicate retries within the TTL are suppressed |

**Success response (`200 OK`)**

```json
{
  "correlationId": "48b6c0e8-090d-45db-9a8d-2947b5ea4420",
  "status": "SUCCESS",
  "message": "Event published successfully to Kafka via Camel middleware",
  "topic": "events.orders",
  "eventType": "ORDER_CREATED",
  "timestamp": 1795829100000,
  "durationMs": 4
}
```

A suppressed duplicate returns `status: "SUCCESS"` with
`"duplicate": true` and the message
`"Duplicate event suppressed by idempotency key"`.

**Failure response**

Failures return a `PublishResponse` with `status: "FAILED"` and a stable
`errorCode`. Internal exception details are never exposed; causes are logged
with the correlation ID.

| `errorCode` | HTTP status | Meaning |
| :--- | :--- | :--- |
| `invalid_request` | `400` | Request failed validation or could not be processed |
| `topic_not_allowed` | `400` | Topic is not permitted by the configured allowlist |
| `idempotency_in_progress` | `409` | Another request with the same idempotency key is still in flight |
| `batch_timeout` | `408` | Batch exceeded its wall-clock budget |
| `delivery_failed` | `503` | Camel or Kafka rejected the event |
| `circuit_open` | `503` + `Retry-After` | Publishing circuit is open after repeated delivery failures |
| `server_busy` | `503` + `Retry-After` | Publishing bulkhead is saturated |

Additional platform responses:

| Status | Condition |
| :--- | :--- |
| `401` | Missing or invalid machine credentials |
| `403` | Authenticated user lacks the required role |
| `413` | Request body exceeds `MAX_REQUEST_BYTES`, or batch exceeds `MAX_BATCH_SIZE` |
| `429` | Rate limit exceeded or authentication throttled; includes `X-RateLimit-Limit`, `X-RateLimit-Remaining`, and/or `Retry-After` |

### `POST /api/v1/events/publish/batch`

Accepts a JSON array of publish requests using the same schema as the
single-event endpoint and returns one `PublishResponse` per request, in request
order.

- Individual failures do not stop the remaining entries.
- `MAX_BATCH_SIZE` caps the array; exceeding it returns `413`.
- Null elements in the array return `400`.
- A fully successful batch returns `200`.
- A partially failed batch returns `207 Multi-Status` with per-item results.
- A fully failed batch returns the HTTP status of the first failure.
- The batch shares the total processing budget `PUBLISH_BATCH_BUDGET_MS`.

```bash
curl -sS -u user:user123 \
  -H 'Content-Type: application/json' \
  -d '[
    {"eventType":"ORDER_CREATED","topic":"events.orders","key":"ORD-1","payload":{"id":"ORD-1"}},
    {"eventType":"PAYMENT_AUTHORIZED","topic":"events.payments","key":"PAY-1","payload":{"id":"PAY-1"}}
  ]' \
  http://localhost:8080/api/v1/events/publish/batch
```

### `GET /api/v1/admin/metrics`

Requires `ROLE_ADMIN`. Returns aggregated message-processing statistics:
totals, success/failure counts, success/failure percentages, throughput,
average/min/max/P95 latency, event-type and topic breakdowns, and recent
processed messages.

### `POST /api/v1/admin/metrics/reset`

Requires `ROLE_ADMIN` and `ALLOW_METRICS_RESET=true`. Resets in-memory message
counters, latency distributions, and recent history. In the `prod` profile this
is disabled and the endpoint returns `403`.

### `GET /api/v1/admin/dlq?limit=100`

Requires `ROLE_ADMIN`. Lists retained dead-letter fallback entries. The
returned payload representation follows `DLQ_PAYLOAD_EXPOSURE`
(`truncate`/`redact`/`full`) and `DLQ_MAX_PAYLOAD_CHARS`.

### `POST /api/v1/admin/dlq/replay?limit=100`

Requires `ROLE_ADMIN`. Replays fallback entries through the publishing route,
preserving the original topic and partition key. Replay always uses the
original stored payload even when listing redacts or truncates it. Replay is
serialized, oldest-file-first, and removes only entries that were actually
published.

### `GET /api/v1/admin/observability`

Requires `ROLE_ADMIN`. Returns the consolidated runtime snapshot:

- JVM uptime, heap/non-heap memory, thread and GC counts
- HTTP request totals, error totals, average latency, and status breakdown
- Message pipeline counters and latencies
- Camel context status and route count
- Kafka broker configuration
- Component health entries (including route and Kafka connectivity health)

### `GET /api/v1/observability/health`

Public, unauthenticated minimal projection for load balancers and probes:

```json
{
  "status": "UP",
  "application": "camel-kafka-publisher",
  "version": "1.0.0-SNAPSHOT",
  "uptimeSeconds": 123,
  "timestamp": "2026-01-01T00:00:00Z"
}
```

Status is `UP` when Camel is started, otherwise `DEGRADED`.

### Browser dashboard API (`/admin/api/**`)

These endpoints are session-authenticated with CSRF protection and are hidden
from the OpenAPI document:

| Method | Path | Purpose |
| :--- | :--- | :--- |
| `GET` | `/admin/api/metrics` | Dashboard metrics |
| `GET` | `/admin/api/observability` | Full observability snapshot |
| `POST` | `/admin/api/publish` | Publish an event from the test console |
| `POST` | `/admin/api/metrics/reset` | Reset in-memory metrics (if allowed) |
| `GET` | `/admin/api/dlq` | List DLQ fallback entries |
| `POST` | `/admin/api/dlq/replay` | Replay DLQ fallback entries |

JavaScript reads the CSRF token from page meta tags and sends it in the
`X-CSRF-TOKEN` header. Credentials are never embedded in the page or
JavaScript.

### Health and management endpoints

Served on the dedicated management port (`8081` by default), which must not be
routed through the public ingress:

| Endpoint | Purpose |
| :--- | :--- |
| `GET /actuator/health` | Overall health (`show-details: never` outside local) |
| `GET /actuator/health/liveness` | Liveness state |
| `GET /actuator/health/readiness` | Readiness state, `camelKafka`, and cached `kafkaConnectivity` |
| `GET /actuator/info` | Application info |
| `GET /actuator/metrics` | Micrometer metrics |
| `GET /actuator/prometheus` | Prometheus scrape endpoint |

---

## Security

### Two security boundaries

1. **Machine API (`/api/**`)** — stateless HTTP Basic by default (BCrypt-hashed
   in-memory users), or OIDC JWT bearer tokens when `OIDC_ENABLED=true`. CSRF
   is disabled because no cookies are used. API authentication failures use a
   separate lockout namespace from dashboard logins.
2. **Browser UI (`/admin/**`, `/admin/api/**`)** — form login with a session
   cookie and CSRF protection on state-changing requests. Dashboard data is
   rendered with DOM text nodes and `textContent`, never `innerHTML`.

### Hardening summary

| Area | Control |
| :--- | :--- |
| Management isolation | Actuator/Prometheus on port `8081`, excluded from ingress, restricted by NetworkPolicy, `show-details: never` outside local |
| Credential safety | Defaults exist only in `application-local.yml`; startup validation rejects blank, well-known, or short production passwords; login hint local-only |
| Rate limiting | Client identity derived from the rightmost untrusted hop of `X-Forwarded-For` using `TRUSTED_PROXY_RANGES`; bounded per-client window cache |
| Body limits | Counting request wrapper enforces `MAX_REQUEST_BYTES` even for forged `Content-Length` or chunked bodies; overflow returns `413` |
| CSRF | Enabled for session-authenticated browser endpoints; not applicable to stateless machine API |
| Login protection | Per-username and per-address failure windows, lockout with `Retry-After`, audit events; optional OIDC resource server |
| Error hygiene | Stable error codes and generic messages; internal causes logged with correlation ID only |
| Input validation | Bounded event type, topic, key, source, metadata, and idempotency key |
| Metric cardinality | Bounded HTTP URI labels; event/topic distributions capped (50 keys plus `__other__`); bounded recent history |
| Topic safety | Strict allowlist by default; fixed Kafka endpoint plus `OVERRIDE_TOPIC` header; no URI interpolation |
| Browser hardening | Swagger/OpenAPI disabled outside local/dev; strict CSP without `style-src 'unsafe-inline'`; external CSS; sensitive partition keys not logged at INFO; HSTS, Permissions-Policy, COOP/COEP/CORP headers |
| Secrets and supply chain | External secret manager in Kubernetes; gitleaks, OSV/Dependency-Check/Trivy, CodeQL, Semgrep, SBOM, and digest-pinned images in CI |

### OIDC (optional)

Enable OIDC for the machine API with:

```bash
OIDC_ENABLED=true
OIDC_ISSUER_URI=https://idp.example.com
OIDC_JWK_SET_URI=https://idp.example.com/.well-known/jwks.json  # optional
OIDC_AUDIENCES=camel-api
OIDC_AUTHORITIES_CLAIM=scope
OIDC_AUTHORITY_PREFIX=ROLE_
```

Startup fails if OIDC is enabled with missing/invalid issuer or audience
settings. OIDC protects the machine API only; the browser dashboard still uses
the local user store. Put the dashboard behind ingress SSO/VPN or add an OAuth2
client login flow if browser SSO is required.

### Reporting a vulnerability

Do not open a public issue for suspected vulnerabilities. Report privately via
GitHub Security Advisories: repository **Security** tab → **Report a
vulnerability**, or
<https://github.com/flying-wedge/camel-kafka-publisher/security/advisories/new>.
See `SECURITY.md` for the full policy.

---

## Reliability and Kafka Pipeline

### Publishing flow

```text
HTTP request
  → Bean validation (PublishRequest)
  → EventPublisherService
      • topic resolution + allowlist validation
      • idempotency check (optional key)
      • bulkhead admission
      • circuit breaker check
      • Camel ProducerTemplate → direct:publish-to-kafka
  → KafkaProducerRoute
      • correlation ID resolution
      • topic set on KafkaConstants.TOPIC + OVERRIDE_TOPIC
      • JSON marshalling for non-string/byte[] payloads
      • fixed endpoint: kafka:{{app.kafka.default-topic}}?brokers=...
      • metrics recording
  → Kafka broker
  → on exception: redelivery policy, failure metric, DLQ copy
  → DLQ route direct:kafka-dlq
      • configured DLQ endpoint
      • fallback file persistence if DLQ delivery also fails
  → response with status, errorCode, correlationId, durationMs
```

### Topic selection and safety

- The target topic is chosen from `PublishRequest.topic` or falls back to
  `DEFAULT_TOPIC`.
- Both the HTTP service and Camel route use the same `TopicValidator`.
- The topic must match the configured allowlist pattern (strict
  Kafka-safe characters by default).
- The Kafka producer endpoint is fixed; the validated topic travels in the
  `KafkaConstants.OVERRIDE_TOPIC` header, preventing endpoint-option injection
  and unbounded dynamic-endpoint caches.

### Idempotency

- Supply an optional `idempotencyKey` with a publish request.
- Enabled by default with an in-memory bounded TTL store
  (`IDEMPOTENCY_TTL_MS`, `IDEMPOTENCY_MAX_ENTRIES`).
- Duplicate retries return a success response with `duplicate: true`.
- Two concurrent requests with the same key return
  `409 idempotency_in_progress`.
- Delivery semantics are **at-least-once**; exactly-once is not claimed.
- The store is pluggable (`IdempotencyStore`), but the default is per replica.

### Circuit breaker, bulkhead, and timeouts

- Consecutive delivery failures open the publishing circuit
  (`PUBLISH_CIRCUIT_FAILURES`, `PUBLISH_CIRCUIT_OPEN_MS`).
- While open, publishes fail fast with `503 circuit_open` and a `Retry-After`
  header.
- A bounded semaphore (`PUBLISH_MAX_CONCURRENT`) limits concurrent publishes;
  saturation returns `503 server_busy`.
- Batches share a wall-clock budget (`PUBLISH_BATCH_BUDGET_MS`).
- Kafka delivery timeout defaults to 30 seconds, below the 55-second ingress
  timeout.

### Dead-letter queue and fallback

- Failed publishes are copied to the Camel DLQ route without disturbing the
  caller-visible exception.
- In production, the DLQ endpoint is the Kafka topic `events.dlq`.
- In local development, the DLQ endpoint is a log endpoint.
- If the configured DLQ endpoint is unavailable, the exchange is appended to an
  hourly fallback file under `DLQ_FALLBACK_DIR`.
- Fallback files are subject to retention (`DLQ_RETENTION_DAYS`) and hourly file
  caps (`DLQ_MAX_FILES_PER_DAY`).
- Payloads are stored base64-encoded (transport encoding, not encryption).
- Admin list responses honor `DLQ_PAYLOAD_EXPOSURE`; replay always publishes
  the original stored payload.
- Metrics `camel_kafka_dlq_fallback_total` and `camel_kafka_dlq_lost_total` and
  Prometheus alerts cover fallback use and data loss.

### Optional log-only consumer

Set `KAFKA_CONSUMER_ENABLED=true` to read `KAFKA_CONSUMER_TOPIC` (default
`events.consumer`) with group `KAFKA_CONSUMER_GROUP` (default
`camel-kafka-consumer`). Each message is logged at INFO with correlation ID,
topic, partition, offset, and a sanitized/truncated payload. It performs no
publishing, processing, or metrics recording. It is disabled by default so no
consumer group is created unexpectedly.

### Graceful shutdown

- Spring drains for 35 seconds by default (`SHUTDOWN_TIMEOUT`).
- Kafka delivery times out at 30 seconds.
- Kubernetes allows a 60-second termination grace period with a 10-second
  `preStop` delay, so in-flight sends can complete.

---

## Observability and Admin UI

### Logs and correlation IDs

- `logback-spring.xml` emits structured JSON logs with `application`,
  `version`, `environment`, `correlationId`, logger, thread, level, and
  timestamp.
- Run with `--spring.profiles.active=local,plain` for human-readable console
  logs.
- Incoming `X-Correlation-ID` headers are validated and reused; otherwise a
  UUID is generated. The ID is echoed in the response and propagated to Camel
  via MDC and Kafka headers.
- Security audit events use the `security.audit` logger.
- Sensitive values are sanitized by `SensitiveDataSanitizer` in previews/logs.

### Metrics and Prometheus

Exported on `http://<host>:8081/actuator/prometheus`:

| Metric family | Description |
| :--- | :--- |
| `camel_kafka_messages_total` | Total messages processed |
| `camel_kafka_messages_succeeded_total` | Successful publications |
| `camel_kafka_messages_failed_total` | Failed publications |
| `camel_kafka_publish_duration_seconds` | Publish latency histogram |
| `camel_kafka_dlq_fallback_total` | Dead letters persisted to the fallback store |
| `camel_kafka_dlq_lost_total` | Dead letters that could not be persisted |
| `publishing_circuits_open` | Gauge: `1` while the publishing circuit is open |
| `http_requests_total` | HTTP requests by method, bounded URI, and status |
| `http_requests_duration` | HTTP request latency |
| `security_login_failures_total` | Authentication failures |

Prometheus configuration and alert rules live in `deploy/prometheus/`. Alerts
cover service availability, publish failure rate, P95 publish latency, DLQ
fallback use, DLQ data loss, elevated login failures, open publishing circuit,
and HTTP 5xx rate. A Grafana SLO dashboard is at
`deploy/grafana/dashboard.json`.

### Health checks

- `camelKafka` health checks every Camel route status.
- `kafkaConnectivity` caches Kafka `describeCluster` results for a short TTL
  (`KAFKA_HEALTH_CACHE_MS`).
- Readiness includes readiness state, `camelKafka`, and `kafkaConnectivity`.
- Liveness checks only `livenessState`, keeping process liveness separate from
  Kafka availability.
- Startup preflight (`KAFKA_PREFLIGHT_ENABLED`, enabled in `prod`) verifies
  that the default and DLQ topics exist and are visible with the configured
  ACLs using the same typed Kafka client settings as the producer.

### Tracing

Activate the `tracing` profile (`SPRING_PROFILES_ACTIVE=prod,tracing`) to enable
OpenTelemetry OTLP export. Export is best-effort and sampled (10% by default);
export failures never block publishing.

### Admin dashboard

Open `http://localhost:8080/admin` (or `/admin/dashboard`) and sign in with an
admin account.

Features:

1. **Live KPI cards** — total processed, success/failure rates, throughput, and
   average/min/max/P95 latency.
2. **Chart.js visualizations** — event-type distribution (doughnut) and
   messages per topic (bar).
3. **Interactive test publisher console** — compose and send sample events
   through Camel into Kafka with pre-built templates (orders, payments, user
   registrations, inventory alerts); KPIs update live.
4. **Live event stream table** — correlation IDs, durations, keys, topics, and
   delivery statuses, with configurable auto-refresh.
5. **Runtime operations view** — JVM uptime, heap, threads, GC, HTTP traffic,
   Camel state, Kafka brokers, component health, and DLQ inspection/replay.
6. **Responsive UI** — phone/tablet/desktop layouts, horizontal table
   scrolling, accessible touch targets, and reduced-motion support.

The public landing page ships canonical, Open Graph, Twitter, and JSON-LD
metadata. `/robots.txt`, `/sitemap.xml`, and `/llms.txt` describe the public
surface, while admin pages send `noindex` metadata and an `X-Robots-Tag`
header.

---

## Deployment

### Container image

```bash
docker build -t camel-kafka-publisher:1.0.0 .
```

The image:

- Is multi-stage with digest-pinned builder and runtime bases
- Runs as non-root UID/GID `999`
- Uses `MaxRAMPercentage=65` and exits on `OutOfMemoryError`
- Defines a readiness `HEALTHCHECK` against `/actuator/health/readiness` on
  port `8081`
- Carries OCI labels
- Applies Ubuntu security updates at build time

For production, pin the runtime image by immutable digest and refresh it when
upstream publishes base-image fixes.

### Docker Compose

`compose.yaml` starts:

- **kafka** — KRaft broker, digest-pinned, host listener on `127.0.0.1:9092`
- **kafka-init** — creates `events.general`, `events.orders`,
  `events.payments`, `events.inventory`, `events.users`, and `events.dlq`
- **app** — application with `local` profile; ports bound to loopback
- **prometheus** — digest-pinned, scrapes `app:8081`

Management is published only on `127.0.0.1:8081` and must never be exposed
through a public ingress.

Make targets:

| Target | Purpose |
| :--- | :--- |
| `make verify` | Full Maven verification pipeline |
| `make build` | Build the container image |
| `make up` | Start local Kafka, app, and Prometheus |
| `make smoke` | Run end-to-end smoke test (`scripts/smoke-test.sh`) |
| `make chaos` | Broker-outage fail-fast/recovery check |
| `make load` | Optional k6 publish load test |
| `make logs` / `make down` | Follow logs / stop and remove stack |
| `make lint` / `make release-check` | Infrastructure lint / release prerequisites |
| `make browser` / `browser-engine` / `browser-all` | Playwright dashboard tests |
| `make mutation` | PIT mutation testing for security/config code |
| `make security-scan` | OWASP Dependency-Check |

### Kubernetes

Manifests live in `deploy/kubernetes/` and are consumed via Kustomize:

- Namespace with restricted Pod Security labels
- ConfigMap generated from `configmap.properties` with content-hash rollouts
- Deployment (UID/GID 999, read-only root filesystem, probes on the management
  port, 60-second grace period, preStop drain)
- Service exposing `http` (8080) and `management` (8081)
- Ingress as an `envsubst` template for `${INGRESS_HOST}` with no actuator
  paths, 55-second proxy timeouts, and nginx cookie affinity
- HPA, PDB, NetworkPolicy (Kafka 9092/9093/9094, OTLP 4318, kubelet probes),
  ServiceMonitor (PodMonitor excluded to avoid duplicate scrapes),
  PriorityClass, and ServiceAccount

#### Prerequisites

- `kubectl` with Kustomize support (or standalone `kustomize`)
- `crane` to resolve image digests
- `envsubst` (GNU gettext, package `gettext-base` on Debian/Ubuntu)
- A secret manager that can create the `camel-kafka-secrets` Secret

#### Required secret values

Provide at least:

- `APP_SECURITY_ADMIN_USERNAME`
- `APP_SECURITY_ADMIN_PASSWORD`
- `APP_SECURITY_USER_USERNAME`
- `APP_SECURITY_USER_PASSWORD`
- `KAFKA_SASL_JAAS_CONFIG` (SCRAM-SHA-512 login module for `SASL_SSL`)

Use External Secrets Operator, Sealed Secrets, or a CSI secret-store driver.
`deploy/kubernetes/secret.example.yaml` is documentation only and must never be
applied.

#### Deploy steps

1. Build and push the image, then pin its immutable digest:

   ```bash
   export IMAGE="ghcr.io/<owner>/<repo>:<tag>"
   export DIGEST="$(crane digest "${IMAGE}")"
   (
     cd deploy/kubernetes
     kustomize edit set image camel-kafka-publisher="${IMAGE%:*}@${DIGEST}"
   )
   ```

2. Create `camel-kafka-secrets` and the `camel-kafka-tls` TLS secret for the
   public hostname.

3. Point `KAFKA_BROKERS` in `deploy/kubernetes/configmap.properties` at your
   managed Kafka endpoint and set `TRUSTED_PROXY_RANGES` /
   `TRUSTED_PROXY_REGEX` to the exact ingress/load-balancer CIDRs.

4. Render the ingress and apply:

   ```bash
   export INGRESS_HOST="events.your-company.com"
   : "${INGRESS_HOST:?set INGRESS_HOST to the public DNS name}"
   render_dir="$(mktemp -d)"
   trap 'rm -rf "${render_dir}"' EXIT
   cp -R deploy/kubernetes/. "${render_dir}/"
   envsubst '${INGRESS_HOST}' < deploy/kubernetes/ingress.yaml \
     > "${render_dir}/ingress.yaml"
   kubectl apply -k "${render_dir}"
   ```

   Non-mutating equivalent:

   ```bash
   kubectl kustomize deploy/kubernetes \
     | envsubst '${INGRESS_HOST}' \
     | kubectl apply -f -
   ```

See [`deploy/README.md`](https://github.com/flying-wedge/camel-kafka-publisher/blob/master/deploy/README.md)
for complete cloud deployment guidance.

#### Production behavior

The Deployment runs the `prod` Spring profile, which:

- Disables Swagger UI and OpenAPI endpoints
- Requires explicit, non-default admin/publisher credentials
- Disables metric reset
- Uses a Kafka DLQ topic with a local best-effort fallback
- Exposes health and Prometheus only on management port 8081
- Enables request rate limiting, login lockout, and strict topic validation
- Enables Kafka startup preflight
- Defaults Kafka to `SASL_SSL` with `SCRAM-SHA-512`

### Postman collection

Ready-to-run requests are in `postman/`:

- `postman/camel-kafka-publisher.postman_collection.json`
- `postman/camel-kafka-publisher.postman_environment.json`

Import both, select the **Camel Kafka Publisher - Local** environment, and run
the collection. It covers health/Actuator/Prometheus/OpenAPI checks, single and
batch publishes, validation (`400`) and auth (`401`) examples, admin metrics,
observability, reset, and authorization (`403`) examples.

---

## Operations Runbook

| Symptom | What to check | Action |
| :--- | :--- | :--- |
| Publishes return `503` / `circuit_open` | `CamelKafkaPublishingCircuitOpen` alert, broker reachability, delivery timeouts | Restore Kafka connectivity; the circuit re-admits a probe after `PUBLISH_CIRCUIT_OPEN_MS` |
| Readiness is `DOWN` | `/actuator/health/readiness`, `kafkaConnectivity`, startup preflight logs | Fix broker/topic/ACL access; liveness remains independent of Kafka readiness |
| Events appear in the DLQ | `CamelKafkaDlqFallback` / `CamelKafkaDlqLost`, `/api/v1/admin/dlq` | Inspect with `GET /api/v1/admin/dlq`, then replay with `POST /api/v1/admin/dlq/replay` |
| Replay does not drain | Replay budget/serialization logs, permanently failing topic, Kafka permissions | Fix the target topic or permissions; replay is serialized and oldest-file-first |
| Login lockouts affect a client | `/login?locked=true`, `security.audit` logs, login-failure metrics | Wait for `LOGIN_LOCKOUT_MS` or reset the client address; counters are per instance |
| Management scrape fails | NetworkPolicy, `MANAGEMENT_PORT`, dedicated-port configuration | Allow the monitoring namespace to reach `8081`; never expose it via public ingress |
| OIDC tokens rejected | `OIDC_AUDIENCES`, issuer, JWK set URI, `roles`/`scope` claim mapping | Configure the exact audience, issuer, and authority prefix; startup fails if required settings are missing |
| Requests return `429` | Client IP resolution, `TRUSTED_PROXY_RANGES`, rate-limit headers | Verify trusted proxy CIDRs; enforce global limits at the ingress/API gateway if needed |
| Requests return `413` | `MAX_REQUEST_BYTES`, `MAX_BATCH_SIZE`, ingress `proxy-body-size` | Raise limits consistently at ingress and app, or reduce request size |

### Scaling checklist

Before scaling horizontally:

- Replace the per-replica in-memory `IdempotencyStore` with a shared
  Redis/DB-backed implementation for cross-replica duplicate suppression.
- Replace the per-instance rate limiter and login lockout with shared stores or
  enforce limits at the API gateway/ingress.
- Use Spring Session backed by Redis/DB for shared dashboard sessions; nginx
  cookie affinity only keeps a browser on one replica and does not share
  sessions.
- Replace the local DLQ fallback directory (Kubernetes `emptyDir`) with a PVC
  or external durable store if entries must survive pod rescheduling.
- Configure OIDC audiences and issuer for the machine API if enabled.
- Confirm `TRUSTED_PROXY_RANGES` and `TRUSTED_PROXY_REGEX` match the ingress/node
  CIDRs, terminate TLS at the edge, and activate the `prod` profile with strong
  secrets.

---

## Development and Testing

### Build and verify

```bash
./mvnw clean verify                    # full local gate (requires Docker)
./mvnw -DskipDockerTests=true verify   # no Docker locally
JAVA_HOME=/path/to/jdk21 make verify-java21
JAVA_HOME=/path/to/jdk27 make verify-java27
```

The suite contains 340+ tests across unit, integration, functional, and
browser-opt-in layers. JaCoCo enforces **80% line and branch coverage per class
and for the bundle**.

### Verification pipeline

`./mvnw verify` runs:

1. Maven Enforcer (Java 21+, Maven 3.9+, duplicate dependency ban)
2. Surefire tests (no automatic retries; browser tag excluded by default)
3. JaCoCo coverage gates
4. Checkstyle (sources + tests, Javadoc presence/style, imports, constructors)
5. PMD (type-resolved rules, including tests)
6. SpotBugs (bytecode analysis with narrow exclusions)
7. Dependency analysis (used-but-undeclared dependencies)
8. Javadoc with `doclint` warnings as errors
9. RAT license-header gate
10. CycloneDX SBOM generation
11. Reproducible build timestamp

### Browser tests

```bash
make browser                         # Chromium desktop/mobile
make browser-engine BROWSER=firefox
make browser-all                     # chromium, webkit, firefox
```

The browser suite uses Playwright and covers the landing page, login/logout,
chart rendering, CSRF publisher requests, XSS-safe rendering, CSP, axe
accessibility checks, mobile viewports, and console/JS error checks. Choose the
engine with `-Dbrowser=chromium|firefox|webkit`.

### Local end-to-end and resilience checks

```bash
make up && make smoke && make down   # Compose end-to-end publish/consume/Prometheus
make up && make chaos && make down   # broker-outage fail-fast and recovery
make up && make load && make down    # optional k6 load/soak probe
```

### Security and infrastructure checks

```bash
./scripts/lint-infra.sh              # shellcheck, hadolint, kubeconform, kube-linter, placeholders
./scripts/lint-infra.sh --release-check
./mvnw -B -ntp -Psecurity-scan org.owasp:dependency-check-maven:check
make mutation                        # opt-in PIT mutation testing
```

CI additionally runs OSV-Scanner over the CycloneDX SBOM, OWASP
Dependency-Check (or Trivy SBOM fallback when no NVD API key is configured),
CodeQL, dependency review, Trivy container scan and image SBOM, Semgrep,
kubeconform/kube-linter/hadolint/shellcheck/actionlint, gitleaks, a Playwright
matrix (Chromium/WebKit/Firefox + real-broker publish), an OWASP ZAP baseline
DAST scan, Compose smoke tests, and a manual broker-outage chaos job.

### Contribution workflow

1. Create a branch from the default branch.
2. Make a focused change with tests; security/reliability changes need negative
   tests as well as happy-path tests.
3. Run `./mvnw clean verify` and, for infrastructure changes,
   `./scripts/lint-infra.sh`.
4. Never commit `.env`, secrets, or generated reports.
5. Use imperative commit messages referencing the issue/finding, for example
   `Harden correlation id validation (S1)`.

See `CONTRIBUTING.md` for details.

---

## Project Structure

```text
.
├── src/main/java/com/example/camelkafka/
│   ├── api/            # API path, role, header, and MDC constants
│   ├── config/         # Spring Security, OpenAPI, properties, Kafka/Camel config
│   ├── controller/     # REST, browser API, dashboard, error handling
│   ├── health/         # Camel route, Kafka connectivity, startup preflight
│   ├── model/          # Publish request/response, metrics, error codes
│   ├── observability/  # Filters, metrics, snapshot service
│   ├── route/          # Camel producer, DLQ, and optional consumer routes
│   ├── security/       # Auth throttling, lockout, request/body wrappers, audit
│   └── service/        # Publisher, DLQ, metrics, idempotency, topic validation
├── src/main/resources/
│   ├── application*.yml
│   ├── logback-spring.xml
│   ├── static/         # CSS, dashboard JS, Chart.js, favicon, manifest
│   └── templates/      # Landing, login, admin dashboard
├── src/test/java/      # Unit, integration, functional, browser tests
├── config/             # Checkstyle, PMD, SpotBugs, dependency-check
├── deploy/
│   ├── kubernetes/     # Kustomize manifests, ingress template, secret example
│   ├── prometheus/     # Scrape config and alert rules
│   ├── grafana/        # SLO dashboard JSON
│   └── README.md       # Cloud deployment guide
├── scripts/            # Smoke test, chaos test, infra lint, k6 load test
├── postman/            # Postman collection and environment
├── compose.yaml        # Local Kafka + app + Prometheus stack
├── Dockerfile          # Hardened multi-stage image
├── Makefile            # Developer and operations targets
├── .env.example        # Full externalized configuration reference
├── README.md
├── SECURITY.md
├── CONTRIBUTING.md
└── CHANGELOG.md
```

---

## Known Limitations

These residual risks are accepted and documented in the main README:

| Limitation | Current mitigation / decision |
| :--- | :--- |
| In-memory idempotency store is per replica | Pluggable `IdempotencyStore`; use shared Redis/DB for multi-replica duplicate suppression. Delivery is at-least-once |
| DLQ fallback is a local file store | Kubernetes uses `emptyDir`; replace with PVC or object-store-backed implementation for cross-pod durability. Alerts cover lost entries |
| Rate limiter and login lockout are per instance | Enforce global limits at ingress/API gateway and use shared lockout storage |
| Dashboard sessions are in-memory per replica | nginx cookie affinity improves routing but does not share sessions; use Spring Session with Redis/DB for failover |
| OIDC is optional and protects the machine API only | Enable with issuer/JWK/audience settings; protect the dashboard with ingress SSO/VPN or add OAuth2 client login |
| No Schema Registry / Avro / Protobuf | JSON envelopes only; add schema registry profile and serializer before enforcing schemas |
| Management port is unauthenticated | Separated from ingress, NetworkPolicy-restricted, and `show-details: never`; add Basic/mTLS at the monitoring layer if required |
| OTLP exporter is best-effort | Tracing is sampled and disabled by default; export failures never block publishing |

---

## Documentation Index

| Document | Location |
| :--- | :--- |
| Main README and architecture overview | [`README.md`](https://github.com/flying-wedge/camel-kafka-publisher/blob/master/README.md) |
| Cloud and Kubernetes deployment guide | [`deploy/README.md`](https://github.com/flying-wedge/camel-kafka-publisher/blob/master/deploy/README.md) |
| Security policy and vulnerability reporting | [`SECURITY.md`](https://github.com/flying-wedge/camel-kafka-publisher/blob/master/SECURITY.md) |
| Contribution guide | [`CONTRIBUTING.md`](https://github.com/flying-wedge/camel-kafka-publisher/blob/master/CONTRIBUTING.md) |
| Changelog | [`CHANGELOG.md`](https://github.com/flying-wedge/camel-kafka-publisher/blob/master/CHANGELOG.md) |
| Full environment variable reference | [`.env.example`](https://github.com/flying-wedge/camel-kafka-publisher/blob/master/.env.example) |
| Postman usage | [`postman/README.md`](https://github.com/flying-wedge/camel-kafka-publisher/blob/master/postman/README.md) |
| Runtime configuration | [`src/main/resources/application.yml`](https://github.com/flying-wedge/camel-kafka-publisher/blob/master/src/main/resources/application.yml) |
| Prometheus alerts | [`deploy/prometheus/alerts.yml`](https://github.com/flying-wedge/camel-kafka-publisher/blob/master/deploy/prometheus/alerts.yml) |
| Grafana dashboard | [`deploy/grafana/dashboard.json`](https://github.com/flying-wedge/camel-kafka-publisher/blob/master/deploy/grafana/dashboard.json) |
| OpenAPI / Swagger UI (local profile only) | `http://localhost:8080/swagger-ui.html` |

