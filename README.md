# ClaimFlow

[![CI](https://github.com/leo1gao11/claimflow/actions/workflows/ci.yml/badge.svg)](https://github.com/leo1gao11/claimflow/actions/workflows/ci.yml)

A backend for a healthcare **claims analytics** SaaS. It ingests medical claims over REST, adjudicates and prices them asynchronously through **Kafka**, and serves claim look-ups and aggregate statistics from **PostgreSQL**, with hot analytics queries cached in **Redis**.

The focus is on the reliability problems such a pipeline has to solve: no claim may be lost, a claim must never be paid twice, a bad message must not block the queue, and failures must be visible and recoverable.

**Stack:** Java 21 · Spring Boot 3.5 · Spring Kafka · PostgreSQL 16 · Redis 7 · Flyway · Testcontainers · Docker · GitHub Actions

---

## Architecture

```mermaid
flowchart LR
    C[Client / payer feed] -->|POST /api/claims| API[Ingestion API]
    API -->|insert RECEIVED| DB[(PostgreSQL)]
    API -->|after commit, key = memberId| T[[claimflow.claims]]
    S[Stuck-claim sweeper] -->|re-publish stale RECEIVED| T
    DB -.-> S
    T --> P[Claim processor]
    P -->|PROCESSED / REJECTED| DB
    P -->|retries exhausted or poison message| DLT[[claimflow.claims.DLT]]
    DLT --> R[Dead-letter recorder]
    R -->|store + mark FAILED| DB
    O[Operator] -->|POST /dead-letters/id/replay| R
    Q[Dashboards] -->|GET /api/analytics/*| A[Analytics service]
    A <-->|cache, TTL 5 min| RD[(Redis)]
    A --> DB
```

### Claim lifecycle

| Status | Meaning |
|---|---|
| `RECEIVED` | Stored and waiting for asynchronous processing |
| `PROCESSED` | Adjudicated; `allowedAmount` and `paidAmount` are set |
| `REJECTED` | Failed a business rule (`UNKNOWN_PROCEDURE_CODE`, `DUPLICATE_CLAIM`, `TIMELY_FILING_EXCEEDED`) |
| `FAILED` | Processing kept failing for technical reasons; the event is in the dead-letter queue and can be replayed |

### Adjudication rules

- The claim must be filed within 365 days of the service date.
- The procedure (CPT) code must be on the fee schedule.
- The same member / provider / procedure / service date is paid only once.
- `allowed = min(billed, fee-schedule maximum)`, `paid = allowed × (1 − coinsurance)` (20% coinsurance by default).

The rules live in [`AdjudicationRules`](src/main/java/com/leogao/claimflow/processing/AdjudicationRules.java), a pure class with no I/O, so they are covered by plain unit tests.

---

## Design decisions

### 1. Not losing messages

A claim is written to PostgreSQL and the event is sent to Kafka **after the transaction commits**, so a consumer never sees a claim that was rolled back. The remaining gap is a crash or broker outage between the commit and the send. Instead of a distributed transaction, the database is treated as the source of truth:

- every claim records `publish_attempts` and `last_published_at`;
- a scheduled **sweeper** re-publishes claims that are still `RECEIVED` after `stale-after` (2 minutes by default) and marks them `FAILED` after 5 attempts;
- the sweeper selects rows with `FOR UPDATE SKIP LOCKED`, so several instances can run it at once without picking the same claims, and it reads through a **partial index** (`WHERE status = 'RECEIVED'`) that stays small however large the claim history grows.

On the Kafka side: the producer uses `acks=all` with idempotence enabled, and the consumer commits each offset only after the record is fully handled (`ack-mode: record`, auto-commit off).

The result is **at-least-once** delivery. Duplicates are expected and handled by the consumer.

### 2. Idempotent processing

- The message carries only the claim id. The processor always reads the current row, so a stale or repeated message cannot apply old data.
- A claim that is no longer `RECEIVED` is skipped.
- `@Version` optimistic locking catches two consumers (or the consumer and the sweeper) updating the same row; the loser gets an exception and is retried, then sees the claim is already done.
- Ingestion is idempotent on `claimNumber`: re-sending the same claim returns `200` with the stored claim, while re-using the number with different content returns `409`.

### 3. Retries and the dead-letter queue

All listeners share one `DefaultErrorHandler`:

| Failure | Handling |
|---|---|
| Transient (DB timeout, lock conflict, …) | Retried in place with exponential back-off (500 ms → 1 s → 2 s, 3 retries). The partition pauses, so per-member ordering is kept. |
| Poison message (malformed JSON, unknown claim) | Not retried — `InvalidClaimEventException` is classified as non-retryable and goes straight to the DLT. |
| Retries exhausted | Record is copied to `claimflow.claims.DLT` (same partition) with the exception class and message in its headers; the offset is committed so the partition moves on. |

A dead-letter listener stores each DLT record in the `dead_letters` table (de-duplicated by original topic/partition/offset) and marks the claim `FAILED`. Operators can list open dead letters and **replay** one after fixing the root cause, which puts the claim back into the pipeline.

### 4. Partitioning by member

Events are keyed by `memberId`, so all claims of one member go to the same partition and are processed in order. This is what makes duplicate detection deterministic: two copies of the same service can never be adjudicated in parallel on different consumers.

### 5. Redis caching for analytics

Dashboards request the same date ranges again and again, and the aggregate queries scan many rows. Results are cached with `@Cacheable` in Redis:

- one typed JSON serializer per cache, so values are readable in Redis and contain no Java class names;
- a short TTL (5 minutes) instead of evicting on every processed claim — at high ingest rates, eviction would empty the cache constantly. Statistics may be a few minutes stale, which is acceptable for analytics (and is asserted in a test);
- keys look like `claimflow:analytics-summary::2025-01-01:2025-03-31`.

### 6. Schema and indexes

See [`V1__init.sql`](src/main/resources/db/migration/V1__init.sql).

| Index | Purpose |
|---|---|
| `uq_claims_claim_number` (unique) | Idempotent ingestion; also catches concurrent inserts of the same claim |
| `idx_claims_member (member_id, service_date desc)` | A member's claim history, newest first |
| `idx_claims_provider (provider_id, service_date desc)` | A provider's claims |
| `idx_claims_service_date (service_date) INCLUDE (status, provider_id, amounts)` | Covering index for analytics, allowing index-only scans over a date range |
| `idx_claims_duplicate_check (...) WHERE status = 'PROCESSED'` | Fast duplicate check during adjudication |
| `idx_claims_pending (coalesce(last_published_at, created_at)) WHERE status = 'RECEIVED'` | Tiny partial index for the sweeper |

Money is stored as `numeric(12,2)` and handled as `BigDecimal`; statuses are guarded by a `CHECK` constraint.

---

## API

Swagger UI: `http://localhost:8080/swagger-ui.html`. Errors use RFC 9457 problem details with a stable `code` field.

| Method | Path | Description |
|---|---|---|
| `POST` | `/api/claims` | Submit a claim (`201` new, `200` already submitted, `409` claim number reused) |
| `POST` | `/api/claims/batch` | Submit up to 500 claims; per-item outcome |
| `GET` | `/api/claims/{id}` | Get one claim |
| `GET` | `/api/claims?memberId=&providerId=&status=&serviceFrom=&serviceTo=&page=&size=` | Search claims |
| `GET` | `/api/analytics/summary?from=&to=` | Counts by status, billed / allowed / paid totals, rejection rate |
| `GET` | `/api/analytics/top-providers?from=&to=&limit=` | Providers ranked by paid amount |
| `GET` | `/api/analytics/monthly?year=` | Claims and paid amount per month |
| `GET` | `/api/admin/dead-letters` | Open dead letters |
| `POST` | `/api/admin/dead-letters/{id}/replay` | Replay a failed claim |

### Example

```bash
curl -s -X POST localhost:8080/api/claims -H 'Content-Type: application/json' -d '{
  "claimNumber": "CLM-2025-000123",
  "memberId": "M-1001",
  "providerId": "P-ACME-CLINIC",
  "procedureCode": "99213",
  "diagnosisCode": "J06.9",
  "serviceDate": "2025-03-14",
  "billedAmount": 200.00
}'
# -> 201 {"id":"…","status":"RECEIVED",…}

curl -s localhost:8080/api/claims/<id>
# -> {"status":"PROCESSED","allowedAmount":110.00,"paidAmount":88.00,…}

curl -s 'localhost:8080/api/analytics/summary?from=2025-01-01&to=2025-03-31'
```

---

## Running locally

Requirements: JDK 21, Maven 3.9+, Docker.

```bash
# Postgres, Redis and Kafka only, then run the app from your IDE or Maven
docker compose up -d
mvn spring-boot:run

# Or everything, including the app, in containers
docker compose --profile app up --build
```

## Tests

```bash
mvn verify
```

- **Unit tests** for the adjudication and pricing rules.
- **Integration tests** with Testcontainers (real PostgreSQL, Kafka and Redis) covering: end-to-end processing and pricing, rejections, idempotent re-submission, duplicate detection, batch ingestion, search, a lost message being recovered by the sweeper, analytics results and their Redis cache, transient failures being retried then dead-lettered and replayed, and a poison message going straight to the DLT.

CI runs the full suite on every push with GitHub Actions.

## Possible next steps

- Transactional outbox in place of after-commit publishing plus the sweeper, once event volume justifies a relay
- Table partitioning of `claims` by service month for multi-year history
- Authentication and per-tenant data isolation
- Metrics and alerts on consumer lag and dead-letter count

## License

[MIT](LICENSE)
