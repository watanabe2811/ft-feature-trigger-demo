# Requirements: FT Event-Driven Feature & Rules-Trigger Demo

## 1. Overview

Build a runnable local demo of a real-time, event-driven feature-computation and rules-triggering pipeline for a bank's customer-engagement use case.

- **Source**: Funds-transfer (FT) transactions on Kafka
- **Processing**: Per-customer feature computation + deterministic business rules evaluation
- **Output**: Decision messages to a mock LMS (sales-recommendation / notification system)
- **Target environment**: Single-machine Docker Compose (demo, not HA)

---

## 2. Hard Constraints

| # | Constraint |
|---|---|
| C1 | Stream processing: **PySpark Structured Streaming only** — Flink is NOT allowed |
| C2 | API services: **FastAPI** |
| C3 | Rules engine: **GoRules Zen Engine** (Python binding `zen-engine`), rules as JDM JSON |
| C4 | Feature store: **Feast** — online = Redis, offline = Iceberg/parquet on MinIO (S3-compatible) |
| C5 | Messaging: **Kafka KRaft mode**, single broker |
| C6 | All code must be fully runnable: full imports, explicit error handling, no pseudo-code, no `# TODO implement` |
| C7 | README must acknowledge Spark Structured Streaming is micro-batch and does NOT meet sub-500 ms SLA; note production uses Flink for low-latency path |
| C8 | Money fields: use `Decimal` / Spark `DecimalType` — **never** `float` for `amount` |
| C9 | No `collect()` / `toPandas()` on streaming data except inside `foreachBatch` on the micro-batch DataFrame |
| C10 | Use explicit schemas (no `inferSchema`); prefer native Spark SQL functions over Python UDFs |

---

## 3. Kafka FT Event Schema

**Topic**: `ft-raw-events` — JSON messages

| Field | Type | Description |
|---|---|---|
| `ft_id` | string | Unique transfer ID |
| `credit_customer` | string | Beneficiary customer ID |
| `credit_account` | string | Beneficiary account |
| `debit_customer` | string | Sender customer ID — **PRIMARY feature entity** |
| `debit_account` | string | Sender account |
| `amount` | decimal(18,2) | Transfer amount |
| `ccy` | string | Currency: `VND`, `USD`, `EUR` |
| `f3_time` | timestamp (ISO-8601) | Transfer time — **EVENT TIME** |

`ingestion_ts` is added on read (processing time).

---

## 4. Feature Computation

**Entity**: `debit_customer` | **Event time**: `f3_time` | **Watermark**: 24h

### 4a. Stateless / Per-Event Features

| Feature | Definition |
|---|---|
| `amount` | Transfer amount (DecimalType) |
| `ccy` | Currency code |
| `is_high_value` | `amount` in VND-equivalent > 100,000,000 |
| `hour_of_day` | Hour extracted from `f3_time` |

### 4b. Windowed Aggregates (per `debit_customer`, event-time windows + watermark)

| Feature | Window | Aggregation |
|---|---|---|
| `txn_count_1h` | 1 hour | COUNT(*) |
| `txn_count_24h` | 24 hours | COUNT(*) |
| `sum_amount_24h` | 24 hours | SUM(amount) |
| `avg_amount_7d` | 7 days | AVG(amount) |
| `distinct_credit_customers_24h` | 24 hours | approx_count_distinct(credit_customer) |

### 4c. Cross-Entity Enrichment (join)

- Broadcast-join `debit_customer` against static `customer_segment` reference
- Reference location: parquet on MinIO — columns: `customer_id`, `segment` ∈ {`MASS`, `PRIORITY`, `SME`}
- Output feature: `customer_segment`

---

## 5. Streaming Sink Strategy

One `foreachBatch` function handles **three sinks**:

| Sink | Destination | Detail |
|---|---|---|
| 1 | Kafka topic `cust-features` | Key = `debit_customer`; value = feature vector JSON |
| 2 | Feast online store (Redis) | Via `store.push(...)` following Feast's foreachBatch push pattern |
| 3 | Iceberg table on MinIO (offline feature log) | Partitioned by `days(f3_time)`; checkpoint to MinIO. Fallback: parquet on MinIO (document choice in README) |

---

## 6. Decision Service

**Implementation**: FastAPI + Zen Engine — runs separately from Spark

### 6.1 Startup (lifespan)
- Launch background Kafka consumer on `cust-features`
- Load JDM decision graphs from Postgres table `jdm_rules(rule_set, version, jdm_json, active)`
- Hot-reload when a new active version appears — no restart needed

### 6.2 Runtime Processing
For each feature message:
1. Evaluate the JDM with the feature vector as input context
2. On match → produce to Kafka `feature-decision`
3. Always → produce evaluation record (match or no-match) to `feature-audit`

### 6.3 REST Endpoints

| Method | Path | Description |
|---|---|---|
| POST | `/evaluate` | Synchronous evaluation for testing; body = feature vector |
| GET | `/rules` | List active rule sets |
| POST | `/rules` | Insert a new JDM version |
| GET | `/healthz` | Health check |
| GET | `/metrics` | Counters (messages processed, rules fired, errors) |

### 6.4 Non-Functional
- Stateless and horizontally scalable
- Consumer group so replicas share partitions

---

## 7. Mock LMS

**Implementation**: FastAPI

- Consumes `feature-decision` topic
- Stores received notifications in memory
- `GET /notifications` to inspect received decisions
- **Stub** (do NOT implement) the following — label them clearly as LMS responsibilities:
  - Deduplication
  - Frequency capping
  - Consent check (Nghị định 13/2023)

---

## 8. Business Rules

Seed as JDM JSON; entity = `debit_customer`

| Rule | Condition | Offer Code |
|---|---|---|
| R001 — High-activity saver | `txn_count_24h >= 5 AND sum_amount_24h > 500000000` | `TIET_KIEM_LINH_HOAT` |
| R002 — FX remittance | `is_high_value == true AND ccy == "USD"` | `FX_REMITTANCE` |
| R003 — SME upsell | `distinct_credit_customers_24h >= 10` | `SME_PAYROLL` |
| R004 — Priority wealth | `customer_segment == "PRIORITY" AND avg_amount_7d > 200000000` | `PRIORITY_WEALTH` |

**Decision payload**:
```json
{
  "entity_id": "<debit_customer>",
  "rule_id": "R001",
  "offer_code": "TIET_KIEM_LINH_HOAT",
  "channel": "PUSH",
  "eval_ts": "<ISO-8601>",
  "jdm_version": "<version>"
}
```

---

## 9. Event Generator

- Python producer emitting synthetic FT events to `ft-raw-events`
- Default TPS: **50**; support `--tps` flag (push past 500 for load demo)
- Fixed pool of ~200 customers/accounts so windowed aggregates and rules fire
- On init: generate `customer_segment` reference parquet to MinIO

---

## 10. Project Structure

```
ft-feature-trigger-demo/
  docker-compose.yml          # kafka(kraft), redis, minio, postgres
  Makefile                    # up / init / seed-rules / run-* / demo / down
  .env.example
  infra/                      # topic + minio bucket + segment-ref init scripts
  event-generator/
  feature-pipeline/           # PySpark Structured Streaming job + spark-submit script
  feast_repo/                 # feature_store.yaml, entities, feature views, push source
  decision-service/           # FastAPI + zen-engine
  lms-mock/                   # FastAPI
  rules/                      # sample JDM json + Postgres seeder
  tests/                      # smoke test: produce 1 event -> assert decision/audit
  README.md
```

Each service has its **own `requirements.txt`** with pinned versions.

---

## 11. Feast Configuration Notes

- After choosing the installed version, pin and document the exact offline-store connector used for MinIO (`file` vs `spark`)
- Do not assume — verify against the installed version

---

## 12. Acceptance Criteria

| # | Criterion |
|---|---|
| AC1 | `make up && make init && make seed-rules` brings up infra and seeds rules |
| AC2 | Running Spark job + both FastAPI services + generator produces at least one fired decision matching R001–R004 |
| AC3 | `GET /notifications` on mock LMS shows the decision |
| AC4 | README documents the micro-batch latency caveat and Feast offline-connector choice |
| AC5 | Test coverage ≥ 95% on all unit-testable logic |
| AC6 | Python environments use `venv`; `requirements.txt` pins all versions |
