# FT Event-Driven Feature & Rules-Trigger Demo

A runnable local demo of a real-time, event-driven feature-computation and rules-triggering pipeline for a bank's customer-engagement use case.

```
Kafka ft-raw-events
       │
       ▼
PySpark Structured Streaming (feature-pipeline)
  ├─ Stateless features (amount, ccy, is_high_value, hour_of_day)
  ├─ Windowed aggregates via Redis (1h / 24h / 7d)
  └─ Cross-entity enrichment (broadcast join with segment parquet on MinIO)
       │
       ├──▶ Kafka cust-features
       ├──▶ Feast online store (Redis)
       └──▶ Parquet on MinIO (offline feature log)
                   │
                   ▼
       Decision Service (FastAPI + GoRules Zen Engine)
         ├─ Evaluates R001–R004 JDM rules
         ├──▶ Kafka feature-decision  (on match)
         └──▶ Kafka feature-audit     (always)
                   │
                   ▼
           Mock LMS (FastAPI)
             └─ GET /notifications
```

---

## ⚠️ Latency Caveat

**Spark Structured Streaming is a micro-batch engine.** This demo does NOT meet a sub-500 ms end-to-end SLA. Typical micro-batch latency is 10–60 seconds depending on trigger interval and data volume.

The production low-latency path (< 500 ms) uses **Apache Flink** for stateful streaming. Spark is retained here for its rich ecosystem (Iceberg, Feast push, S3A) and as the offline batch / large-window aggregation layer.

---

## Feast Offline-Connector Choice

This demo uses Feast's built-in **`file` offline store** configured to point at MinIO via S3-compatible environment variables. The feature log (parquet partitioned by `event_date`) is written directly by Spark in the `foreachBatch` function — this is separate from Feast's materialization path.

Reason: the `spark` offline store connector requires a running Spark session inside Feast, which adds operational complexity not warranted for a single-machine demo. The `file` store reads parquet natively and is sufficient for offline retrieval.

---

## Prerequisites

- Docker & Docker Compose
- Python 3.11+
- Java 11+ (for Spark)
- `make`

---

## Setup

```bash
# 1. Copy env file and review
cp .env.example .env

# 2. Start infrastructure
make up

# 3. Create topics, buckets, segment reference parquet, run feast apply
make init

# 4. Seed JDM rules into Postgres
make seed-rules
```

---

## Running Services

```bash
# Feature pipeline (PySpark)
make run-pipeline

# Decision service (FastAPI on :8001)
make run-decision

# Mock LMS (FastAPI on :8002)
make run-lms

# Event generator (50 TPS default)
make run-generator

# High-load mode (500+ TPS)
event-generator/.venv/bin/python event-generator/run.py --tps 500

# Full demo (all services)
make demo
```

---

## Kafka Topics

| Topic | Description |
|---|---|
| `ft-raw-events` | Raw FT transactions from event generator |
| `cust-features` | Computed feature vectors (key = debit_customer) |
| `feature-decision` | Fired decisions (matched rules only) |
| `feature-audit` | All evaluations (match + no-match) |

---

## Sample API Calls

```bash
# Synchronous rule evaluation
curl -X POST http://localhost:8001/evaluate \
  -H "Content-Type: application/json" \
  -d '{"debit_customer":"c001","amount":10000,"ccy":"VND","is_high_value":false,"hour_of_day":10,"txn_count_1h":2,"txn_count_24h":6,"sum_amount_24h":700000000,"avg_amount_7d":50000000,"distinct_credit_customers_24h":3,"customer_segment":"MASS"}'

# List active rules
curl http://localhost:8001/rules

# Insert a new rule version
curl -X POST http://localhost:8001/rules \
  -H "Content-Type: application/json" \
  -d '{"rule_set":"R001","jdm_json":{...}}'

# View decisions in LMS
curl http://localhost:8002/notifications

# Metrics
curl http://localhost:8001/metrics
```

---

## Business Rules

| Rule | Condition | Offer |
|---|---|---|
| R001 — High-activity saver | `txn_count_24h >= 5 AND sum_amount_24h > 500,000,000` | `TIET_KIEM_LINH_HOAT` |
| R002 — FX remittance | `is_high_value AND ccy == "USD"` | `FX_REMITTANCE` |
| R003 — SME upsell | `distinct_credit_customers_24h >= 10` | `SME_PAYROLL` |
| R004 — Priority wealth | `customer_segment == "PRIORITY" AND avg_amount_7d > 200,000,000` | `PRIORITY_WEALTH` |

---

## Running Tests

```bash
# Each service has its own venv and test suite with >= 95% coverage
make test

# Or per-service:
infra/.venv/bin/python -m pytest infra/tests/ --cov=infra --cov-fail-under=95
event-generator/.venv/bin/python -m pytest event-generator/tests/ --cov=event-generator/event_generator --cov-fail-under=95
feature-pipeline/.venv/bin/python -m pytest feature-pipeline/tests/ --cov=feature-pipeline/feature_pipeline --cov-config=feature-pipeline/.coveragerc --cov-fail-under=95
rules/.venv/bin/python -m pytest rules/tests/ --cov=rules --cov-fail-under=95
decision-service/.venv/bin/python -m pytest decision-service/tests/ --cov=decision-service/decision_service --cov-config=decision-service/.coveragerc --cov-fail-under=95
lms-mock/.venv/bin/python -m pytest lms-mock/tests/ --cov=lms-mock/lms_mock --cov-fail-under=95
```

---

## VND Exchange Rates (Demo Only)

| Currency | Rate (→ VND) |
|---|---|
| VND | 1 |
| USD | 25,000 |
| EUR | 27,000 |

`is_high_value` threshold: 100,000,000 VND equivalent.
