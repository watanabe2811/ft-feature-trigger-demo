# TODO: FT Event-Driven Feature & Rules-Trigger Demo

## Phase 1 — Infrastructure

### T01 — docker-compose.yml
- [ ] Define services: kafka (KRaft, bitnami/kafka:3.7), redis (7.2-alpine), minio (RELEASE.2024-01-18T22-51-28Z), postgres (16-alpine)
- [ ] Expose ports: Kafka 9092, Redis 6379, MinIO 9000/9001, Postgres 5432
- [ ] Set env vars for KRaft mode (no ZooKeeper)
- [ ] MinIO default credentials via env
- [ ] Postgres init: POSTGRES_DB, POSTGRES_USER, POSTGRES_PASSWORD
- **Files**: `docker-compose.yml`, `.env.example`

### T02 — Makefile
- [ ] `make up` — docker compose up -d
- [ ] `make down` — docker compose down -v
- [ ] `make init` — run infra init scripts (topics, buckets, segment parquet)
- [ ] `make seed-rules` — load JDM JSON into Postgres
- [ ] `make run-generator` — start event generator
- [ ] `make run-pipeline` — spark-submit feature pipeline
- [ ] `make run-decision` — start decision service (uvicorn)
- [ ] `make run-lms` — start lms-mock (uvicorn)
- [ ] `make demo` — run-generator + run-pipeline + run-decision + run-lms in background
- [ ] `make test` — run all pytest suites with coverage
- **Files**: `Makefile`

### T03 — infra/ init scripts
- [ ] `infra/create_topics.py` — create Kafka topics: `ft-raw-events`, `cust-features`, `feature-decision`, `feature-audit` (use confluent-kafka AdminClient)
- [ ] `infra/create_buckets.py` — create MinIO buckets: `warehouse`, `checkpoints`, `segment-ref` via boto3
- [ ] `infra/upload_segment_ref.py` — generate customer_segment parquet (~200 customers, segments MASS/PRIORITY/SME) and upload to MinIO `segment-ref/customer_segment.parquet`
- [ ] `infra/init_postgres.sql` — CREATE TABLE jdm_rules(rule_set VARCHAR, version INT, jdm_json JSONB, active BOOLEAN)
- [ ] `infra/requirements.txt` — boto3, confluent-kafka, pandas, pyarrow, psycopg2-binary (pinned)
- **Tests**: `tests/test_infra.py` — assert topics exist, buckets exist, segment parquet schema correct

---

## Phase 2 — Event Generator

### T04 — event-generator/
- [ ] `event_generator/generator.py`
  - Fixed pool of 200 customers (debit_customer_001 … debit_customer_200) and accounts
  - Random FT event: ft_id (UUID), random credit/debit customer+account, amount (Decimal), ccy (VND/USD/EUR weighted), f3_time (now ISO-8601)
  - Produce JSON to `ft-raw-events` at configurable TPS
  - argparse: `--tps` (default 50), `--config`
  - Structured logging (logging module, not print)
- [ ] `event_generator/config.py` — dataclass for config
- [ ] `run.py` — entry point with argparse
- [ ] `requirements.txt` — confluent-kafka, python-dotenv (pinned)
- **Tests**: `tests/test_generator.py`
  - test event schema matches FT event schema
  - test TPS throttling logic
  - test Decimal type for amount (never float)
  - Coverage ≥ 95%

---

## Phase 3 — Feast Repository

### T05 — feast_repo/
- [ ] `feast_repo/feature_store.yaml` — project name, online_store: redis, offline_store: file (MinIO via S3-compatible env vars)
- [ ] `feast_repo/entities.py` — Entity `debit_customer` (join_key = debit_customer)
- [ ] `feast_repo/feature_views.py` — FeatureView `ft_features` with PushSource; features: amount, ccy, is_high_value, hour_of_day, txn_count_1h, txn_count_24h, sum_amount_24h, avg_amount_7d, distinct_credit_customers_24h, customer_segment
- [ ] `feast_repo/push_sources.py` — PushSource `ft_push_source`
- [ ] `requirements.txt` — feast==0.40.0, redis, boto3, pyarrow (pinned)
- [ ] Run `feast apply` as part of `make init`
- **Tests**: `tests/test_feast_repo.py`
  - test entity definition
  - test feature view fields and types
  - Coverage ≥ 95%

---

## Phase 4 — Feature Pipeline (PySpark)

### T06 — feature-pipeline/
- [ ] `feature_pipeline/schema.py` — Explicit StructType for FT event (ft_id, credit_customer, credit_account, debit_customer, debit_account, amount as DecimalType(18,2), ccy, f3_time as TimestampType)
- [ ] `feature_pipeline/stateless_features.py`
  - `compute_stateless(df)` → adds: ingestion_ts, is_high_value (VND-equiv > 100M using Spark SQL cols + when/otherwise), hour_of_day
  - VND rates hardcoded: USD=25000, EUR=27000, VND=1 (as Spark lit constants)
  - All Spark SQL functions — no Python UDFs
- [ ] `feature_pipeline/windowed_agg.py`
  - Maintains windowed aggregates in Redis using sorted sets (ZADD score=epoch_ms)
  - `update_windows(batch_df, redis_client)` — for each row in foreachBatch micro-batch, update Redis keys per debit_customer for 1h/24h/7d
  - `fetch_windows(debit_customer, redis_client)` → dict with txn_count_1h, txn_count_24h, sum_amount_24h, avg_amount_7d, distinct_credit_customers_24h
  - Uses ZRANGEBYSCORE to filter by event-time window boundaries
- [ ] `feature_pipeline/enrichment.py`
  - `load_segment_ref(spark, minio_path)` → broadcast DataFrame from MinIO parquet
  - `enrich_with_segment(df, segment_broadcast)` → join on debit_customer=customer_id → adds customer_segment
- [ ] `feature_pipeline/sinks.py`
  - `write_to_kafka(batch_df, producer, topic)` — produce feature vector JSON keyed by debit_customer
  - `push_to_feast(batch_df, store)` — store.push() to online store
  - `write_to_offline(batch_df, spark, iceberg_table_path)` — write parquet/Iceberg to MinIO, partition by days(f3_time)
- [ ] `feature_pipeline/pipeline.py`
  - SparkSession with S3A + Iceberg configs
  - Read stream from `ft-raw-events` with watermark("f3_time", "24 hours")
  - `foreachBatch(process_batch)` — calls stateless, windowed_agg, enrichment, all three sinks
  - Checkpoint to MinIO `s3a://checkpoints/feature-pipeline/`
- [ ] `feature_pipeline/config.py` — dataclass loaded from `config/config.yaml`
- [ ] `run.py` — argparse entry point with --config
- [ ] `spark_submit.sh` — spark-submit with --packages JARs listed
- [ ] `requirements.txt` — pyspark==3.5.3, feast==0.40.0, redis, confluent-kafka, boto3, pyarrow (pinned)
- **Tests**: `tests/test_feature_pipeline.py`
  - test stateless features (schema, is_high_value logic per ccy, hour_of_day)
  - test windowed agg update/fetch logic (mock Redis)
  - test enrichment join (mock segment DataFrame)
  - test sink functions (mock producer, mock feast store, mock MinIO writer)
  - Use pytest + pyspark local mode (no cluster needed)
  - Coverage ≥ 95%

---

## Phase 5 — Rules

### T07 — rules/
- [ ] `rules/R001_high_activity_saver.json` — JDM JSON: txn_count_24h >= 5 AND sum_amount_24h > 500000000 → offer_code=TIET_KIEM_LINH_HOAT
- [ ] `rules/R002_fx_remittance.json` — JDM JSON: is_high_value == true AND ccy == "USD" → offer_code=FX_REMITTANCE
- [ ] `rules/R003_sme_upsell.json` — JDM JSON: distinct_credit_customers_24h >= 10 → offer_code=SME_PAYROLL
- [ ] `rules/R004_priority_wealth.json` — JDM JSON: customer_segment == "PRIORITY" AND avg_amount_7d > 200000000 → offer_code=PRIORITY_WEALTH
- [ ] `rules/seed_rules.py` — reads each JDM JSON, inserts into Postgres `jdm_rules` table (rule_set=R00X, version=1, active=true)
- [ ] `rules/requirements.txt` — psycopg2-binary (pinned)
- **Tests**: `tests/test_rules.py`
  - test each JDM JSON evaluates correctly against sample input using zen-engine
  - test seed script inserts rows correctly (mock psycopg2)
  - Coverage ≥ 95%

---

## Phase 6 — Decision Service

### T08 — decision-service/
- [ ] `decision_service/db.py` — Postgres connection pool (psycopg2); `load_active_rules()` → dict{rule_set: jdm_json}; polling thread for hot-reload (check for new active version every 10s)
- [ ] `decision_service/engine.py` — wrap zen-engine: `evaluate(rule_set, context)` → decision result; `load_decision(jdm_json)` → ZenEngine instance
- [ ] `decision_service/kafka_consumer.py` — confluent-kafka Consumer on `cust-features` (consumer group `decision-service`); deserialize JSON feature vector; call engine; produce to `feature-decision` and `feature-audit`
- [ ] `decision_service/kafka_producer.py` — confluent-kafka Producer; `produce_decision(entity_id, rule_id, offer_code, jdm_version)`; `produce_audit(entity_id, matched, eval_result)`
- [ ] `decision_service/models.py` — Pydantic models: FeatureVector, DecisionPayload, AuditRecord, RuleInsert
- [ ] `decision_service/metrics.py` — in-memory counters: messages_processed, rules_fired, errors; `get_metrics()` → dict
- [ ] `decision_service/app.py` — FastAPI app with lifespan; starts consumer background thread
  - `POST /evaluate` — synchronous eval (for testing)
  - `GET /rules` — list active rule sets from DB
  - `POST /rules` — insert new JDM version (deactivates old, inserts new active)
  - `GET /healthz` — {"status": "ok"}
  - `GET /metrics` — counter dict
- [ ] `decision_service/config.py` — dataclass from config.yaml
- [ ] `run.py` — uvicorn entry point
- [ ] `requirements.txt` — fastapi, uvicorn, confluent-kafka, zen-engine, psycopg2-binary, pydantic (pinned)
- **Tests**: `tests/test_decision_service.py`
  - test engine evaluates each rule correctly
  - test hot-reload detects new version
  - test /evaluate endpoint (TestClient)
  - test /rules GET and POST
  - test audit record always produced (match and no-match)
  - Coverage ≥ 95%

---

## Phase 7 — Mock LMS

### T09 — lms-mock/
- [ ] `lms_mock/consumer.py` — confluent-kafka Consumer on `feature-decision` (consumer group `lms-mock`); stores to in-memory list
- [ ] `lms_mock/app.py` — FastAPI app with lifespan; starts consumer thread
  - `GET /notifications` — return list of received decisions
  - `GET /healthz`
  - Clearly-commented stubs for: dedup, frequency capping, consent (Nghị định 13/2023)
- [ ] `lms_mock/models.py` — Pydantic model for notification
- [ ] `run.py` — uvicorn entry point
- [ ] `requirements.txt` — fastapi, uvicorn, confluent-kafka, pydantic (pinned)
- **Tests**: `tests/test_lms_mock.py`
  - test consumer stores notification to in-memory list
  - test GET /notifications returns stored items
  - Coverage ≥ 95%

---

## Phase 8 — Smoke Test

### T10 — tests/smoke_test.py
- [ ] Produce 1 synthetic FT event designed to trigger R001 (txn_count_24h >= 5, sum_amount_24h > 500M — pre-seed Redis state)
- [ ] Wait (poll) for message to appear in `feature-decision` (timeout 60s)
- [ ] Assert decision payload has rule_id=R001, offer_code=TIET_KIEM_LINH_HOAT
- [ ] Assert `feature-audit` has a record for the same entity_id
- [ ] Assert `GET /notifications` on lms-mock returns the decision
- **Note**: requires full stack running (docker compose up + all services)

---

## Phase 9 — Documentation

### T11 — README.md
- [ ] Project description and architecture diagram (ASCII)
- [ ] Prerequisites: Docker, Docker Compose, Python 3.11, Java 11+ (for Spark)
- [ ] Setup: `make up && make init && make seed-rules`
- [ ] Run commands per service
- [ ] `make demo` for full end-to-end
- [ ] **Explicit latency caveat**: "Spark Structured Streaming is micro-batch, NOT sub-500 ms. Production low-latency path uses Apache Flink."
- [ ] **Feast offline-connector choice**: document whether `file` or `spark` offline store is used and why
- [ ] Kafka topics reference table
- [ ] Sample curl commands for /evaluate, /rules, /notifications

### T12 — CLAUDE.md
- [ ] Tech stack overview
- [ ] Run/test commands
- [ ] Architecture notes (two-layer streaming: stateless + Redis windowed agg)

---

## Coverage Requirements

| Service | Test file | Min coverage |
|---|---|---|
| infra | tests/test_infra.py | 95% |
| event-generator | tests/test_generator.py | 95% |
| feast_repo | tests/test_feast_repo.py | 95% |
| feature-pipeline | tests/test_feature_pipeline.py | 95% |
| rules | tests/test_rules.py | 95% |
| decision-service | tests/test_decision_service.py | 95% |
| lms-mock | tests/test_lms_mock.py | 95% |

Run command per service:
```bash
pytest tests/<test_file>.py --cov=<module> --cov-report=term-missing --cov-fail-under=95
```

---

## Implementation Order

1. T01 + T02 (infra skeleton) → `make up` green
2. T03 (init scripts) → `make init` green
3. T04 (event generator)
4. T05 (feast repo)
5. T06 (feature pipeline)
6. T07 (rules JDM + seeder)
7. T08 (decision service)
8. T09 (lms mock)
9. T10 (smoke test)
10. T11 + T12 (docs)
