# CLAUDE.md — FT Feature Trigger Demo

## Tech Stack

| Layer | Technology |
|---|---|
| Stream processing | PySpark 3.5.3 Structured Streaming |
| Rules engine | GoRules Zen Engine (`zen` Python module, zen-engine==0.29.0) |
| Feature store | Feast 0.40.0 (online=Redis, offline=file/MinIO) |
| API services | FastAPI 0.111.0 + Uvicorn |
| Messaging | Kafka 3.7 KRaft (bitnami/kafka:3.7) |
| State store | Redis 7.2 (windowed aggregates via sorted sets) |
| Object store | MinIO (S3-compatible, stands in for Dell ECS) |
| Metadata DB | Postgres 16 (JDM rule storage) |

## Run Commands

```bash
make up           # start docker infra
make init         # create topics, buckets, segment parquet, feast apply
make seed-rules   # load JDM rules into Postgres
make run-pipeline # spark-submit feature pipeline
make run-decision # uvicorn decision-service :8001
make run-lms      # uvicorn lms-mock :8002
make run-generator # event generator 50 TPS
make demo         # all services
make test         # all tests
make down         # stop + remove volumes
```

## Test Commands (per service)

Each service has its own venv. Coverage threshold: 95%.

```bash
infra/.venv/bin/python -m pytest infra/tests/ --cov=infra --cov-fail-under=95
event-generator/.venv/bin/python -m pytest event-generator/tests/ --cov=event-generator/event_generator --cov-fail-under=95
feature-pipeline/.venv/bin/python -m pytest feature-pipeline/tests/ --cov=feature-pipeline/feature_pipeline --cov-config=feature-pipeline/.coveragerc --cov-fail-under=95
rules/.venv/bin/python -m pytest rules/tests/ --cov=rules --cov-fail-under=95
decision-service/.venv/bin/python -m pytest decision-service/tests/ --cov=decision-service/decision_service --cov-config=decision-service/.coveragerc --cov-fail-under=95
lms-mock/.venv/bin/python -m pytest lms-mock/tests/ --cov=lms-mock/lms_mock --cov-fail-under=95
```

## Architecture Notes

### Windowed Aggregates
Windowed features (txn_count_1h/24h, sum_amount_24h, avg_amount_7d, distinct_credit_customers_24h)
are maintained in **Redis sorted sets** (ZADD score=epoch_ms, ZRANGEBYSCORE for window queries).
This avoids the 7-day emit delay inherent in Spark's native watermarked window aggregation.
The Spark query still sets a 24h watermark for late-data handling.

### foreachBatch Pattern
The single `foreachBatch` function:
1. Computes stateless features (Spark SQL — no Python UDFs)
2. Updates Redis windowed state + reads back aggregates
3. Joins with broadcast segment DataFrame (loaded from MinIO once)
4. Writes to Kafka `cust-features`
5. Pushes to Feast online store (Redis) via `store.push()`
6. Appends to parquet on MinIO (offline feature log)

### Zen Engine JDM
Import as `import zen`. Create decision with `zen.ZenEngine().create_decision(json_str)`.
Evaluate with `decision.evaluate(context_dict)`. Returns `{"result": {fields...}}`.
Empty result dict `{}` means no rule matched.

### Money / Decimal
`amount` uses `Decimal` in Python and `DecimalType(18,2)` in Spark. Never use `float` for amounts.
