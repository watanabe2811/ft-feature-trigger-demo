# Tài Liệu Thiết Kế Chi Tiết
# FT Event-Driven Feature & Rules-Trigger System

**Version**: 1.0  
**Date**: 2026-06-25  
**Status**: Demo / PoC

---

## 1. Tổng Quan Hệ Thống

### 1.1 Mục Tiêu

Xây dựng pipeline xử lý sự kiện thời gian thực cho nghiệp vụ ngân hàng bán lẻ:

- **Nguồn dữ liệu**: Giao dịch chuyển tiền (FT) từ core banking
- **Xử lý**: Tính toán feature theo khách hàng, đánh giá rule nghiệp vụ
- **Kết quả**: Quyết định cá nhân hoá (offer/notification) gửi đến LMS

### 1.2 Phạm Vi Demo

| Phạm Vi | Mô Tả |
|---|---|
| In scope | Feature computation, rule evaluation, Kafka messaging, Feast online store, offline log |
| Out of scope | HA deployment, dedup, frequency capping, consent check (Nghị định 13/2023) — LMS responsibility |
| Infra | Single-broker Kafka KRaft, single-node Redis/MinIO/Postgres |

---

## 2. Kiến Trúc Tổng Thể

```
┌─────────────────────────────────────────────────────────────────────────┐
│                           INFRA LAYER                                   │
│   Kafka (KRaft)    Redis       MinIO (S3)      Postgres                 │
│   port 9092        port 6379   port 9000/9001  port 5432                │
└────────┬───────────────┬──────────┬───────────────┬───────────────────-─┘
         │               │          │               │
         ▼               │          │               │
┌─────────────────┐      │          │               │
│  Event Generator│      │          │               │
│  (Python)       │      │          │               │
│  50-500+ TPS    │      │          │               │
└────────┬────────┘      │          │               │
         │ ft-raw-events │          │               │
         ▼               │          │               │
┌──────────────────────────────────────────────────────────┐
│               Feature Pipeline (PySpark 3.5.3)           │
│                                                          │
│  readStream ──▶ parse JSON ──▶ watermark(24h)           │
│                                    │                     │
│                       ┌────────────┴──────────────┐     │
│                       │      foreachBatch          │     │
│                       │                           │     │
│                       │  1. stateless features    │     │
│                       │     (Spark SQL functions) │     │
│                       │  2. windowed agg (Redis)  │     │
│                       │  3. broadcast join (seg)  │     │
│                       │                           │     │
│                       │  ──▶ Kafka cust-features  │     │
│                       │  ──▶ Feast online (Redis) │     │
│                       │  ──▶ Parquet on MinIO     │     │
│                       └───────────────────────────┘     │
└──────────────────────────────────────────────────────────┘
         │ cust-features
         ▼
┌──────────────────────────────────────────────────────────┐
│           Decision Service (FastAPI + Zen Engine)        │
│                                                          │
│  Consumer thread ──▶ load_decision(JDM) ──▶ evaluate    │
│                                                          │
│  On match:   ──▶ Kafka feature-decision                  │
│  Always:     ──▶ Kafka feature-audit                     │
│                                                          │
│  Hot-reload: Postgres poll every 10s                     │
│  Horizontal: consumer group (share partitions)           │
└──────────────────────────────────────────────────────────┘
         │ feature-decision
         ▼
┌───────────────────────────────┐
│   Mock LMS (FastAPI)          │
│   GET /notifications          │
│   [Stubs: dedup, freq-cap,    │
│    consent Nghị định 13/2023] │
└───────────────────────────────┘
```

---

## 3. Chi Tiết Các Thành Phần

### 3.1 Event Generator (`event-generator/`)

**Mục đích**: Sinh dữ liệu giao dịch FT tổng hợp để demo

**Thiết kế**:
- Pool cố định 200 khách hàng (`debit_customer_001` … `debit_customer_200`)
- Phân phối tiền tệ: VND 70%, USD 20%, EUR 10%
- `amount` luôn là `Decimal` — không bao giờ dùng `float`
- TPS configurable qua `--tps` (default 50, max test > 500)

**FT Event Schema**:
```json
{
  "ft_id":           "uuid-v4",
  "credit_customer": "debit_customer_042",
  "credit_account":  "ACC0420001",
  "debit_customer":  "debit_customer_007",
  "debit_account":   "ACC0070001",
  "amount":          "1500000.00",
  "ccy":             "VND",
  "f3_time":         "2024-06-15T10:30:00+00:00"
}
```

**Throughput**:
| Mode | TPS | Dùng cho |
|---|---|---|
| Default | 50 | Demo thường ngày |
| High-load | 500+ | Load test |

---

### 3.2 Feature Pipeline (`feature-pipeline/`)

**Tech**: PySpark 3.5.3 Structured Streaming

#### 3.2.1 Luồng Xử Lý

```
Kafka ft-raw-events
    │
    ▼ parse JSON với explicit schema (FT_EVENT_SCHEMA)
    │
    ▼ withWatermark("f3_time", "24 hours")
    │
    ▼ foreachBatch(process_batch)
         │
         ├─ compute_stateless(micro_batch_df)
         │     ├─ ingestion_ts = current_timestamp()
         │     ├─ vnd_equivalent = amount × rate[ccy]
         │     ├─ is_high_value = vnd_equivalent > 100,000,000
         │     └─ hour_of_day = hour(f3_time)
         │
         ├─ update_windows(rows, redis)   ← Redis ZADD
         ├─ fetch_windows(customer, redis) ← Redis ZRANGEBYSCORE
         │     ├─ txn_count_1h
         │     ├─ txn_count_24h
         │     ├─ sum_amount_24h
         │     ├─ avg_amount_7d
         │     └─ distinct_credit_customers_24h (HyperLogLog)
         │
         ├─ enrich_with_segment(df, broadcast_segment)
         │     └─ customer_segment ∈ {MASS, PRIORITY, SME}
         │
         ├─ write_to_kafka(feature_df, producer, "cust-features")
         ├─ push_to_feast(feature_df, store)
         └─ write_to_offline(feature_df, "s3a://warehouse/feature_log/")
```

#### 3.2.2 Feature Schema đầu ra

| Feature | Type | Mô tả |
|---|---|---|
| `debit_customer` | string | Entity ID |
| `amount` | decimal(18,2) | Số tiền giao dịch |
| `ccy` | string | Tiền tệ |
| `is_high_value` | boolean | VND equiv > 100M |
| `hour_of_day` | int | Giờ giao dịch (0–23) |
| `txn_count_1h` | int | Số GD trong 1h |
| `txn_count_24h` | int | Số GD trong 24h |
| `sum_amount_24h` | float | Tổng tiền 24h |
| `avg_amount_7d` | float | TB tiền 7 ngày |
| `distinct_credit_customers_24h` | int | Số người nhận khác nhau 24h (approx) |
| `customer_segment` | string | MASS/PRIORITY/SME |
| `f3_time` | timestamp | Event time giao dịch |

#### 3.2.3 Windowed Aggregates — Thiết Kế Redis

Thay vì dùng Spark native windowed aggregation (emit sau khi cửa sổ đóng — 7 ngày + watermark), hệ thống dùng **Redis Sorted Sets** với score = epoch milliseconds:

```
Key pattern:       txn:{customer}:ts
Member format:     {epoch_ms}:{ft_id}
Score:             epoch_ms (event time)

Window query:      ZRANGEBYSCORE key (now - window_ms) +inf

Key TTL:           7 days + 1 hour buffer
```

```
Key:               amt:{customer}:ts
Member format:     {epoch_ms}:{ft_id}:{amount}
Score:             epoch_ms
```

```
Key:               hll:{customer}:24h
Type:              HyperLogLog (PFADD / PFCOUNT)
TTL:               25 hours
```

**Tại sao không dùng Spark window?**
- Spark `groupBy(window("f3_time", "7 days"))` với watermark 24h sẽ emit kết quả sau 7 days + 24h = không phù hợp real-time
- Redis sorted set cho phép query instant với độ phức tạp O(log N + M)
- Pattern này chuẩn production cho real-time feature store

#### 3.2.4 Spark JARs (spark-submit --packages)

```
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3
org.apache.hadoop:hadoop-aws:3.3.4
com.amazonaws:aws-java-sdk-bundle:1.12.262
```

#### 3.2.5 Checkpoint

Checkpoint lưu trên MinIO: `s3a://checkpoints/feature-pipeline/`  
Đảm bảo exactly-once semantics cho offset tracking.

---

### 3.3 Feast Repository (`feast_repo/`)

**Version**: feast==0.40.0  
**Offline store**: `file` (MinIO via S3-compatible env vars)  
**Online store**: Redis

**Entities**:
```python
Entity(name="debit_customer", join_keys=["debit_customer"])
```

**Feature View**: `ft_features` — TTL 7 ngày, 11 features  
**Push Source**: `ft_push_source` — nhận data từ Spark foreachBatch

**Push flow trong foreachBatch**:
```python
store.push("ft_push_source", pandas_df, to="online")
```

**Ghi chú offline store**: Feature log offline được Spark ghi trực tiếp vào parquet trên MinIO — không đi qua Feast materialization. Feast's offline store (`file`) được dùng cho retrieval lịch sử nếu cần.

---

### 3.4 Decision Service (`decision-service/`)

**Tech**: FastAPI 0.111.0 + GoRules Zen Engine (zen==0.29.0)

#### 3.4.1 Luồng Xử Lý

```
startup (lifespan)
    │
    ├─ load_active_rules(postgres) → dict{rule_set: {version, jdm_json}}
    ├─ start_rule_reload_thread(every 10s)  ← hot-reload
    └─ start_consumer_thread(cust-features)
              │
              ▼ for each feature message:
              │
              ├─ for each active rule:
              │     decision = ZenEngine.create_decision(jdm_json)
              │     result = decision.evaluate(feature_vector)
              │
              │     if matched:
              │         produce → feature-decision
              │         increment rules_fired
              │
              │     always:
              │         produce → feature-audit
              │
              └─ increment messages_processed
```

#### 3.4.2 JDM Rule Format (GoRules Zen Engine)

```json
{
  "nodes": [
    {"id": "in",  "type": "inputNode",         "position": {...}},
    {"id": "dt",  "type": "decisionTableNode",  "position": {...},
     "content": {
       "hitPolicy": "first",
       "inputs":  [{"id": "i1", "field": "txn_count_24h", "type": "numeric"}],
       "outputs": [{"id": "o1", "field": "offer_code",    "type": "text"}],
       "rules":   [{"_id": "r1", "i1": ">= 5", "o1": "\"TIET_KIEM_LINH_HOAT\""}]
     }
    },
    {"id": "out", "type": "outputNode",         "position": {...}}
  ],
  "edges": [
    {"id": "e1", "sourceId": "in",  "targetId": "dt"},
    {"id": "e2", "sourceId": "dt",  "targetId": "out"}
  ]
}
```

**Condition syntax**:
| Kiểu | Ví dụ |
|---|---|
| Numeric | `>= 5`, `> 500000000` |
| Text | `"USD"` (với dấu nháy trong string JSON) |
| Boolean | `true`, `false` |

#### 3.4.3 Hot-Reload Rules

- Background thread poll Postgres mỗi 10 giây
- Query `SELECT rule_set, version, jdm_json FROM jdm_rules WHERE active = TRUE`
- Cập nhật in-memory dict với lock (thread-safe)
- Không cần restart service khi thay đổi rule

#### 3.4.4 Postgres Schema

```sql
CREATE TABLE jdm_rules (
    id          SERIAL PRIMARY KEY,
    rule_set    VARCHAR(50) NOT NULL,
    version     INTEGER NOT NULL,
    jdm_json    JSONB NOT NULL,
    active      BOOLEAN NOT NULL DEFAULT TRUE,
    created_at  TIMESTAMP DEFAULT NOW()
);

CREATE UNIQUE INDEX idx_jdm_rules_active ON jdm_rules (rule_set)
WHERE active = TRUE;
```

#### 3.4.5 Decision Payload

```json
{
  "entity_id":    "debit_customer_007",
  "rule_id":      "R001",
  "offer_code":   "TIET_KIEM_LINH_HOAT",
  "channel":      "PUSH",
  "eval_ts":      "2024-06-15T10:30:05.123456+00:00",
  "jdm_version":  1
}
```

#### 3.4.6 REST API

| Method | Path | Mô tả |
|---|---|---|
| POST | `/evaluate` | Sync eval cho testing |
| GET | `/rules` | Danh sách active rules |
| POST | `/rules` | Insert JDM version mới (deactivate cũ) |
| GET | `/healthz` | Health check |
| GET | `/metrics` | Counter: messages_processed, rules_fired, errors |

---

### 3.5 Mock LMS (`lms-mock/`)

**Tech**: FastAPI 0.111.0

**Lưu ý thiết kế**: LMS thực tế phải implement:

1. **Deduplication**: Loại bỏ offer trùng lặp trong window thời gian
2. **Frequency capping**: Giới hạn số notification mỗi khách hàng mỗi kênh mỗi ngày
3. **Consent check (Nghị định 13/2023)**: Kiểm tra đồng ý nhận thông tin marketing trước khi gửi

Ba trách nhiệm này thuộc về LMS theo thiết kế đã thống nhất — không implement trong demo.

| Endpoint | Mô tả |
|---|---|
| `GET /notifications` | Danh sách quyết định nhận được |
| `DELETE /notifications` | Xoá danh sách (để test) |
| `GET /healthz` | Health check |

---

## 4. Business Rules

### 4.1 Danh Sách Rules

| Rule | Tên | Điều Kiện | Offer Code |
|---|---|---|---|
| R001 | High-Activity Saver | `txn_count_24h >= 5 AND sum_amount_24h > 500,000,000` | `TIET_KIEM_LINH_HOAT` |
| R002 | FX Remittance | `is_high_value == true AND ccy == "USD"` | `FX_REMITTANCE` |
| R003 | SME Upsell | `distinct_credit_customers_24h >= 10` | `SME_PAYROLL` |
| R004 | Priority Wealth | `customer_segment == "PRIORITY" AND avg_amount_7d > 200,000,000` | `PRIORITY_WEALTH` |

### 4.2 Luồng Insert Rule Mới (Hot-Reload)

```
POST /rules
    │
    ├─ UPDATE jdm_rules SET active=FALSE WHERE rule_set=? AND active=TRUE
    ├─ INSERT INTO jdm_rules (...) VALUES (..., TRUE)
    ├─ load_active_rules()  ← reload ngay
    └─ _on_rules_reload(new_rules)  ← cập nhật in-memory
```

---

## 5. Data Flow Chi Tiết

### 5.1 Happy Path (R001 Fire)

```
T+0s   Generator: gửi 5 GD VND > 100M cho debit_customer_007
T+30s  Spark micro-batch: xử lý batch
         - txn_count_24h = 5 (Redis ZADD 5 entries)
         - sum_amount_24h = 600,000,000 (tổng từ Redis)
         - is_high_value = false (mỗi GD < 100M)
         - customer_segment = "MASS" (từ broadcast join)
T+30s  Kafka cust-features: feature vector gửi cho c_007
T+30s  Feast Redis: online store cập nhật
T+30s  MinIO: parquet append
T+31s  Decision Service: nhận feature từ Kafka
         - R001: 5 >= 5 AND 600M > 500M → MATCH
         - R002: false AND "VND" → no match
         - R003: 3 < 10 → no match
         - R004: "MASS" ≠ "PRIORITY" → no match
T+31s  Kafka feature-decision: {entity_id: c007, rule_id: R001, offer_code: TIET_KIEM_LINH_HOAT}
T+31s  Kafka feature-audit: 4 records (1 match, 3 no-match)
T+32s  LMS Mock: nhận decision, lưu vào memory
T+32s  GET /notifications: [{entity_id: c007, offer_code: TIET_KIEM_LINH_HOAT, ...}]
```

### 5.2 Kafka Topics Flow

```
ft-raw-events  ──▶  feature-pipeline  ──▶  cust-features
                                               │
                                               ▼
                                      decision-service  ──▶  feature-decision  ──▶  lms-mock
                                                         ──▶  feature-audit
```

---

## 6. Thiết Kế Dữ Liệu

### 6.1 Customer Segment Reference (MinIO)

**Path**: `s3a://segment-ref/customer_segment.parquet`

```
Schema:
  customer_id: string (debit_customer_001 … debit_customer_200)
  segment:     string (MASS 60%, PRIORITY 20%, SME 20%)
```

Được generate một lần khi `make init` và được load như broadcast DataFrame trong Spark.

### 6.2 Offline Feature Log (MinIO)

**Path**: `s3a://warehouse/feature_log/`

```
Partitioned by: event_date (YYYY-MM-DD)

Columns: tất cả feature columns + event_date
Format:  Parquet (append mode)
```

### 6.3 Redis Key Schema

| Key Pattern | Kiểu | Mô tả | TTL |
|---|---|---|---|
| `txn:{customer}:ts` | Sorted Set | Timestamps giao dịch | 7d + 1h |
| `amt:{customer}:ts` | Sorted Set | Timestamps + amounts | 7d + 1h |
| `hll:{customer}:24h` | HyperLogLog | Distinct credit customers | 25h |
| Feast online keys | Hash | Feast managed | TTL 7d |

---

## 7. Constraints & Design Decisions

### 7.1 Quyết Định Kiến Trúc

| Quyết Định | Lựa Chọn | Lý Do |
|---|---|---|
| Windowed aggregates | Redis sorted sets | Spark native window emit quá chậm (7d + watermark) cho real-time |
| Offline store | Parquet trực tiếp trên MinIO | Iceberg-Spark-MinIO JAR integration có rủi ro trong demo; parquet đơn giản hơn và đủ dùng |
| Feast offline connector | `file` (không phải `spark`) | Spark offline store cần running Spark session bên trong Feast — quá nặng cho demo |
| Money type | `Decimal` / `DecimalType(18,2)` | Tránh sai số floating-point trong nghiệp vụ tài chính |
| VND rates | Hardcode (USD=25000, EUR=27000) | Demo — production cần FX rate service |
| Rule evaluation | Mỗi rule là 1 JDM graph độc lập | Dễ add/remove rule mà không ảnh hưởng nhau |

### 7.2 Production Gap (Demo Limitations)

| Limitation | Production Solution |
|---|---|
| Micro-batch latency 10-60s | Apache Flink cho sub-500ms path |
| Single Kafka broker | 3+ broker cluster, rack-aware replication |
| Redis single node | Redis Cluster / Sentinel HA |
| MinIO single node | Dell ECS (S3-compatible) cluster |
| In-memory notifications | LMS database với dedup + frequency cap |
| No schema registry | Confluent Schema Registry + Avro/Protobuf |
| No auth/TLS | mTLS cho Kafka, IAM cho MinIO |
| No monitoring | Prometheus + Grafana |
| VND rate hardcoded | FX rate service tích hợp |

---

## 8. Testing Strategy

### 8.1 Test Coverage Summary

| Module | Tests | Coverage | Approach |
|---|---|---|---|
| infra | 17 | 96% | Unit + mock boto3/confluent |
| event-generator | 26 | 100% | Unit + mock Producer |
| feature-pipeline | 47 | 100% | PySpark local mode + mock Redis/Feast |
| rules | 26 | 97% | Real zen-engine + mock psycopg2 |
| decision-service | 40 | 99% | Real zen-engine + mock Kafka/Postgres + TestClient |
| lms-mock | 13 | 100% | Mock Kafka + TestClient |
| **Total** | **169** | **99%** | |

### 8.2 Test Patterns

**PySpark tests** — dùng `SparkSession.builder.master("local[2]")`, timezone UTC, không cần cluster

**Zen Engine tests** — dùng engine thật với JDM JSON thật, không mock rules

**FastAPI tests** — `TestClient` với lifespan mocked (Kafka/Postgres không cần chạy)

**Coverage exclusions** — `pipeline.py` (Spark streaming orchestration không unit-testable), `run.py` (entry points)

### 8.3 Smoke Test (`tests/smoke_test.py`)

End-to-end test yêu cầu toàn bộ stack đang chạy:
1. Produce 1 FT event cho khách hàng có đủ Redis state kích hoạt R001
2. Đợi (poll max 60s) message xuất hiện trong `feature-decision`
3. Assert `rule_id=R001`, `offer_code=TIET_KIEM_LINH_HOAT`
4. Assert `feature-audit` có record cho entity đó
5. Assert `GET /notifications` trả về decision

---

## 9. Deployment Architecture

### 9.1 Demo (Docker Compose — Single Machine)

```yaml
Services:
  kafka:     bitnami/kafka:3.7 (KRaft)     port 9092
  redis:     redis:7.2-alpine               port 6379
  minio:     minio/minio                    port 9000, 9001
  postgres:  postgres:16-alpine             port 5432

Local processes (non-containerised):
  feature-pipeline:   spark-submit (local[*])
  decision-service:   uvicorn :8001
  lms-mock:           uvicorn :8002
  event-generator:    python run.py --tps 50
```

### 9.2 Production Reference Architecture

```
                    ┌──────────────────────────────────────┐
                    │         Kubernetes Cluster           │
                    │                                      │
  Core Banking ──▶  │  Kafka 3+ brokers (KRaft)           │
  (CDC / API)       │  3 partitions/topic, RF=3            │
                    │                                      │
                    │  Feature Pipeline (Apache Flink)     │ ← Sub-500ms path
                    │   StatefulSet, 3 replicas           │
                    │   Checkpoint: S3/ECS                 │
                    │                                      │
                    │  Feature Pipeline (PySpark)          │ ← Batch/large-window
                    │   Spark on K8s                      │
                    │                                      │
                    │  Decision Service                    │
                    │   Deployment, HPA, 3+ replicas      │
                    │   Consumer group: decision-service   │
                    │                                      │
                    │  LMS Integration                     │
                    │   + Dedup (Redis bloom filter)       │
                    │   + Freq cap (Redis counter + TTL)   │
                    │   + Consent (DB check)               │
                    └──────────────────────────────────────┘
                              │              │
                    ┌─────────┴──┐    ┌──────┴──────┐
                    │ Redis      │    │ Dell ECS     │
                    │ Cluster    │    │ (S3)         │
                    │ (online    │    │ (offline     │
                    │  store)    │    │  feature log)│
                    └────────────┘    └─────────────-┘
                              │
                    ┌─────────┴──────────┐
                    │   Postgres RDS     │
                    │   (JDM rules)      │
                    └────────────────────┘
```

### 9.3 Latency Profile

| Stage | Demo (Spark) | Production (Flink) |
|---|---|---|
| FT event → Kafka | < 10ms | < 10ms |
| Kafka → feature compute | 10–60s (micro-batch) | 100–300ms |
| Feature → rule eval | < 100ms | < 100ms |
| Rule eval → LMS decision | < 50ms | < 50ms |
| **End-to-end** | **10–120s** | **< 500ms** |

---

## 10. Vận Hành

### 10.1 Quick Start

```bash
git clone git@github.com:watanabe2811/ft-feature-trigger-demo.git
cd ft-feature-trigger-demo
cp .env.example .env

make up          # khởi động infra
make init        # tạo topics, buckets, segment parquet, feast apply
make seed-rules  # load rules vào Postgres
make demo        # chạy tất cả services
```

### 10.2 Kiểm Tra End-to-End

```bash
# 1. Xem notifications
curl http://localhost:8002/notifications

# 2. Xem metrics
curl http://localhost:8001/metrics

# 3. Test sync eval
curl -X POST http://localhost:8001/evaluate \
  -H "Content-Type: application/json" \
  -d '{
    "debit_customer": "debit_customer_007",
    "amount": 10000000.0,
    "ccy": "VND",
    "is_high_value": false,
    "hour_of_day": 10,
    "txn_count_1h": 2,
    "txn_count_24h": 6,
    "sum_amount_24h": 700000000,
    "avg_amount_7d": 50000000,
    "distinct_credit_customers_24h": 3,
    "customer_segment": "MASS"
  }'

# 4. Insert rule mới
curl -X POST http://localhost:8001/rules \
  -H "Content-Type: application/json" \
  -d '{"rule_set": "R001", "jdm_json": {...}}'
```

### 10.3 Troubleshooting

| Triệu Chứng | Nguyên Nhân | Fix |
|---|---|---|
| Spark không connect Kafka | Kafka chưa ready | Đợi healthcheck pass: `docker compose ps` |
| Feast apply fail | Redis chưa sẵn sàng | Kiểm tra `docker compose logs redis` |
| MinIO connection refused | Port 9000 bị block | Kiểm tra firewall / port binding |
| Không có notifications | Spark trigger interval quá dài | Giảm `trigger_interval` trong config |
| `psycopg2.OperationalError` | Postgres chưa ready | Chạy `make up && sleep 10 && make seed-rules` |

---

## 11. Phụ Lục

### 11.1 Environment Variables

| Variable | Default | Mô tả |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka address |
| `REDIS_HOST` | `localhost` | Redis host |
| `REDIS_PORT` | `6379` | Redis port |
| `MINIO_ENDPOINT` | `http://localhost:9000` | MinIO endpoint |
| `MINIO_ACCESS_KEY` | `minioadmin` | MinIO access key |
| `MINIO_SECRET_KEY` | `minioadmin` | MinIO secret key |
| `POSTGRES_HOST` | `localhost` | Postgres host |
| `POSTGRES_DB` | `ftdemo` | Database name |
| `POSTGRES_USER` | `ftdemo` | DB user |
| `POSTGRES_PASSWORD` | `ftdemo` | DB password |
| `KAFKA_TOPIC_RAW` | `ft-raw-events` | Source topic |
| `KAFKA_TOPIC_FEATURES` | `cust-features` | Feature topic |
| `KAFKA_TOPIC_DECISION` | `feature-decision` | Decision topic |
| `KAFKA_TOPIC_AUDIT` | `feature-audit` | Audit topic |

### 11.2 Dependency Versions

| Package | Version | Service |
|---|---|---|
| pyspark | 3.5.3 | feature-pipeline |
| feast | 0.40.0 | feature-pipeline, feast_repo |
| zen-engine | 0.29.0 | decision-service, rules |
| confluent-kafka | 2.4.0 | all services |
| fastapi | 0.111.0 | decision-service, lms-mock |
| uvicorn | 0.30.0 | decision-service, lms-mock |
| psycopg2-binary | 2.9.9 | decision-service, rules |
| redis (py) | 5.0.8 | feature-pipeline |
| boto3 | 1.34.69 | infra, feature-pipeline |
| pandas | 2.2.2 | feature-pipeline, event-generator |
| pyarrow | 15.0.2 | feature-pipeline, infra |
