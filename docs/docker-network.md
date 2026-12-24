# Cổng kết nối Docker của MiniBank

Trong Docker dùng tên service làm hostname. Từ máy dev gọi `127.0.0.1` với cổng host bên dưới. Các cổng host có thể đổi trong `.env`.

```mermaid
flowchart LR
    HOST["Máy dev"]
    FRANK["Frankfurter · api.frankfurter.dev:443"]

    subgraph NET["Docker network · minibank_default"]
        PREP["prepare-data"]
        DATA[("data/prepared")]
        CORE["core-banking"]
        PG[("postgres:5432")]
        CARD["card-gateway"]
        LOG[("Volume auth-logs")]
        FLUENT["auth-log-shipper"]
        KAFKA["kafka:19092 nội bộ<br/>:9092 phía host<br/>:29093 controller"]
        FX["fx-rate-api:8000"]
        FICO["credit-bureau-api:8000"]
        FILE["settlement-file"]
        S3[("seaweedfs:8333")]
        SPARK["spark-s3 · Spark job"]
        AIR["airflow:8080"]

        PREP --> DATA
        DATA --> CORE
        DATA --> CARD
        DATA --> FILE
        DATA --> FICO
        CORE -->|"TCP 5432"| PG
        CARD -->|"TCP 19092 · card.transactions"| KAFKA
        CARD --> LOG --> FLUENT
        FLUENT -->|"TCP 19092 · card.auth_logs"| KAFKA
        FILE -->|"HTTP 8333 · landing/settlement"| S3
        SPARK -->|"HTTP 8333 · Delta smoke"| S3
        AIR -.->|"HTTP 8000 · DAG pull dự kiến"| FX
        AIR -.->|"HTTP 8000 · DAG pull dự kiến"| FICO
        AIR -.->|"HTTP 8333 · file sensor dự kiến"| S3
    end

    FX -->|"HTTPS 443"| FRANK
    HOST -->|"5432 → 5432"| PG
    HOST -->|"9092 → 9092"| KAFKA
    HOST -->|"8001 → 8000"| FX
    HOST -->|"8002 → 8000"| FICO
    HOST -->|"8333 → 8333"| S3
    HOST -->|"8080 → 8080"| AIR
```

| Thành phần | Từ container | Từ máy dev |
| --- | --- | --- |
| Postgres | `postgres:5432` | `127.0.0.1:5432` |
| Kafka broker | `kafka:19092` | `localhost:9092` |
| Kafka KRaft controller | `kafka:29093` | — |
| S3 | `http://seaweedfs:8333` | `http://127.0.0.1:8333` |
| FX API | `http://fx-rate-api:8000` | `http://127.0.0.1:8001` |
| Credit bureau API | `http://credit-bureau-api:8000` | `http://127.0.0.1:8002` |
| Airflow UI | `http://airflow:8080` | `http://127.0.0.1:8080` |
| MiniBank UI | `http://ui:8090` | `http://127.0.0.1:8090` |
| Fluent Bit metrics | `http://auth-log-shipper:2020` | — |

Các mũi tên nét đứt là đường kết nối khi làm DAG ingestion. Postgres đã bật logical WAL cho bước Debezium tiếp theo. Spark chạy local trong container nên không cần mở cổng master hoặc Spark UI.
