# MiniBank Data Platform

Data platform cho một ngân hàng giả lập. Các worker service liên tục sinh dữ liệu từ nhiều kiểu nguồn khác nhau, và pipeline sẽ **ingest → làm sạch → mô hình hoá → phục vụ phân tích** số dữ liệu đó theo kiến trúc Medallion (Bronze / Silver / Gold) trên Delta Lake.

Đây là dự án học Data Engineering, làm trong 1 tuần bởi 2 người. Core stack: **Spark + Kafka + Delta Lake**.

> 🚧 **Trạng thái:** đang ở giai đoạn lên kế hoạch. Chi tiết phạm vi, phân công và lịch từng ngày xem trong [PLAN.md](PLAN.md).

---

## Bài toán

Dữ liệu của MiniBank nằm rải rác ở 6 hệ thống khác nhau. Platform này gộp chúng lại để trả lời câu hỏi của từng đội nghiệp vụ:

| Người dùng | Câu hỏi | Sản phẩm dữ liệu |
|---|---|---|
| Đội chống gian lận | Có giao dịch gian lận nào đang xảy ra không? (phát hiện trong dưới 1 phút) | `fraud_alerts` |
| Đội đối soát | Giao dịch thẻ có khớp với file settlement không? Lệch ở đâu? | `reconciliation_report` |
| Đội phân tích khách hàng | Bức tranh đầy đủ về một khách hàng: tài khoản, số dư, điểm tín dụng, hành vi trên app | `customer_360`, star schema |
| Mọi đội dùng dữ liệu | Dữ liệu có đáng tin không? | `dq_metrics`, `quarantine` |

Yêu cầu chung: pipeline phải **chịu được dữ liệu bẩn** (trùng, trễ, sai thứ tự, đổi schema, nguồn lỗi), không chết, không mất và không trùng dữ liệu.

---

## Kiến trúc

```
 core-banking (Postgres) ──Debezium──┐
 card-gateway ───────────────────────┼──► Kafka ──► Spark Structured Streaming ──► BRONZE
 mobile-app logs ──Fluent Bit────────┘                    │
                                                          └──► Fraud rules ──► fraud_alerts (Postgres)

 fx-rate-api / credit-bureau-api ──Airflow pull──┐
 settlement CSV (MinIO landing/) ──Airflow───────┴─────────────────────────────► BRONZE

 BRONZE ──Spark batch (Airflow)──► SILVER (clean, dedup, SCD2) ──► GOLD (marts)
                                                                    │
                                                Postgres serving ──► Superset dashboard
```

### Nguồn dữ liệu

| Service | Mô phỏng | Cách ingest |
|---|---|---|
| `core-banking` | Khách hàng, tài khoản, chuyển khoản (Postgres) | CDC: Debezium → Kafka |
| `card-gateway` | Giao dịch thẻ POS / online | Streaming event → Kafka |
| `mobile-app` | Log app: login, OTP, chuyển tiền | Log shipping: Fluent Bit → Kafka |
| `fx-rate-api` | Tỷ giá theo giờ (REST) | API pull bằng Airflow |
| `credit-bureau-api` | Điểm tín dụng (REST, có phân trang và rate limit) | API pull bằng Airflow |
| `settlement-file` | File đối soát CSV cuối ngày | File batch bằng Airflow sensor |

Mỗi generator có **chaos mode** (`CHAOS_LEVEL=0|1|2`) để cố tình sinh dữ liệu bẩn: trùng lặp, đến trễ, sai thứ tự, đổi schema, API lỗi, file gửi lại, giao dịch gian lận. Pipeline phải xử lý các lỗi này mà không chết.

### Tech stack

| Thành phần | Công cụ |
|---|---|
| Container | Docker Compose |
| OLTP nguồn / Serving | Postgres 16 |
| CDC | Debezium (Kafka Connect) |
| Message broker | Kafka (KRaft) hoặc Redpanda |
| Log shipping | Fluent Bit |
| Object storage | MinIO |
| Table format | Delta Lake |
| Processing | Spark 3.5 (PySpark): batch và Structured Streaming |
| Orchestration | Airflow 2.x |
| Data quality | Great Expectations hoặc Soda Core |
| Dashboard | Superset |

---

## Các layer dữ liệu

- **Bronze**: dữ liệu thô, chỉ append, giữ nguyên payload và thêm metadata ingest. Partition theo `ingest_date`.
- **Silver**: dữ liệu đã làm sạch và chuẩn hoá: dedup, ép kiểu, `MERGE` từ CDC, **SCD Type 2** cho `customers` và `credit_scores`. Bản ghi lỗi được đưa vào bảng `quarantine`.
- **Gold**: phục vụ nghiệp vụ: star schema (`dim_customer`, `dim_account`, `dim_date`, `fact_transaction`), `customer_360`, `daily_balance_snapshot`, `reconciliation_report`, `fraud_alerts`, `dq_metrics`.

### Phát hiện gian lận (streaming)

1. **Velocity**: một thẻ có hơn 5 giao dịch trong 2 phút
2. **Số tiền bất thường**: giao dịch lớn hơn 10 lần mức trung bình 30 ngày của khách
3. **Impossible travel**: một thẻ giao dịch ở 2 quốc gia cách nhau dưới 1 giờ
4. **Account takeover**: hơn 3 lần login thất bại, sau đó chuyển tiền trong vòng 10 phút

Giao dịch gian lận được sinh ra có chủ đích sẽ được ghi vào `ground_truth/` để đo precision / recall của các rule.

---

## Chạy dự án

> Phần này sẽ được cập nhật khi đã có `docker-compose.yml`.

Yêu cầu dự kiến:
- Docker và Docker Compose
- Khoảng **16GB RAM** cho toàn bộ stack (máy yếu hơn có thể dùng Redpanda thay Kafka và tắt Superset)

```bash
git clone https://github.com/Nam1305/minibank-data-platform.git
cd minibank-data-platform
cp .env.example .env
docker compose up -d
```

---

## Cấu trúc repo (dự kiến)

```
minibank-data-platform/
├── docker-compose.yml
├── .env.example
├── contracts/        # data contract cho từng nguồn
├── services/         # worker sinh dữ liệu (kèm chaos mode)
├── ingestion/        # cấu hình Debezium, Fluent Bit
├── spark/            # job streaming và batch
├── airflow/dags/
├── quality/          # data quality suites
├── dashboards/       # export Superset
├── ground_truth/
└── docs/             # incidents, tuning, retro
```

---

## Quy ước đóng góp

- `main` luôn chạy được. Mỗi task làm trên một branch `feat/<tên-ngắn>`.
- Mọi PR phải được người còn lại review trước khi merge.
- Sửa data contract trong `contracts/` trước, viết code sau.
- Không commit `.env`, chỉ commit `.env.example`.
- Đặt tên: Kafka topic là `<domain>.<entity>`, bảng là `<layer>.<entity>` (ví dụ `silver.card_transactions`).
