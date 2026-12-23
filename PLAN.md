# MiniBank Data Platform — Kế hoạch dự án

> Dự án học tập Data Engineering · 2 người · 1 tuần
> Domain: Banking · Core: Spark + Kafka + Delta Lake

---

## 1. Bài toán và mục tiêu

Xây dựng một **data platform cho một ngân hàng giả lập (MiniBank)**. Các worker service liên tục sinh dữ liệu từ nhiều loại nguồn khác nhau (database, event, log, API, file). Nhóm sẽ thiết kế và vận hành pipeline để **ingest → làm sạch → mô hình hoá → phục vụ phân tích** số dữ liệu đó.

### 1.1 Bài toán nghiệp vụ

Dữ liệu của MiniBank nằm rải rác ở 6 hệ thống, mỗi hệ thống có định dạng, tốc độ và mức độ "bẩn" riêng. Chưa có nơi nào gộp chúng lại, nên các đội nghiệp vụ không trả lời được câu hỏi của mình:

| Người dùng | Câu hỏi cần trả lời | Yêu cầu | Sản phẩm dữ liệu |
|---|---|---|---|
| Đội chống gian lận | Có giao dịch gian lận nào đang xảy ra không? | Phát hiện trong **dưới 1 phút** | `fraud_alerts` |
| Đội đối soát | Giao dịch thẻ trong hệ thống có khớp với file settlement của tổ chức thẻ không? Lệch ở đâu? | Có báo cáo mỗi ngày, chỉ đúng giao dịch lệch | `reconciliation_report` |
| Đội phân tích khách hàng | Khi gộp mọi nguồn lại thì một khách hàng trông như thế nào: tài khoản, tổng số dư (quy đổi VND), điểm tín dụng, hành vi trên app? Thông tin khách thay đổi ra sao theo thời gian? | Dữ liệu cập nhật hằng ngày, giữ lịch sử | `customer_360`, star schema, `daily_balance_snapshot` |
| Mọi đội dùng dữ liệu | Dữ liệu có đáng tin không? | Đo được số bản ghi trùng, trễ, lỗi theo từng nguồn | `dq_metrics`, `quarantine` |

**Yêu cầu chung cho platform:** pipeline phải **chịu được dữ liệu bẩn**, tức là không chết, không mất và không trùng dữ liệu khi gặp event trùng, event đến trễ, sai thứ tự, đổi schema, API lỗi hoặc file gửi lại. Chaos mode (mục 3.1) và kịch bản demo (mục 7) dùng để kiểm chứng yêu cầu này.

**Thứ tự ưu tiên khi phải cắt phạm vi:** dữ liệu đáng tin (ingest đúng, không mất, không trùng) → đối soát và Customer 360 → phát hiện gian lận real-time → dashboard.

### 1.2 Mục tiêu học tập

Bài toán nghiệp vụ là giả lập. Mục tiêu thật của dự án là học Data Engineering từ đầu đến cuối.

**Sau dự án, mỗi thành viên cần làm được:**
- Ingest dữ liệu theo 5 pattern: CDC, streaming event, log shipping, API pull, file batch
- Xây Medallion architecture (Bronze / Silver / Gold) trên Delta Lake
- Viết job Spark batch và Spark Structured Streaming (watermark, state, checkpoint)
- Xử lý dữ liệu bẩn: trùng lặp, đến trễ, sai thứ tự, đổi schema
- Mô hình hoá dữ liệu: star schema, SCD Type 2
- Orchestrate bằng Airflow, kiểm tra chất lượng dữ liệu, đọc Spark UI để tối ưu job

---

## 2. Vai trò

Cả hai cùng đóng vai **Data Engineer**. Việc được chia **theo luồng pipeline**, không chia theo chuyên môn, để ai cũng phải làm DE từ đầu đến cuối.

| | Người A | Người B |
|---|---|---|
| Sở hữu chính | **Luồng streaming** (CDC, Kafka, Spark Streaming, fraud) | **Luồng batch** (API, file, Airflow, Silver/Gold) |
| Phụ trách thêm | Viết các worker service sinh data (ngày 1–2) | Hạ tầng lakehouse (MinIO, Delta, Spark, Airflow) |
| Review | Mọi PR của B | Mọi PR của A |

Ngày 6 hai người **đổi vai**: mỗi người review và tối ưu luồng của người kia.

---

## 3. Nguồn dữ liệu (worker services)

| # | Service | Mô phỏng | Kiểu nguồn | Cách ingest | Tần suất |
|---|---|---|---|---|---|
| 1 | `core-banking` | Hệ thống lõi: khách hàng, tài khoản, chuyển khoản | Postgres (OLTP) | **CDC**: Debezium → Kafka | Liên tục |
| 2 | `card-gateway` | Cổng thanh toán thẻ (POS / online) | Event JSON → Kafka | **Streaming** | ~10–50 event/s |
| 3 | `mobile-app` | App ngân hàng: login, OTP, xem số dư, chuyển tiền | File log JSON | **Log shipping**: Fluent Bit → Kafka | Liên tục |
| 4 | `fx-rate-api` | Đối tác cung cấp tỷ giá | REST API (FastAPI) | **API pull**: Airflow | Mỗi giờ |
| 5 | `credit-bureau-api` | Trung tâm thông tin tín dụng | REST API, có phân trang và rate limit | **API pull**: Airflow | Mỗi ngày |
| 6 | `settlement-file` | File đối soát cuối ngày từ tổ chức thẻ | CSV thả vào MinIO bucket `landing/` | **File batch**: Airflow sensor | Mỗi ngày |

### 3.1 Chaos mode

Mỗi generator có biến môi trường `CHAOS_LEVEL=0|1|2` để cố tình sinh dữ liệu bẩn:

| Lỗi | Áp dụng cho | Pipeline phải xử lý thế nào |
|---|---|---|
| Event trùng lặp | card-gateway, mobile-app | Dedup theo `event_id` |
| Event đến trễ (5–30 phút) | card-gateway | Watermark, cập nhật lại aggregate |
| Sai thứ tự | CDC, card-gateway | Lấy bản mới nhất theo `updated_at` / LSN |
| Null / sai định dạng / số tiền âm | tất cả | Đẩy vào bảng `quarantine`, không làm chết job |
| Đổi schema (thêm cột) | core-banking, card-gateway | Schema evolution, không vỡ pipeline |
| API lỗi 500 / 429 / timeout | fx-rate-api, credit-bureau-api | Retry + exponential backoff, idempotent |
| File thiếu / đến muộn / bị gửi lại | settlement-file | Sensor timeout, không ingest trùng |
| Giao dịch gian lận theo pattern | card-gateway, mobile-app | Bị bắt bởi fraud rules (dùng làm ground truth) |

Các event gian lận cố ý sinh ra được ghi riêng vào `ground_truth/fraud_injected.jsonl` để đo xem pipeline bắt được bao nhiêu.

---

## 4. Kiến trúc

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

### 4.1 Tech stack

| Thành phần | Công cụ | Ghi chú |
|---|---|---|
| Container | Docker Compose | Một lệnh `docker compose up` chạy toàn bộ |
| OLTP nguồn | Postgres 16 | Bật `wal_level=logical` cho Debezium |
| CDC | Debezium (Kafka Connect) | |
| Message broker | Kafka (KRaft, 1 node) | Máy yếu thì thay bằng Redpanda |
| Log shipping | Fluent Bit | |
| Object storage | MinIO | Thay cho S3 |
| Table format | Delta Lake | |
| Processing | Spark 3.5 (PySpark) | |
| Orchestration | Airflow 2.x (LocalExecutor) | |
| Data quality | Great Expectations hoặc Soda Core | Chọn một cái ở ngày 1 |
| Serving | Postgres | |
| Dashboard | Superset | |

> ⚠️ Cả stack cần khoảng **16GB RAM**. Giới hạn `mem_limit` cho từng container trong docker-compose.

---

## 5. Data layers

### Bronze: dữ liệu thô, chỉ append
- Giữ nguyên payload gốc, thêm metadata: `_ingested_at`, `_source`, `_kafka_offset` / `_file_name`
- Partition theo `ingest_date`
- Không filter, không transform

### Silver: dữ liệu sạch, đã chuẩn hoá
| Bảng | Nguồn | Xử lý chính |
|---|---|---|
| `customers` | CDC | **SCD Type 2** (`valid_from`, `valid_to`, `is_current`) |
| `accounts` | CDC | `MERGE` upsert, xử lý delete |
| `transfers` | CDC | Dedup, ép kiểu, chuẩn hoá tiền tệ |
| `card_transactions` | card-gateway | Dedup theo `event_id`, xử lý event đến trễ |
| `app_events` | mobile-app | Parse log, sessionize |
| `fx_rates` | fx-rate-api | Mỗi cặp tiền một bản ghi mỗi giờ |
| `credit_scores` | credit-bureau-api | SCD Type 2 |
| `settlements` | settlement-file | Ép schema, kiểm tra tổng dòng (trailer) |
| `quarantine` | tất cả | Bản ghi lỗi kèm lý do |

### Gold: phục vụ nghiệp vụ
| Mart | Mô tả |
|---|---|
| `dim_customer`, `dim_account`, `dim_date`, `fact_transaction` | Star schema |
| `customer_360` | Thông tin khách, số tài khoản, tổng số dư (quy đổi VND), điểm tín dụng, hành vi trên app |
| `daily_balance_snapshot` | Số dư cuối ngày của từng tài khoản |
| `reconciliation_report` | Giao dịch thẻ trong hệ thống so với file settlement: khớp / thiếu / lệch số tiền |
| `fraud_alerts` | Alert real-time (do luồng streaming ghi) |
| `dq_metrics` | Số bản ghi vào, bị loại, trùng, trễ theo từng nguồn và từng ngày |

### Fraud rules (streaming)
1. **Velocity**: cùng một thẻ có hơn 5 giao dịch trong 2 phút
2. **Số tiền bất thường**: giao dịch lớn hơn 10 lần mức trung bình 30 ngày của khách
3. **Impossible travel**: cùng một thẻ giao dịch ở 2 quốc gia cách nhau dưới 1 giờ
4. **Account takeover**: hơn 3 lần login thất bại, rồi chuyển tiền trong vòng 10 phút (join `app_events` với `transfers`)

---

## 6. Kế hoạch theo ngày

### Ngày 1: Nền móng (cả hai)
- [ ] Tạo repo, quy ước branch và PR (xem mục 8)
- [ ] `docker-compose.yml`: Postgres, Kafka, MinIO, Spark, Airflow chạy được
- [ ] Chốt **data contract** cho 6 nguồn trong `contracts/` (field, kiểu, ý nghĩa, khoá chính)
- [ ] Chọn công cụ data quality (Great Expectations hoặc Soda)
- [ ] **A**: khung code chung cho generator (config, chaos mode, ghi ground truth)
- [ ] **B**: Spark đọc và ghi được Delta trên MinIO, Airflow chạy được một DAG hello world

### Ngày 2: Ingestion
- [ ] **A**: `core-banking` (schema Postgres + worker sinh khách, tài khoản, chuyển khoản)
- [ ] **A**: Debezium connector → Kafka topic `cdc.public.*`
- [ ] **A**: `card-gateway` → topic `card.transactions`
- [ ] **B**: `fx-rate-api`, `credit-bureau-api` (FastAPI, phân trang, rate limit, lỗi giả)
- [ ] **B**: DAG pull API → Bronze (retry, backoff, idempotent theo `execution_date`)
- [ ] **B**: generator `settlement-file` + DAG sensor → Bronze

### Ngày 3: Bronze hoàn chỉnh → Silver
- [ ] **A**: `mobile-app` ghi log + Fluent Bit → topic `app.logs`
- [ ] **A**: Spark Streaming Kafka → Bronze cho cả 3 topic (checkpoint riêng cho từng stream)
- [ ] **A**: Silver `card_transactions`, `app_events` (watermark + dedup)
- [ ] **B**: Silver `accounts`, `transfers` bằng `MERGE` từ CDC
- [ ] **B**: Silver `customers`, `credit_scores` dạng **SCD2**
- [ ] **B**: Silver `fx_rates`, `settlements`, bảng `quarantine`

### Ngày 4: Gold + Fraud
- [ ] **A**: 4 fraud rule bằng Structured Streaming → `fraud_alerts`
- [ ] **A**: Script so sánh `fraud_alerts` với ground truth (precision / recall)
- [ ] **B**: Star schema + `customer_360` + `daily_balance_snapshot`
- [ ] **B**: `reconciliation_report`
- [ ] **B**: DAG tổng `daily_pipeline`: Bronze → Silver → Gold, chạy đúng thứ tự phụ thuộc

### Ngày 5: Chaos day (cả hai)
- [ ] Bật `CHAOS_LEVEL=2` cho tất cả generator
- [ ] Ghi lại mọi chỗ pipeline gãy vào `docs/incidents.md` (triệu chứng, nguyên nhân, cách sửa)
- [ ] Thêm data quality check cho các bảng Silver và Gold
- [ ] Đổ số liệu vào `dq_metrics`
- [ ] Airflow báo khi job fail (log hoặc webhook)
- [ ] Test recovery: kill job streaming, khởi động lại → không mất, không trùng dữ liệu

### Ngày 6: Đổi vai và tối ưu
- [ ] **A** review và tối ưu luồng batch của B: đọc Spark UI, partition, small files (`OPTIMIZE`), skew
- [ ] **B** review luồng streaming của A: checkpoint, trigger interval, state size, xử lý event trễ
- [ ] Backfill: chạy lại `daily_pipeline` cho 3 ngày trước, kết quả phải giống hệt lần chạy đầu (idempotent)
- [ ] Ghi lại kết quả tối ưu (trước/sau) vào `docs/tuning.md`

### Ngày 7: Hoàn thiện và demo (cả hai)
- [ ] Dashboard Superset: Customer 360, fraud alerts, reconciliation, data quality
- [ ] `README.md`: sơ đồ kiến trúc, cách chạy, các quyết định thiết kế
- [ ] Chạy thử kịch bản demo (mục 7) từ một máy sạch
- [ ] Quay video demo
- [ ] Retro: `docs/retro.md` (làm được gì, chưa được gì, mỗi người học được gì)

---

## 7. Kịch bản demo (Definition of Done)

Dự án được coi là xong khi chạy trọn kịch bản sau trên một máy sạch:

1. `docker compose up` → tất cả service healthy, generator bắt đầu sinh dữ liệu
2. Bật chaos mode → dashboard DQ cho thấy dữ liệu trùng, trễ và lỗi bị chặn hoặc đưa vào quarantine, pipeline không chết
3. Generator bắn một chuỗi giao dịch gian lận → alert xuất hiện trên dashboard **trong chưa đến 1 phút**
4. Đổi địa chỉ một khách trong Postgres → bảng `customers` có thêm một version mới (SCD2)
5. Kill job streaming rồi khởi động lại → không mất và không trùng dữ liệu
6. Báo cáo đối soát cuối ngày chỉ ra đúng các giao dịch bị lệch so với file settlement
7. Backfill một ngày cũ → kết quả Gold không đổi

---

## 8. Quy ước làm việc

- **Branch**: `main` luôn chạy được. Mỗi task một branch `feat/<tên-ngắn>`
- **PR**: bắt buộc người kia review trước khi merge. PR mô tả rõ thay đổi và cách kiểm tra
- **Data contract trước, code sau**: muốn đổi schema của một nguồn thì sửa `contracts/` trước, kèm thông báo cho người kia
- **Không hard-code**: cấu hình qua `.env` (không commit `.env`, chỉ commit `.env.example`)
- **Đặt tên**: topic Kafka `<domain>.<entity>`, bảng `<layer>.<entity>` (ví dụ `silver.card_transactions`)
- **Daily sync 15 phút** mỗi sáng: hôm qua làm gì, hôm nay làm gì, đang vướng gì

---

## 9. Cấu trúc repo

```
minibank-data-platform/
├── PLAN.md
├── README.md
├── docker-compose.yml
├── .env.example
├── contracts/              # schema từng nguồn (JSON Schema / Avro)
├── services/               # worker sinh data
│   ├── common/             # config, chaos mode, ground truth writer
│   ├── core-banking/
│   ├── card-gateway/
│   ├── mobile-app/
│   ├── mock-apis/          # fx-rate-api, credit-bureau-api
│   └── settlement-file/
├── ingestion/
│   ├── debezium/           # connector config
│   └── fluent-bit/
├── spark/
│   ├── common/             # SparkSession, đường dẫn Delta, utils
│   ├── streaming/          # bronze ingest, silver streaming, fraud
│   └── batch/              # silver, gold, reconciliation
├── airflow/dags/
├── quality/                # data quality suites
├── dashboards/             # export Superset
├── ground_truth/
└── docs/                   # incidents.md, tuning.md, retro.md
```

---

## 10. Rủi ro và phương án dự phòng

| Rủi ro | Phương án |
|---|---|
| Máy không đủ RAM cho cả stack | Dùng Redpanda thay Kafka, giới hạn memory từng container, tắt Superset khi không cần |
| Debezium cấu hình lâu | Timebox nửa ngày. Không kịp thì tạm dùng worker poll bảng theo `updated_at` và ghi chú lại |
| Streaming fraud quá phức tạp | Làm rule 1 và 2 trước. Rule 3 và 4 là phần mở rộng |
| Trễ tiến độ | Ưu tiên theo thứ tự: Ingestion → Silver → Gold → Fraud → Dashboard. Dashboard có thể thay bằng notebook |

---

## 11. Mở rộng (nếu còn thời gian)

- Schema Registry + Avro thay cho JSON
- Thay Delta bằng Iceberg + Trino để query
- AML: dùng GraphFrames tìm chuyển tiền vòng tròn (A → B → C → A)
- Mask hoặc tokenize PII (số tài khoản, CMND/CCCD) ở tầng Silver
- CI: GitHub Actions chạy unit test cho các job Spark (pytest + chispa)
