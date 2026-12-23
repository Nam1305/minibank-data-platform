# MiniBank Data Platform

Data platform cho một ngân hàng giả lập. Các service mô phỏng hệ thống nguồn của ngân hàng (database, event, log, API, file) và liên tục đẩy dữ liệu ra. Dữ liệu này không tự sinh, mà được **phát lại từ bộ dữ liệu công khai IBM trên Kaggle** theo đúng thứ tự thời gian. Pipeline sẽ **ingest → làm sạch → mô hình hoá → phục vụ phân tích** số dữ liệu đó theo kiến trúc Medallion (Bronze / Silver / Gold) trên Delta Lake.

Đây là dự án học Data Engineering, làm trong 1 tuần bởi 2 người. Core stack: **Spark + Kafka + Delta Lake**.

> 🚧 **Trạng thái:** đang ở giai đoạn lên kế hoạch. Chi tiết phạm vi, phân công và lịch từng ngày xem trong [PLAN.md](PLAN.md).

---

## Bài toán

MiniBank có hai mảng: **thẻ tín dụng** và **chuyển tiền liên ngân hàng**. Dữ liệu nằm rải rác ở nhiều hệ thống. Platform này gộp chúng lại để trả lời câu hỏi của từng đội nghiệp vụ:

| Người dùng | Câu hỏi | Sản phẩm dữ liệu |
|---|---|---|
| Đội chống gian lận thẻ | Có giao dịch thẻ gian lận nào đang xảy ra không? (phát hiện trong dưới 1 phút) | `fraud_alerts` |
| Đội AML / tuân thủ | Tài khoản nào có dấu hiệu rửa tiền? | `aml_alerts` |
| Đội đối soát | Giao dịch thẻ có khớp với file settlement không? Lệch ở đâu? | `reconciliation_report` |
| Đội phân tích khách hàng | Bức tranh đầy đủ về một khách hàng: thông tin, thẻ, hạn mức, chi tiêu, điểm tín dụng | `customer_360`, star schema |
| Mọi đội dùng dữ liệu | Dữ liệu có đáng tin không? | `dq_metrics`, `quarantine` |

Yêu cầu chung: pipeline phải **chịu được dữ liệu bẩn** (trùng, trễ, sai thứ tự, mất event, đổi schema, nguồn lỗi), không chết, không mất và không trùng dữ liệu.

---

## Dữ liệu

| Bộ dữ liệu | Dùng cho | Nhãn |
|---|---|---|
| [IBM Credit Card Transactions](https://www.kaggle.com/datasets/ealtman2019/credit-card-transactions) | Khách hàng, thẻ, giao dịch thẻ | `Is Fraud?` |
| [IBM Transactions for AML](https://www.kaggle.com/datasets/ealtman2019/ibm-transactions-for-anti-money-laundering-aml) | Chuyển tiền liên ngân hàng | `Is Laundering` |
| [Frankfurter API](https://frankfurter.dev) | Tỷ giá thật để quy đổi tiền tệ | — |

- Hai bộ IBM là dữ liệu tổng hợp do bộ mô phỏng của IBM tạo ra. Chúng không có khoá chung, nên mảng thẻ và mảng AML là hai miền độc lập.
- Các service **bỏ cột nhãn** khỏi dữ liệu đẩy ra. Nhãn được lưu riêng trong `ground_truth/`, chỉ dùng để chấm precision / recall của các rule phát hiện gian lận.
- Dữ liệu thô không được commit vào repo. Tải bằng script (xem phần Chạy dự án).

## Kiến trúc

<p align="center">
  <img src="docs/flow.svg" alt="Sơ đồ động luồng dữ liệu MiniBank: service → Kafka / Airflow → Bronze → Silver → Gold → dashboard" width="100%">
</p>

▶ **[Mở bản tương tác](https://nam1305.github.io/minibank-data-platform/flow-sim.html)**: chỉnh tốc độ, bật chaos mode, bắn chuỗi giao dịch gian lận, theo dõi đường đi của một bản ghi. Nguồn ở [docs/flow-sim.html](docs/flow-sim.html), có thể mở thẳng bằng trình duyệt.

Giao dịch thẻ và log cấp phép chạy streaming thẳng lên Silver. Dữ liệu CDC, API và file nằm chờ ở Bronze, rồi DAG `daily_pipeline` của Airflow chạy Spark batch đẩy cả loạt lên Silver, Gold và sang dashboard. Luồng gian lận đi tắt từ Kafka qua job rule tới Postgres serving.

### Service mô phỏng

| Service | Mô phỏng | Cách ingest |
|---|---|---|
| `core-banking` | Khách hàng, thẻ, tài khoản, lệnh chuyển tiền (Postgres) | CDC: Debezium → Kafka |
| `card-gateway` | Event giao dịch thẻ đã duyệt | Streaming → Kafka |
| `card-gateway` | Log cấp phép, gồm cả giao dịch bị từ chối | Log shipping: Fluent Bit → Kafka |
| `fx-rate-api` | Tỷ giá theo ngày (cache từ Frankfurter) | API pull bằng Airflow |
| `credit-bureau-api` | Điểm tín dụng FICO (có phân trang và rate limit) | API pull bằng Airflow |
| `settlement-file` | File đối soát CSV cuối ngày | File batch bằng Airflow sensor |

Mỗi service có **chaos mode** (`CHAOS_LEVEL=0|1|2`) để làm hỏng cách giao dữ liệu: trùng lặp, đến trễ, sai thứ tự, mất event, đổi schema, API lỗi, file gửi lại. Chaos không tạo giao dịch mới, và mọi thao tác chaos được ghi lại để kiểm tra pipeline.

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
| Processing | Spark 3.5 (PySpark): batch, Structured Streaming, GraphFrames |
| Orchestration | Airflow 2.x |
| Data quality | Great Expectations hoặc Soda Core |
| Dashboard | Superset |

---

## Các layer dữ liệu

- **Bronze**: dữ liệu thô, chỉ append, giữ nguyên payload và thêm metadata ingest. Partition theo `ingest_date`.
- **Silver**: dữ liệu đã làm sạch và chuẩn hoá: dedup, ép kiểu, `MERGE` từ CDC, **SCD Type 2** cho `customers`, quy đổi tiền tệ về USD. Bản ghi lỗi được đưa vào bảng `quarantine`.
- **Gold**: phục vụ nghiệp vụ: star schema cho mảng thẻ và mảng chuyển tiền, `customer_360`, `daily_account_flow`, `reconciliation_report`, `fraud_alerts`, `aml_alerts`, `rule_evaluation`, `dq_metrics`.

### Rule phát hiện gian lận và rửa tiền

| # | Rule | Mảng | Cách chạy |
|---|---|---|---|
| 1 | **Velocity**: một thẻ có hơn 5 giao dịch trong 2 phút | Thẻ | Streaming |
| 2 | **Số tiền bất thường**: lớn hơn 10 lần mức trung bình 30 ngày của khách | Thẻ | Streaming |
| 3 | **Impossible travel**: một thẻ giao dịch ở 2 địa điểm khác nhau cách nhau dưới 1 giờ | Thẻ | Streaming |
| 4 | **Card testing**: hơn 3 lần bị từ chối vì sai PIN / CVV, rồi có giao dịch được duyệt trong 10 phút | Thẻ | Streaming |
| 5 | **Fan-in**: một tài khoản nhận tiền từ nhiều tài khoản khác nhau trong 24 giờ | AML | Streaming |
| 6 | **Fan-out**: một tài khoản chuyển tiền tới nhiều tài khoản khác nhau trong 24 giờ | AML | Streaming |
| 7 | **Chuyển vòng tròn**: A → B → C → A | AML | Batch (GraphFrames) |

Mỗi rule được chấm precision / recall bằng nhãn gốc của bộ dữ liệu.

---

## Chạy dự án

> Phần này sẽ được cập nhật khi đã có `docker-compose.yml` và script tải dữ liệu.

Yêu cầu dự kiến:
- Docker và Docker Compose
- Khoảng **16GB RAM** cho toàn bộ stack (máy yếu hơn có thể dùng Redpanda thay Kafka và tắt Superset)
- Tài khoản Kaggle và [API token](https://www.kaggle.com/docs/api) để tải dữ liệu

```bash
git clone https://github.com/Nam1305/minibank-data-platform.git
cd minibank-data-platform
./scripts/download_data.sh     # tải dữ liệu Kaggle vào data/raw/
cp .env.example .env
docker compose up -d
```

---

## Cấu trúc repo (dự kiến)

```
minibank-data-platform/
├── docker-compose.yml
├── .env.example
├── scripts/          # tải dữ liệu Kaggle
├── data/             # dữ liệu thô (không commit)
├── contracts/        # data contract cho từng nguồn
├── services/         # service phát lại dữ liệu (kèm chaos mode)
├── ingestion/        # cấu hình Debezium, Fluent Bit
├── spark/            # job streaming và batch
├── airflow/dags/
├── quality/          # data quality suites
├── dashboards/       # export Superset
├── ground_truth/     # nhãn gốc và chaos log (không commit)
└── docs/             # glossary, incidents, tuning, retro
```

---

## Quy ước đóng góp

- Quy trình Git (nhánh, commit, PR, review): xem [git-branch-strategy.md](git-branch-strategy.md). `main` luôn chạy được, mọi thay đổi đi qua PR và được người còn lại approve.
- Phân công và cách hai người học từ việc của nhau: xem [PLAN.md, mục 2](PLAN.md#2-vai-trò-và-phân-công).
- Sửa data contract trong `contracts/` trước, viết code sau.
- Không commit `.env`, `kaggle.json` và dữ liệu trong `data/`.
- Pipeline không được đọc `ground_truth/`. Chỉ job chấm điểm rule được dùng nhãn.
- Đặt tên: Kafka topic là `<domain>.<entity>`, bảng là `<layer>.<entity>` (ví dụ `silver.card_transactions`).
