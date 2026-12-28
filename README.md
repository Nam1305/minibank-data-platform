# MiniBank Data Platform

Data platform cho một ngân hàng giả lập. Các service mô phỏng hệ thống nguồn của ngân hàng (database, event, log, API, file) và liên tục đẩy dữ liệu ra. Dữ liệu này không tự sinh, mà được **phát lại từ bộ dữ liệu công khai IBM trên Kaggle** theo đúng thứ tự thời gian. Pipeline sẽ **ingest → làm sạch → mô hình hoá → phục vụ phân tích** số dữ liệu đó theo kiến trúc Medallion (Bronze / Silver / Gold) trên Delta Lake.

Đây là dự án học Data Engineering, làm trong 1 tuần bởi 2 người. Core stack: **Spark + Kafka + Delta Lake**.

> **Trạng thái:** dữ liệu mẫu và các nguồn giả lập đã có hướng dẫn chạy. Xem [các nguồn dev](docs/sources/README.md) và phần ingest, lakehouse trong [PLAN.md](PLAN.md).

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

Bản dev có lỗi giả lập cho cả năm nguồn. Xem chế độ của từng nguồn trong [hướng dẫn replay](docs/sources/README.md). Các kịch bản chaos còn lại nằm trong [kế hoạch ngày 5](PLAN.md).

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

Sau khi clone hoặc pull nhánh có `docker-compose.yml`, chạy từ thư mục gốc với Docker Engine và Compose v2. Trên Windows, Docker Desktop yêu cầu 8 GB RAM. Máy Windows 4 GB có thể chạy cùng lệnh trong GitHub Codespaces. [Yêu cầu Docker Desktop](https://docs.docker.com/desktop/setup/install/windows-install/) · [GitHub Codespaces](https://docs.github.com/en/codespaces/about-codespaces/what-are-codespaces)

Muốn xem các luồng và trạng thái nguồn trước, chạy `docker compose up -d --build ui` rồi mở `http://localhost:8090`. UI chạy độc lập và có chế độ mô phỏng để xem các bước khi stack chưa bật. [Hướng dẫn UI và Docker images](docs/ui.md)

```bash
docker compose run --rm --build spark
```

Lệnh này tự build image, chạy Spark trên một luồng và ghi rồi đọc lại ba dòng từ bảng Delta trong volume local. Kết quả thành công có dòng `Delta smoke passed`. Container thoát khi job xong. Lần đầu cần Internet để tải image và thư viện. Bước này dùng dữ liệu mẫu có sẵn trong job.

Với 8 GB RAM, chạy Spark và bật thêm thành phần đang dùng. Các mức RAM trong bảng là giới hạn cho từng container, chưa gồm Docker và hệ điều hành.

| Cần dùng | Lệnh | RAM tối đa và cách kết nối |
| --- | --- | --- |
| Spark + Delta local | `docker compose run --rm --build spark` | 1.25 GiB khi chạy job |
| Postgres với logical WAL | `docker compose up -d --wait postgres` | 256 MiB. `localhost:5432`, database và user `minibank` |
| Kafka một node, KRaft | `docker compose up -d --wait kafka` | 768 MiB. `localhost:9092` từ host hoặc `kafka:19092` từ container |
| Spark đọc Kafka | `docker compose run --rm spark /opt/spark/bin/spark-submit /workspace/spark/smoke_kafka.py` | 1.25 GiB cho Spark và 768 MiB cho Kafka. Bật Kafka và phát dữ liệu thẻ trước. Kết quả thành công có dòng `Kafka smoke passed` kèm số message. Trong Git Bash, thêm `MSYS_NO_PATHCONV=1` trước lệnh |
| Spark + Delta trên S3 | `docker compose --profile storage run --rm --build spark-s3` | 1.25 GiB cho Spark và 512 MiB cho SeaweedFS. Job tự bật kho S3 và kiểm tra bảng Delta qua `s3a://minibank/smoke/delta` |
| Airflow và DAG `hello_minibank` | `docker compose up -d --wait airflow` | 1.25 GiB. Mở `http://localhost:8080` rồi trigger DAG từ giao diện |

Airflow chạy standalone với SQLite và SequentialExecutor để thử DAG. Lấy thông tin đăng nhập từ `docker compose logs airflow`. SeaweedFS là kho tương thích S3 dùng cho dev. Truy cập từ host qua `http://localhost:8333` với access key `minibank`. Nếu cần đổi cổng hay mật khẩu dev, chép `.env.example` thành `.env`.

`docker compose --profile "*" down` dừng cả các profile và giữ dữ liệu trong volume. Khi dev trên Codespaces, chạy cùng các lệnh trong terminal. Nếu cần Airflow UI, forward cổng 8080 ở chế độ **Private**. Chọn máy 2 core / 8 GB cho từng luồng và dừng Codespace khi làm xong để tiết kiệm quota. [Cách GitHub tính quota](https://docs.github.com/en/codespaces/troubleshooting/troubleshooting-included-usage)

### Chuẩn bị dữ liệu và bật nguồn giả lập

Tải các file IBM theo [hướng dẫn dữ liệu](docs/data.md) rồi chạy:

```bash
docker compose run --rm --build prepare-data
```

Job sinh `data/prepared/` và tách nhãn vào `ground_truth/`. Xem cách đổi khoảng ngày, giới hạn mẫu và kiểm tra đầu ra trong [hướng dẫn dữ liệu](docs/data.md).

- [Core banking và Postgres](docs/sources/core-banking.md)
- [Card gateway, auth log và Fluent Bit](docs/sources/card-gateway.md)
- [FX rate API](docs/sources/fx-rate-api.md)
- [Credit bureau API](docs/sources/credit-bureau-api.md)
- [File settlement](docs/sources/settlement-file.md)

[Hướng dẫn replay](docs/sources/README.md) giải thích cách phát tiếp, phát lại và chạy từng nhóm với Compose. Xem [contract nguồn](contracts/sources-v1.md) và [sơ đồ cổng Docker](docs/docker-network.md) khi nối các job DE vào nguồn.

### Chạy batch đối soát thẻ

Sau khi chuẩn bị dữ liệu, phát file settlement trước khi chạy Bronze và Silver.

```bash
docker compose run --rm --build settlement-file
docker compose run --rm --build -e PYTHONPATH=/workspace/spark spark-s3 /opt/spark/bin/spark-submit /workspace/spark/batch/bronze_settlements.py
docker compose run --rm -e PYTHONPATH=/workspace/spark spark-s3 /opt/spark/bin/spark-submit /workspace/spark/batch/silver_settlements.py
```

Chạy Gold khi `silver.card_transactions` và `bronze.card_transactions` đã sẵn sàng.

```bash
docker compose run --rm -e PYTHONPATH=/workspace/spark spark-s3 /opt/spark/bin/spark-submit /workspace/spark/batch/reconciliation.py
```

Trong lúc chờ các bảng của luồng Kafka, nạp dữ liệu chuẩn bị sẵn vào `silver.card_transactions_preview` rồi dùng bảng đó để ghi `gold.reconciliation_report`.
Nếu mẫu được tạo từ phiên bản cũ, chạy lại `prepare-data` để container Spark có quyền đọc file `card_transactions.jsonl`.

```bash
docker compose run --rm -e PYTHONPATH=/workspace/spark spark-s3 /opt/spark/bin/spark-submit /workspace/spark/batch/preview_card_transactions.py /workspace/data/prepared/card_transactions.jsonl
docker compose run --rm -e PYTHONPATH=/workspace/spark -e MINIBANK_CARD_SILVER_TABLE=card_transactions_preview spark-s3 /opt/spark/bin/spark-submit /workspace/spark/batch/reconciliation.py
```

`MINIBANK_LAKE_PATH` đặt thư mục gốc cho các bảng Delta. `MINIBANK_SETTLEMENT_INPUT` đặt glob file nguồn. `bronze.settlements` giữ lịch sử dòng thô theo file và nội dung. `bronze.settlement_files` lưu danh sách dòng của phiên bản file gần nhất đã đọc. Silver đưa file lỗi vào `silver.quarantine` và lấy ngày có file hợp lệ từ trailer để ghi `silver.settlement_file_dates`, kể cả khi `row_count=0`.

Gold để `kafka_copies` là `NULL` khi chưa có bảng Bronze Kafka. Khi bảng đó đã có, giá trị `0` nghĩa là chưa thấy bản ghi mang `event_id` tương ứng.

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
