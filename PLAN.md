# MiniBank Data Platform — Kế hoạch dự án

> Dự án học tập Data Engineering · 2 người · 1 tuần
> Domain: Banking · Core: Spark + Kafka + Delta Lake
> Dữ liệu: bộ dữ liệu công khai IBM trên Kaggle, được các service **phát lại (replay)** như hệ thống thật

---

## 1. Bài toán và mục tiêu

Xây dựng một **data platform cho một ngân hàng giả lập (MiniBank)**. Các service mô phỏng hệ thống nguồn của ngân hàng: database, event, log, API, file. Dữ liệu các service đẩy ra **không tự sinh** mà được đọc từ bộ dữ liệu công khai trên Kaggle, rồi phát lại theo đúng thứ tự thời gian, như thể giao dịch đang diễn ra. Nhóm sẽ thiết kế và vận hành pipeline để **ingest → làm sạch → mô hình hoá → phục vụ phân tích** số dữ liệu đó.

### 1.1 Bài toán nghiệp vụ

MiniBank có hai mảng: **thẻ tín dụng** và **chuyển tiền liên ngân hàng**. Dữ liệu nằm rải rác ở nhiều hệ thống, mỗi hệ thống có định dạng, tốc độ và mức độ "bẩn" riêng. Chưa có nơi nào gộp chúng lại, nên các đội nghiệp vụ không trả lời được câu hỏi của mình:

| Người dùng | Câu hỏi cần trả lời | Yêu cầu | Sản phẩm dữ liệu |
|---|---|---|---|
| Đội chống gian lận thẻ | Có giao dịch thẻ gian lận nào đang xảy ra không? | Phát hiện trong **dưới 1 phút** | `fraud_alerts` |
| Đội AML / tuân thủ | Tài khoản nào có dấu hiệu rửa tiền (gom tiền, rải tiền, chuyển vòng tròn)? | Cảnh báo gần real-time và báo cáo hằng ngày | `aml_alerts` |
| Đội đối soát | Giao dịch thẻ trong hệ thống có khớp với file settlement của tổ chức thẻ không? Lệch ở đâu? | Có báo cáo mỗi ngày, chỉ đúng giao dịch lệch | `reconciliation_report` |
| Đội phân tích khách hàng | Một khách hàng thẻ trông như thế nào: thông tin cá nhân, số thẻ, hạn mức, chi tiêu, điểm tín dụng? Thông tin khách thay đổi ra sao theo thời gian? | Dữ liệu cập nhật hằng ngày, giữ lịch sử | `customer_360`, star schema |
| Mọi đội dùng dữ liệu | Dữ liệu có đáng tin không? | Đo được số bản ghi trùng, trễ, lỗi theo từng nguồn | `dq_metrics`, `quarantine` |

**Yêu cầu chung cho platform:** pipeline phải **chịu được dữ liệu bẩn**, tức là không chết, không mất và không trùng dữ liệu khi gặp event trùng, event đến trễ, sai thứ tự, mất event, đổi schema, API lỗi hoặc file gửi lại. Chaos mode (mục 3.4) và kịch bản demo (mục 7) dùng để kiểm chứng yêu cầu này.

**Thứ tự ưu tiên khi phải cắt phạm vi:** dữ liệu đáng tin (ingest đúng, không mất, không trùng) → đối soát và Customer 360 → phát hiện gian lận và AML → dashboard.

### 1.2 Mục tiêu học tập

Bài toán nghiệp vụ là giả lập. Mục tiêu thật của dự án là học Data Engineering từ đầu đến cuối.

**Sau dự án, mỗi thành viên cần làm được:**
- Ingest dữ liệu theo 5 pattern: CDC, streaming event, log shipping, API pull, file batch
- Xây Medallion architecture (Bronze / Silver / Gold) trên Delta Lake
- Viết job Spark batch và Spark Structured Streaming (watermark, state, checkpoint, stream-stream join)
- Xử lý dữ liệu bẩn: trùng lặp, đến trễ, sai thứ tự, mất dữ liệu, đổi schema
- Mô hình hoá dữ liệu: star schema, SCD Type 2
- Orchestrate bằng Airflow, kiểm tra chất lượng dữ liệu, đọc Spark UI để tối ưu job
- Đánh giá rule phát hiện gian lận bằng nhãn thật của bộ dữ liệu (precision / recall)

---

## 2. Vai trò và phân công

Cả hai cùng đóng vai **Data Engineer**. Việc được chia **theo luồng pipeline** để ai cũng phải làm DE từ nguồn tới mart. Luồng nào giao cho ai thì dựa vào xuất phát điểm của từng người.

### 2.1 Xuất phát điểm

| | Người A | Người B |
|---|---|---|
| Nền tảng | Software Engineering và AI: viết code, API, Docker, Git, biết precision / recall | Data: SQL, phân tích, đọc hiểu dữ liệu. Ít kinh nghiệm Software Engineering |
| Cần học nhất | **Tư duy DE**: event time và processing time, grain của bảng, idempotency, dedup, SCD, chất lượng dữ liệu | **Công cụ và hạ tầng**: Docker, Kafka, Airflow, cấu hình Spark, viết service, Git |

### 2.2 Phân công

| | Người A (SE / AI) | Người B (Data) |
|---|---|---|
| Sở hữu chính | **Nguồn và luồng streaming**: service phát lại, `docker-compose.yml`, CDC, Kafka, Fluent Bit, Spark Streaming, rule fraud / AML, chấm điểm rule | **Luồng batch và mô hình dữ liệu**: khám phá dữ liệu, `contracts/`, Spark + Delta trên MinIO, Airflow, ingest API và file, Silver / Gold, đối soát |
| Vì sao | Ngày 1–2 làm phần mình mạnh (code, hạ tầng) để mở đường cho cả nhóm. Từ ngày 3 phải tự xử lý event time, watermark, dedup, state: phần tư duy DE khó nhất | Ngày 1 dẫn phần dữ liệu (schema thật, contract, ngưỡng rule), là phần mình mạnh. Sau đó phải tự dựng Airflow, viết FastAPI, cấu hình Spark: phần công cụ còn yếu |
| Ticket chéo (làm trong luồng của người kia, người kia kèm) | Silver `customers` dạng SCD2 (ngày 3) | Rule 1 velocity bằng Structured Streaming (ngày 4) |
| Kèm người kia về | Git, Docker, debug, tổ chức code Python | Khám phá dữ liệu, SQL, grain, star schema, kiểm tra số liệu có hợp lý không |
| Review | Mọi PR của B | Mọi PR của A |

Ngày 6 hai người **đổi vai**: mỗi người review và tối ưu luồng của người kia.

### 2.3 Cách học từ việc của nhau

- **Pair ngày 1**: dựng `docker-compose.yml` (A gõ, B ngồi cùng, giữa buổi đổi người gõ) và khám phá dữ liệu (B gõ, A ngồi cùng).
- **Giải thích lại khi review**: trước khi approve, người review viết 2–3 câu PR làm gì và vì sao làm vậy. Không viết được thì hỏi tiếp, không approve.
- **Teach-back cuối ngày (15 phút)**: mỗi người giải thích một khái niệm vừa dùng trong ngày, ví dụ watermark, SCD2, `MERGE`, Kafka offset, checkpoint. Ghi một đoạn ngắn vào `docs/glossary.md`.
- **Kẹt quá 1 giờ thì hỏi** người kia, không ngồi một mình cả buổi.
- **Làm song song nhờ contract**: B không chờ luồng của A có dữ liệu thật trên Kafka mới viết Silver. B viết và test trên dữ liệu mẫu đúng `contracts/`, tạo bằng script từ `data/raw/` vào `data/sample/` (không commit).
- **Dùng AI được**, nhưng tác giả phải giải thích được từng dòng mình đưa vào PR.

Quy ước Git và PR: xem [git-branch-strategy.md](git-branch-strategy.md).

---

## 3. Nguồn dữ liệu

### 3.1 Bộ dữ liệu gốc

| Bộ dữ liệu | Nội dung | Nhãn có sẵn | Dùng cho |
|---|---|---|---|
| **IBM Credit Card Transactions** (Kaggle `ealtman2019/credit-card-transactions`) | 3 file: khách hàng (thông tin cá nhân, thu nhập, nợ, FICO score), thẻ (loại thẻ, hạn mức, ngày mở), giao dịch thẻ (số tiền, merchant, thành phố, MCC, lỗi giao dịch). Khoảng 24 triệu giao dịch | `Is Fraud?` | Mảng thẻ |
| **IBM Transactions for AML** (Kaggle `ealtman2019/ibm-transactions-for-anti-money-laundering-aml`) | Giao dịch chuyển tiền giữa các tài khoản ở nhiều ngân hàng, nhiều loại tiền và nhiều hình thức thanh toán (ACH, Wire, Cheque, Cash, Bitcoin...). Kèm file mô tả các mẫu rửa tiền | `Is Laundering` | Mảng chuyển tiền / AML |
| **Frankfurter API** (`api.frankfurter.dev`) | Tỷ giá thật từ ECB và các ngân hàng trung ương, có lịch sử theo ngày. Miễn phí, không cần key | — | Quy đổi tiền tệ |

**Lưu ý về dữ liệu:**
- Hai bộ IBM là dữ liệu **tổng hợp** do bộ mô phỏng của IBM tạo ra. Chúng là benchmark công khai, được dùng nhiều trong nghiên cứu và có sẵn nhãn. Dữ liệu ngân hàng thật có nhãn gian lận gần như không được công bố.
- Hai bộ **không có khoá chung** và thuộc hai giai đoạn thời gian khác nhau. Vì vậy mảng thẻ và mảng AML là hai miền độc lập. **Không tự ghép ID** giữa hai bên, vì làm vậy là bịa ra dữ liệu.
- **Chỉ dùng tập con** để vừa RAM: mảng thẻ lấy khoảng 1 năm gần nhất trong dữ liệu, mảng AML dùng biến thể `HI-Small` (khoảng 5 triệu giao dịch, 10 ngày). Chốt con số cụ thể ở ngày 1.
- Mẫu dev đã được kiểm tra với các file IBM thật. Xem đường dẫn, tham số chọn mẫu và khóa của từng miền trong [hướng dẫn dữ liệu](docs/data.md) và [contract nguồn](contracts/sources-v1.md).
- Dữ liệu thô nặng vài GB và có giấy phép riêng (AML dùng CDLA-Sharing-1.0), nên **không commit vào repo**. Repo chỉ chứa script tải dữ liệu (`scripts/download_data.sh`, dùng Kaggle CLI). Thư mục `data/` và `kaggle.json` phải nằm trong `.gitignore`.

### 3.2 Service mô phỏng

| # | Service | Mô phỏng | Đọc từ | Kiểu nguồn | Cách ingest |
|---|---|---|---|---|---|
| 1 | `core-banking` | Hệ thống lõi: khách hàng, thẻ, tài khoản, lệnh chuyển tiền | Users + cards (bộ thẻ), giao dịch chuyển tiền (bộ AML) | Postgres (OLTP) | **CDC**: Debezium → Kafka |
| 2 | `card-gateway` (event) | Cổng thanh toán thẻ phát event giao dịch đã duyệt | Giao dịch thẻ | Event JSON → Kafka topic `card.transactions` | **Streaming** |
| 3 | `card-gateway` (auth log) | Log cấp phép của cổng thẻ: mọi lần thử, gồm cả bị từ chối (sai PIN, sai CVV, không đủ số dư...) | Giao dịch thẻ và cột lỗi giao dịch | File log JSON | **Log shipping**: Fluent Bit → Kafka topic `card.auth_logs` |
| 4 | `fx-rate-api` | Đối tác cung cấp tỷ giá | Tỷ giá lịch sử thật từ Frankfurter, tải một lần rồi cache | REST API (FastAPI) | **API pull**: Airflow, mỗi giờ |
| 5 | `credit-bureau-api` | Trung tâm thông tin tín dụng | FICO score trong file users | REST API, có phân trang và rate limit | **API pull**: Airflow, mỗi ngày |
| 6 | `settlement-file` | File đối soát cuối ngày từ tổ chức thẻ | Giao dịch thẻ đã duyệt của ngày đó | CSV thả vào MinIO bucket `landing/` | **File batch**: Airflow sensor, mỗi ngày |

`fx-rate-api` là service riêng, không cho Airflow gọi thẳng Frankfurter, vì hai lý do: để chủ động bơm lỗi (chaos), và để trả đúng tỷ giá của ngày đang phát lại.

### 3.3 Cơ chế phát lại (replay)

Mọi service dùng chung một khung phát lại trong `services/common/`:
- **Đọc theo thứ tự thời gian**: đọc file trong `data/raw/`, sắp xếp theo timestamp gốc rồi phát ra theo tốc độ `REPLAY_SPEED`, bắt đầu từ `REPLAY_START`. Ví dụ `REPLAY_SPEED=60` nghĩa là 1 giờ dữ liệu được phát trong 1 phút. `core-banking` phát lại khách, thẻ và tài khoản theo ngày mở, phát lại lệnh chuyển tiền theo timestamp.
- **Giữ nguyên thời gian gốc** làm event time. Thời điểm service thực sự đẩy bản ghi ra được ghi vào trường `emitted_at`, dùng để đo độ trễ của pipeline.
- **Bỏ nhãn khỏi dữ liệu phát ra**: cột `Is Fraud?` và `Is Laundering` không bao giờ đi vào pipeline. Nhãn được xuất riêng vào `ground_truth/`, chỉ dùng để chấm điểm rule.
- **Gắn `event_id` ổn định**, tính bằng hash các cột gốc kèm số dòng, để pipeline có thể dedup.
- **Lưu vị trí đã phát** (`replay_state`) để khi restart, service phát tiếp chứ không phát lại từ đầu.

### 3.4 Chaos mode

Bản dev dùng `CHAOS_LEVEL=0|1|2` ở core banking, card gateway và hai API; settlement có tùy chọn gửi lại, gửi muộn hoặc bỏ upload một ngày. Các hành động được ghi vào `ground_truth/chaos_log.jsonl`. Xem [tài liệu replay](docs/sources/README.md) để chạy các kịch bản đã có. Bảng dưới mô tả phạm vi chaos của demo cuối dự án.

| Lỗi | Áp dụng cho | Pipeline phải xử lý thế nào |
|---|---|---|
| Event trùng lặp | card-gateway (event và log) | Dedup theo `event_id` |
| Event đến trễ (5–30 phút) | card-gateway | Watermark, cập nhật lại aggregate |
| Sai thứ tự | CDC, card-gateway | Lấy bản mới nhất theo `updated_at` / LSN |
| Mất event | card-gateway | Phát hiện qua đối soát với file settlement |
| Null / sai định dạng trên một bản sao bản ghi, số tiền âm ở lệnh chuyển tiền | card-gateway, core-banking | Đẩy vào bảng `quarantine`, không làm chết job. Giữ lại số tiền âm ở giao dịch thẻ vì đó là hoàn tiền trong dữ liệu gốc |
| Đổi schema (thêm cột) | core-banking, card-gateway | Schema evolution, không vỡ pipeline |
| API lỗi 500 / 429 / timeout | fx-rate-api, credit-bureau-api | Retry + exponential backoff, idempotent |
| File thiếu / đến muộn / bị gửi lại | settlement-file | Sensor timeout, không ingest trùng |

---

## 4. Kiến trúc

```
 data/raw/ (Kaggle, không commit) ──► services đọc file, phát lại theo thời gian, bỏ nhãn
                                         │
 core-banking ──► Postgres ──Debezium────┐
 card-gateway ──event────────────────────┼──► Kafka ──► Spark Structured Streaming ──► BRONZE
 card-gateway ──auth log──Fluent Bit─────┘                    │
                                                              └──► Fraud / AML rules ──► fraud_alerts, aml_alerts (Postgres)

 fx-rate-api (cache Frankfurter) / credit-bureau-api ──Airflow pull──┐
 settlement CSV (MinIO landing/) ──Airflow───────────────────────────┴────────────► BRONZE

 BRONZE ──Spark batch (Airflow)──► SILVER (clean, dedup, SCD2) ──► GOLD (marts)
                                                                    │
                                                Postgres serving ──► Superset dashboard

 ground_truth/ (nhãn gốc + chaos_log) ──► chấm precision / recall và kiểm tra đối soát
```

### 4.1 Tech stack

| Thành phần | Công cụ | Ghi chú |
|---|---|---|
| Container | Docker Compose | Một lệnh `docker compose up` chạy toàn bộ |
| OLTP nguồn | Postgres 16 | Bật `wal_level=logical` cho Debezium |
| CDC | Debezium (Kafka Connect) | |
| Message broker | Kafka (KRaft, 1 node) | Máy yếu thì thay bằng Redpanda |
| Log shipping | Fluent Bit | |
| Object storage | MinIO | Thay cho S3. Kiểm tra tình trạng image bản community, có thể pin bản cũ hoặc thay bằng SeaweedFS |
| Table format | Delta Lake | |
| Processing | Spark 3.5 (PySpark) | GraphFrames cho phát hiện chuyển tiền vòng tròn |
| Orchestration | Airflow 2.x (LocalExecutor) | |
| Data quality | Great Expectations hoặc Soda Core | Chọn một cái ở ngày 1 |
| Serving | Postgres | |
| Dashboard | Superset | |
| Tải dữ liệu | Kaggle CLI | Mỗi người tự đặt API token của mình, không commit |

> Khoảng **16 GB RAM** là dự kiến cho cả stack demo. Môi trường dev mặc định chạy Spark + Delta local dưới dạng job, với các profile cho Postgres, Kafka, S3 (SeaweedFS) và Airflow. Xem lệnh theo phần đang làm trong [README.md](README.md#chạy-dự-án).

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
| `cards` | CDC | `MERGE` upsert, xử lý delete |
| `bank_accounts` | CDC | `MERGE` upsert |
| `transfers` | CDC | Dedup, ép kiểu, quy đổi về USD theo `fx_rates` của ngày giao dịch |
| `card_transactions` | card-gateway (event) | Dedup theo `event_id`, xử lý event đến trễ |
| `card_auth_events` | card-gateway (auth log) | Parse log, chuẩn hoá mã lỗi |
| `fx_rates` | fx-rate-api | Mỗi cặp tiền một bản ghi mỗi ngày |
| `credit_scores` | credit-bureau-api | Upsert theo khách hàng, lưu ngày lấy dữ liệu |
| `settlements` | settlement-file | Ép schema, kiểm tra tổng dòng (trailer) |
| `quarantine` | tất cả | Bản ghi lỗi kèm lý do |

### Gold: phục vụ nghiệp vụ
| Mart | Mô tả |
|---|---|
| `dim_customer`, `dim_card`, `dim_merchant`, `dim_date`, `fact_card_transaction` | Star schema mảng thẻ |
| `dim_bank_account`, `fact_transfer` | Star schema mảng chuyển tiền |
| `customer_360` | Thông tin khách, số thẻ, tổng hạn mức, chi tiêu 30 ngày, FICO score, số cảnh báo gian lận |
| `daily_account_flow` | Tiền vào, tiền ra và số đối tác theo ngày của từng tài khoản ngân hàng (USD) |
| `reconciliation_report` | Giao dịch thẻ trong hệ thống so với file settlement: khớp / thiếu / thừa / lệch số tiền |
| `fraud_alerts` | Cảnh báo gian lận thẻ real-time (do luồng streaming ghi) |
| `aml_alerts` | Cảnh báo rửa tiền (luồng streaming và job batch đồ thị) |
| `rule_evaluation` | Precision / recall của từng rule so với nhãn gốc |
| `dq_metrics` | Số bản ghi vào, bị loại, trùng, trễ theo từng nguồn và từng ngày |

### Rule phát hiện gian lận thẻ (streaming)
1. **Velocity**: cùng một thẻ có hơn 5 giao dịch trong 2 phút
2. **Số tiền bất thường**: giao dịch lớn hơn 10 lần mức trung bình 30 ngày của khách
3. **Impossible travel**: cùng một thẻ giao dịch trực tiếp tại 2 địa điểm (bang / quốc gia) khác nhau cách nhau dưới 1 giờ
4. **Card testing**: hơn 3 lần bị từ chối vì sai PIN, CVV hoặc số thẻ, rồi có giao dịch được duyệt trong vòng 10 phút (stream-stream join giữa `card.auth_logs` và `card.transactions`)

### Rule AML
5. **Fan-in**: một tài khoản nhận tiền từ hơn N tài khoản khác nhau trong 24 giờ (streaming)
6. **Fan-out**: một tài khoản chuyển tiền tới hơn N tài khoản khác nhau trong 24 giờ (streaming)
7. **Chuyển vòng tròn**: chuỗi chuyển tiền A → B → C → A trong một khoảng thời gian ngắn (batch, GraphFrames)

Ngưỡng N được chọn sau khi khám phá dữ liệu ở ngày 1. Mọi rule được chấm điểm bằng nhãn trong `ground_truth/`.

---

## 6. Kế hoạch theo ngày

### Ngày 1: Nền móng (cả hai)
- [ ] Tạo repo, bật branch protection và squash merge (xem [git-branch-strategy.md](git-branch-strategy.md), mục 10), `.gitignore` gồm `data/`, `.env`, `kaggle.json`
- [ ] **B**: `scripts/download_data.sh` tải 2 bộ Kaggle vào `data/raw/`
- [ ] Cả hai, **B** dẫn: khám phá dữ liệu, xác nhận schema thật, chốt tập con (số user, khoảng thời gian, biến thể AML) và ngưỡng rule
- [ ] **B** (A review): chốt **data contract** cho các nguồn trong `contracts/` (field, kiểu, ý nghĩa, khoá chính), dựa trên schema thật
- [ ] **A** (pair với B): `docker-compose.yml` chạy được Postgres, Kafka, MinIO, Spark, Airflow
- [ ] Chọn công cụ data quality (Great Expectations hoặc Soda)
- [ ] **A**: khung phát lại chung (đọc file, `REPLAY_SPEED`, bỏ nhãn và xuất `ground_truth/`, `event_id`, `replay_state`, chaos mode)
- [ ] **B**: Spark đọc và ghi được Delta trên MinIO, Airflow chạy được một DAG hello world

### Ngày 2: Ingestion
- [ ] **A**: `core-banking` (schema Postgres, phát lại khách, thẻ, tài khoản, lệnh chuyển tiền)
- [ ] **A**: Debezium connector → Kafka topic `cdc.public.*`
- [ ] **A**: `card-gateway` phát event → topic `card.transactions`
- [ ] **B**: `fx-rate-api` (tải và cache tỷ giá lịch sử từ Frankfurter, bơm lỗi giả), `credit-bureau-api` (phân trang, rate limit)
- [ ] **B**: DAG pull API → Bronze (retry, backoff, idempotent theo `execution_date`)
- [ ] **B**: `settlement-file` + DAG sensor → Bronze

### Ngày 3: Bronze hoàn chỉnh → Silver
- [ ] **A**: `card-gateway` ghi auth log + Fluent Bit → topic `card.auth_logs`
- [ ] **A**: Spark Streaming Kafka → Bronze cho mọi topic (checkpoint riêng cho từng stream)
- [ ] **A**: Silver `card_transactions`, `card_auth_events` (watermark + dedup)
- [ ] **B**: Silver `cards`, `bank_accounts`, `transfers` bằng `MERGE` từ CDC, quy đổi tiền tệ
- [ ] **A** (ticket chéo, B kèm): Silver `customers` dạng **SCD2**
- [ ] **B**: Silver `credit_scores`
- [ ] **B**: Silver `fx_rates`, `settlements`, bảng `quarantine`

### Ngày 4: Gold + Fraud + AML
- [ ] **B** (ticket chéo, A kèm): rule 1 velocity bằng Structured Streaming → `fraud_alerts`
- [ ] **A**: rule gian lận thẻ 2–4 → `fraud_alerts`
- [ ] **A**: rule AML 5–6 bằng Structured Streaming → `aml_alerts`
- [ ] **A**: job chấm điểm rule so với `ground_truth/` → `rule_evaluation`
- [ ] **A** (nếu kịp): rule 7 chuyển vòng tròn bằng GraphFrames
- [ ] **B**: Star schema 2 mảng + `customer_360` + `daily_account_flow`
- [ ] **B**: `reconciliation_report`
- [ ] **B**: DAG tổng `daily_pipeline`: Bronze → Silver → Gold, chạy đúng thứ tự phụ thuộc

### Ngày 5: Chaos day (cả hai)
- [ ] Bật `CHAOS_LEVEL=2` cho tất cả service
- [ ] Ghi lại mọi chỗ pipeline gãy vào `docs/incidents.md` (triệu chứng, nguyên nhân, cách sửa)
- [ ] Thêm data quality check cho các bảng Silver và Gold
- [ ] Đổ số liệu vào `dq_metrics`, đối chiếu với `chaos_log.jsonl`
- [ ] Airflow báo khi job fail (log hoặc webhook)
- [ ] Test recovery: kill job streaming và restart service phát lại → không mất, không trùng dữ liệu

### Ngày 6: Đổi vai và tối ưu
- [ ] **A** review và tối ưu luồng batch của B: đọc Spark UI, partition, small files (`OPTIMIZE`), skew
- [ ] **B** review luồng streaming của A: checkpoint, trigger interval, state size, xử lý event trễ
- [ ] Tăng `REPLAY_SPEED` hoặc mở rộng tập con để thử tải cao hơn, ghi lại điểm nghẽn
- [ ] Backfill: chạy lại `daily_pipeline` cho 3 ngày trước, kết quả phải giống hệt lần chạy đầu (idempotent)
- [ ] Ghi lại kết quả tối ưu (trước/sau) vào `docs/tuning.md`

### Ngày 7: Hoàn thiện và demo (cả hai)
- [ ] Dashboard Superset: Customer 360, fraud và AML alerts, kết quả chấm rule, reconciliation, data quality
- [ ] `README.md`: sơ đồ kiến trúc, cách tải dữ liệu và chạy, các quyết định thiết kế
- [ ] Chạy thử kịch bản demo (mục 7) từ một máy sạch
- [ ] Quay video demo
- [ ] Retro: `docs/retro.md` (làm được gì, chưa được gì, mỗi người học được gì)

---

## 7. Kịch bản demo (Definition of Done)

Dự án được coi là xong khi chạy trọn kịch bản sau trên một máy sạch:

1. Chạy script tải dữ liệu, rồi `docker compose up` → tất cả service healthy, các service bắt đầu phát lại dữ liệu
2. Bật chaos mode → dashboard DQ cho thấy dữ liệu trùng, trễ và lỗi bị chặn hoặc đưa vào quarantine, pipeline không chết
3. Khi phát lại tới các giao dịch gian lận có trong dữ liệu, alert xuất hiện trên dashboard **trong chưa đến 1 phút** kể từ `emitted_at`. Dashboard hiện precision / recall của từng rule so với nhãn gốc
4. Đổi địa chỉ một khách trong Postgres → bảng `customers` có thêm một version mới (SCD2)
5. Kill job streaming và restart service phát lại → không mất và không trùng dữ liệu
6. Báo cáo đối soát cuối ngày chỉ ra đúng các giao dịch bị mất hoặc trùng, khớp với `chaos_log.jsonl`
7. Backfill một ngày cũ → kết quả Gold không đổi

---

## 8. Quy ước làm việc

- **Git**: theo [git-branch-strategy.md](git-branch-strategy.md). Tóm tắt: `main` luôn chạy được, mỗi task một nhánh ngắn `<loại>/<phạm-vi>-<mô-tả>`, PR nhỏ, người kia approve rồi squash merge
- **Data contract trước, code sau**: muốn đổi schema của một nguồn thì sửa `contracts/` trước, kèm thông báo cho người kia
- **Không hard-code**: cấu hình qua `.env` (không commit `.env`, chỉ commit `.env.example`)
- **Không commit dữ liệu**: `data/` và `kaggle.json` không bao giờ lên repo
- **Nhãn chỉ dùng để chấm điểm**: không job nào trong pipeline được đọc `ground_truth/`, trừ job chấm điểm rule
- **Đặt tên**: topic Kafka `<domain>.<entity>`, bảng `<layer>.<entity>` (ví dụ `silver.card_transactions`)
- **Daily sync 15 phút** mỗi sáng: hôm qua làm gì, hôm nay làm gì, đang vướng gì

---

## 9. Cấu trúc repo

```
minibank-data-platform/
├── PLAN.md
├── README.md
├── git-branch-strategy.md
├── .github/                # template PR
├── docker-compose.yml
├── .env.example
├── scripts/
│   └── download_data.sh    # tải dữ liệu Kaggle vào data/raw/
├── data/                   # không commit
│   └── raw/
├── contracts/              # schema từng nguồn (JSON Schema / Avro)
├── services/               # service phát lại dữ liệu
│   ├── common/             # khung phát lại, chaos mode, xuất ground truth
│   ├── core-banking/
│   ├── card-gateway/
│   ├── mock-apis/          # fx-rate-api, credit-bureau-api
│   └── settlement-file/
├── ingestion/
│   ├── debezium/           # connector config
│   └── fluent-bit/
├── spark/
│   ├── common/             # SparkSession, đường dẫn Delta, utils
│   ├── streaming/          # bronze ingest, silver streaming, fraud, AML
│   └── batch/              # silver, gold, reconciliation, AML đồ thị, chấm rule
├── airflow/dags/
├── quality/                # data quality suites
├── dashboards/             # export Superset
├── ground_truth/           # nhãn gốc và chaos_log (không commit)
└── docs/                   # glossary.md, incidents.md, tuning.md, retro.md
```

---

## 10. Rủi ro và phương án dự phòng

| Rủi ro | Phương án |
|---|---|
| Máy không đủ RAM cho cả stack | Dùng Redpanda thay Kafka, giới hạn memory từng container, tắt Superset khi không cần, thu nhỏ tập con dữ liệu |
| Dữ liệu Kaggle quá lớn để xử lý trên laptop | Chỉ dùng tập con (vài trăm user, 1 năm; AML `HI-Small`). Tăng dần ở ngày 6 |
| Schema thật khác với tài liệu | Ngày 1 kiểm tra trên file thật trước khi viết contracts và code |
| Frankfurter thiếu tỷ giá của một loại tiền trong bộ AML vào một ngày nào đó (ngày 2022-09-02 có đủ cả 15 loại, kể cả Bitcoin) | Dùng tỷ giá ngụ ý từ cặp số tiền gửi / nhận trong chính giao dịch, hoặc đưa vào quarantine, và ghi rõ trong docs |
| Debezium cấu hình lâu | Timebox nửa ngày. Không kịp thì tạm dùng worker poll bảng theo `updated_at` và ghi chú lại |
| Streaming fraud quá phức tạp | Làm rule 1, 2, 5, 6 trước. Rule 3, 4 và 7 là phần mở rộng |
| Trễ tiến độ | Ưu tiên theo thứ tự: Ingestion → Silver → Gold → Fraud / AML → Dashboard. Dashboard có thể thay bằng notebook |

---

## 11. Mở rộng (nếu còn thời gian)

- Schema Registry + Avro thay cho JSON
- Thay Delta bằng Iceberg + Trino để query
- Dùng biến thể AML lớn hơn (`HI-Medium`) để thử tải
- Mask hoặc tokenize PII (số thẻ, địa chỉ) ở tầng Silver
- CI: GitHub Actions chạy unit test cho các job Spark (pytest + chispa)
