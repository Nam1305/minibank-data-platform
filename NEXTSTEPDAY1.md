# Phần 1: từ nguồn thẻ đến báo cáo đối soát

Hạ tầng và 5 service giả lập đã xong. Phần này dựng luồng dữ liệu đầu tiên chạy trọn từ nguồn tới Gold, và chia việc cho hai người theo vai trò trong [PLAN.md, mục 2](PLAN.md#2-vai-trò-và-phân-công).

**Kết quả cần có:** bảng `gold.reconciliation_report` chỉ đúng giao dịch thẻ nào khớp, thiếu hoặc lệch so với file settlement.

```mermaid
flowchart LR
    kafka["Kafka<br/>card.transactions<br/>card.auth_logs"] -- "A2" --> b1["Bronze thẻ"]
    b1 -- "A3" --> s1["silver.card_transactions"]
    b1 -- "A4" --> s3["silver.card_auth_events"]
    s3file["S3<br/>settlement CSV"] -- "B2" --> b2["Bronze settlement"]
    b2 -- "B3" --> s2["silver.settlements"]
    s1 -- "B4" --> gold["gold.reconciliation_report"]
    s2 -- "B4" --> gold
```

## Đang ở đâu

| Phần trong PLAN | Trạng thái |
| --- | --- |
| Ngày 1: Docker, dữ liệu mẫu, contract, replay, chaos | Gần xong, còn chọn công cụ data quality |
| Ngày 2: 5 service nguồn | Xong |
| Ngày 3: auth log → Fluent Bit → Kafka | Xong |
| Bronze, Silver, `reconciliation_report` cho mảng thẻ | **Làm trong phần này** |
| Debezium, DAG Airflow, Silver còn lại, Gold còn lại, rule, dashboard | Làm sau phần này |

## Chia việc

A làm luồng streaming từ Kafka, B làm luồng batch từ file và báo cáo. Mỗi dòng là một nhánh và một PR, người kia review.

| Đợt | Người A | Người B |
| --- | --- | --- |
| 1. Nền chung | **A1** Spark đọc được Kafka<br/>`chore/infra-spark-kafka` | **B1** Module Spark dùng chung<br/>`feat/spark-common` |
| 2. Bronze | **A2** Kafka → Bronze<br/>`feat/spark-bronze-card` | **B2** File settlement → Bronze<br/>`feat/spark-bronze-settlement` |
| 3. Silver | **A3** Silver giao dịch thẻ và `quarantine`<br/>`feat/spark-silver-card-transactions` | **B3** Silver settlement<br/>`feat/spark-silver-settlements` |
| 4. Hoàn thiện | **A4** Silver auth log<br/>`feat/spark-silver-card-auth` | **B4** Báo cáo đối soát<br/>`feat/spark-reconciliation` |
| 5. Nghiệm thu | **C1** Chạy với chaos mức 2, cả hai cùng làm | |

**Ai chờ ai:**

- Merge A1 và B1 trước khi sang đợt 2, vì mọi job đều dùng hai phần này.
- Từ đợt 2, hai người làm song song. B4 không cần chờ A3: B dựng bảng Silver tạm từ `data/prepared/card_transactions.jsonl` (chỉ lấy `approved=true`) theo schema bên dưới, rồi đổi sang bảng thật khi A3 merge.
- Cột `kafka_copies` của B4 đọc `bronze.card_transactions`, nên cần A2 merge trước. Các phần khác của B4 không cần.
- A3 và B3 cùng ghi vào `silver.quarantine`. Ai làm tới trước thì tạo bảng đúng schema bên dưới, người sau dùng lại.
- C1 cần A3 và B4.

## Chốt trước khi viết code

Hai người thống nhất các điểm này trước, vì đây là chỗ hai luồng gặp nhau.

- **Nơi lưu Delta:** volume `delta-data`, tại `/var/lib/minibank/lake/<layer>/<bảng>`. Cả `spark` và `spark-s3` đều đã mount volume này. Đường dẫn gốc lấy từ biến `MINIBANK_LAKE_PATH` để sau này chuyển sang S3.
- **Số tiền:** `decimal(18,2)`, không dùng `double`.
- **Thời gian:** `timestamp` theo UTC.
- **Cách chạy:** gọi job bằng `docker compose run`. Chưa đưa vào Airflow, vì image Airflow hiện tại không có Spark.

| Bảng | Một dòng là | Cột |
| --- | --- | --- |
| `silver.card_transactions` | Một giao dịch đã duyệt, khóa `event_id` | `event_id`, `event_time`, `emitted_at`, `customer_id`, `card_index`, `amount`, `currency`, `mcc`, `merchant_id`, `entry_mode`, `merchant_city`, `merchant_state`, `channel` (có thể null) |
| `silver.settlements` | Một dòng `detail`, khóa `event_id` | `event_id`, `event_date`, `amount`, `currency`, `_file_name` |
| `silver.quarantine` | Một bản ghi lỗi | `source`, `source_ref` (vị trí ở nguồn, dùng làm khóa), `event_id`, `payload`, `reason`, `_ingested_at` |

## Việc của A

### A1. Spark đọc được Kafka

- Thêm vào stage `spark-local` của [Dockerfile](infra/spark/Dockerfile) bốn JAR: `spark-sql-kafka-0-10_2.12:3.5.8`, `spark-token-provider-kafka-0-10_2.12:3.5.8`, `kafka-clients:3.4.1`, `commons-pool2:2.11.1`. Image `spark-s3` kế thừa stage này nên cũng có đủ.
- Trong [docker-compose.yml](docker-compose.yml), thêm `KAFKA_BOOTSTRAP_SERVERS`, `MINIBANK_LAKE_PATH` và `PYTHONPATH=/workspace/spark` cho **cả hai** service Spark. `spark-s3` khai báo `environment` riêng nên không nhận biến từ khối `x-spark`.

**Xong khi:** `docker compose run --rm --build spark` in `Delta smoke passed`, và Spark đếm được 3.670 message trong `card.transactions`.

### A2. Kafka → Bronze

- Viết job Structured Streaming ghi hai bảng `bronze.card_transactions` và `bronze.card_auth_logs`. Mỗi stream một checkpoint riêng.
- Đọc từ `earliest`, dùng trigger `availableNow` để job xử lý hết dữ liệu đang có rồi dừng.
- Giữ nguyên payload dạng chuỗi, không parse. Thêm `_source`, `_kafka_partition`, `_kafka_offset`, `_ingested_at` và partition theo `ingest_date`.

**Xong khi:** hai bảng có 3.670 và 3.736 dòng, chạy lại job thì số dòng không đổi.

### A3. Silver giao dịch thẻ và quarantine

- Parse JSON và ép kiểu theo [contract](contracts/sources-v1.md).
- **Tách bản lỗi trước khi bỏ trùng.** Bản có `amount="invalid"` dùng chung `event_id` với bản đúng, nên bỏ trùng trước có thể giữ nhầm bản lỗi.
- Ghi bằng `MERGE` theo `event_id`, chỉ thêm dòng chưa có. Cách này không bỏ sót event đến trễ và chạy lại không sinh trùng. Watermark để dành cho các rule cần cửa sổ thời gian.
- Ghi `quarantine` cũng bằng `MERGE`, với `source_ref` gồm topic, partition và offset.
- Giữ lại số tiền âm, vì đó là hoàn tiền.

**Xong khi:** có 3.670 `event_id` duy nhất, trong đó 105 giao dịch âm, tổng `amount` là 257.034,02 và `quarantine` trống.

### A4. Silver auth log

- Dùng lại cách làm của A3 cho `silver.card_auth_events`, giữ cả lần bị từ chối và danh sách `errors`.
- Bảng này chưa dùng cho đối soát, mà là đầu vào cho rule card testing sau này.

**Xong khi:** có 3.736 `event_id` duy nhất, trong đó 66 lần bị từ chối.

## Việc của B

### B1. Module Spark dùng chung

- Tạo `spark/common/` gồm hàm tạo `SparkSession` và hàm trả đường dẫn bảng theo layer và tên.
- Cấu hình đọc từ biến môi trường, không ghi cứng trong code.
- Viết một job nhỏ dùng module này để ghi rồi đọc lại một bảng Delta.

**Xong khi:** job nhỏ chạy được trên cả `spark` và `spark-s3`. Cần A1 merge trước để có `PYTHONPATH`; trong lúc chờ, truyền tạm bằng `docker compose run -e PYTHONPATH=/workspace/spark`.

### B2. File settlement → Bronze

- Đọc `s3a://minibank/landing/settlement/*.csv` bằng service `spark-s3`, ghi vào `bronze.settlements`.
- Giữ nguyên từng dòng dạng chuỗi, bỏ dòng header. Thêm `_source`, `_file_name`, `_ingested_at` và partition theo `ingest_date`.
- Ghi bằng `MERGE` theo `_file_name` và nội dung dòng, để file gửi lại không tạo dòng trùng.

**Xong khi:** có 4.092 dòng từ 422 file (3.670 `detail` và 422 `trailer`), chạy lại job thì số dòng không đổi.

### B3. Silver settlement

- Tách cột, ép kiểu, chỉ đưa dòng `detail` vào `silver.settlements`.
- So số dòng `detail` của từng file với `row_count` trong `trailer`. File nào lệch hoặc thiếu `trailer` thì đưa cả file vào `silver.quarantine`.

**Xong khi:** có 3.670 dòng, tổng `amount` là 257.034,02 và không file nào bị loại. Thử thêm một file bị cắt mất dòng cuối: file đó phải vào `quarantine`.

### B4. Báo cáo đối soát

Full outer join `silver.card_transactions` với `silver.settlements` theo `event_id`. Mỗi giao dịch có một `status`:

| `status` | Ý nghĩa |
| --- | --- |
| `matched` | Có ở cả hai bên, cùng số tiền |
| `amount_mismatch` | Có ở cả hai bên, khác số tiền |
| `missing_in_kafka` | Chỉ có trong settlement: event bị mất hoặc chưa đến |
| `missing_in_settlement` | Chỉ có trong hệ thống, dù ngày đó đã có file |
| `settlement_file_missing` | Ngày đó chưa có file hợp lệ |

Thêm cột `kafka_copies`, đếm số bản của mỗi `event_id` trong `bronze.card_transactions`. Silver đã bỏ trùng nên không còn thấy được event gửi hai lần.

**Xong khi:** 3.670 giao dịch đều `matched` và `kafka_copies` bằng 1. Sửa tay vài dòng trong bảng Silver tạm để thử các trạng thái còn lại.

## Việc chung: C1. Chạy với chaos mức 2

Dùng một project Compose riêng để có volume mới. Nếu bật chaos trên stack đang có, các event bị bỏ vẫn còn bản sạch từ lượt trước nên báo cáo không thấy thiếu.

```bash
# Dừng stack sạch, giữ nguyên dữ liệu
docker compose --profile "*" down

# Phát dữ liệu lỗi vào môi trường riêng
docker compose -p minibank-chaos up -d auth-log-shipper
docker compose -p minibank-chaos run --rm -e CHAOS_LEVEL=2 card-gateway
docker compose -p minibank-chaos run --rm settlement-file
```

Chạy lần lượt các job từ A2 đến B4, cũng với `-p minibank-chaos`, rồi so kết quả:

| Kiểm tra | Kết quả phải có |
| --- | --- |
| `bronze.card_transactions` | 3.783 dòng |
| `bronze.card_auth_logs` | 3.896 dòng |
| `silver.card_transactions` | 3.535 `event_id` duy nhất |
| `silver.card_auth_events` | 3.736 `event_id` duy nhất |
| `silver.quarantine` | 118 bản ghi có `amount="invalid"` |
| `reconciliation_report` | 3.535 `matched`, 135 `missing_in_kafka` |
| `kafka_copies` bằng 2 | 248 giao dịch: 130 gửi trùng, 118 có thêm bản lỗi |

Đối chiếu danh sách `missing_in_kafka` với các dòng `drop` trong `ground_truth/chaos_log.jsonl`: hai danh sách `event_id` phải giống hệt nhau. Chỉ so bằng tay hoặc trong test, không cho job đọc `ground_truth/`.

Ghi mọi chỗ bị gãy vào `docs/incidents.md`. Xong thì xóa riêng môi trường thử:

```bash
docker compose -p minibank-chaos --profile "*" down -v
```

## Lưu ý

- Các con số ở trên tính với cấu hình mẫu thẻ mặc định. Nếu đổi biến `MINIBANK_CARD_*` hoặc `MINIBANK_SAMPLE_USERS` thì phải tính lại. Hai người nên giữ cùng cấu hình.
- Dữ liệu đã phát vẫn nằm trong Kafka, không cần phát lại. Nếu topic trống, đổi `REPLAY_RUN_ID` rồi chạy lại `card-gateway`.
- Mỗi PR cần chạy job hai lần và ghi số dòng của cả hai lần vào phần "Cách kiểm tra".

## Sau phần này

| Người A | Người B |
| --- | --- |
| Debezium: Postgres → Kafka `cdc.public.*` | Chọn cách để Airflow chạy được job Spark |
| CDC → Bronze | DAG chờ file settlement, dùng lại job B2–B4 |
| Silver `customers` dạng SCD2 (B kèm) | DAG gọi FX API và credit API → Bronze |
| | Silver `cards`, `bank_accounts`, `transfers`, `fx_rates`, `credit_scores` |

Tiếp theo là star schema, `customer_360` và rule fraud/AML. Trước khi chấm precision/recall cần tăng mẫu, vì hiện chỉ có 10 nhãn fraud và 110 nhãn AML.
