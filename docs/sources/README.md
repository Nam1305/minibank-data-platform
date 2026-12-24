# Chạy các nguồn giả lập

Tạo mẫu theo [hướng dẫn dữ liệu](../data.md) rồi bật nhóm nguồn cần dùng. Các lệnh dưới đây chạy từ thư mục gốc repo và dùng các profile trong [Compose](../../docker-compose.yml).

| Nguồn | Lệnh | Kiểm tra |
| --- | --- | --- |
| Core banking | `docker compose run --rm --build core-banking` | [Bốn bảng nguồn Postgres](core-banking.md) |
| Card gateway và auth log | `docker compose up -d auth-log-shipper` rồi `docker compose run --rm --build card-gateway` | [Hai topic Kafka](card-gateway.md) |
| FX API | `docker compose up -d --wait --build fx-rate-api` | [Tỷ giá theo ngày và cache](fx-rate-api.md) |
| Credit bureau API | `docker compose up -d --wait --build credit-bureau-api` | [FICO phân trang](credit-bureau-api.md) |
| Settlement | `docker compose run --rm --build settlement-file` | [CSV đối soát theo ngày](settlement-file.md) |

Danh sách cổng host và tên service ở [sơ đồ Docker network](../docker-network.md). Các job một lần tự thoát sau khi phát xong. Postgres, Kafka, SeaweedFS hoặc Fluent Bit có thể tiếp tục chạy để kiểm tra đầu ra. Dừng các profile bằng `docker compose --profile "*" down`. Volume được giữ cho lượt sau.

## Phát tiếp và phát lại

`core-banking` áp dụng cấu hình replay cho chuyển tiền. `card-gateway` áp dụng cho lần cấp phép thẻ. Hai worker đều đọc file đã sắp xếp và giữ nguyên `event_time`. Chúng ghi `emitted_at` khi giao bản ghi đến sink.

| Biến | Ý nghĩa |
| --- | --- |
| `REPLAY_SPEED` | `0` phát ngay. `60` phát một giờ event time trong một phút |
| `REPLAY_START` | Cận đầu bao gồm, dùng ISO 8601 có múi giờ, chẳng hạn `2022-09-01T00:00:00Z` |
| `REPLAY_END` | Cận cuối loại trừ ở cùng định dạng |
| `REPLAY_RUN_ID` | Mặc định `default`. Đổi tên để phát lại cùng mẫu và khoảng ngày từ đầu |

Lượt chạy, khoảng ngày và nội dung file đầu vào xác định checkpoint. Chạy lại với cùng cấu hình để phát tiếp sau khi job dừng. Checkpoint chỉ tiến sau khi thao tác ghi thành công. Kafka và auth log có thể nhận lại bản ghi nếu worker dừng giữa lúc ghi đầu ra và lưu checkpoint. Hãy dùng `event_id` để dedup phía nhận. Postgres dùng khóa nguồn để chặn chèn lặp.

Đặt `CHAOS_LEVEL=0` cho lượt sạch. Các chế độ lỗi của từng nguồn được mô tả trong bảng ở trên. Sự kiện chaos được ghi vào `ground_truth/chaos_log.jsonl` để kiểm tra khi làm ingest. Trong phạm vi nguồn, Postgres đã bật logical WAL, Fluent Bit gửi auth log đến Kafka và SeaweedFS cung cấp S3 cho settlement. Debezium connector và các DAG ingest ở phần kế tiếp.

## Kiểm tra bằng Python

```bash
python -m pip install -r services/requirements.txt
python -m unittest discover -s tests -v
```

Test dùng file mẫu tạm để kiểm tra khoảng replay, checkpoint khi sink lỗi và cách tách nhãn AML. Mỗi trang nguồn có lệnh kiểm tra đầu ra khi chạy stack.
