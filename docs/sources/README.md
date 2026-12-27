# Chạy các nguồn giả lập

Xem [luồng nghiệp vụ](business-flows.md) để biết mỗi nguồn đóng vai hệ thống nào của ngân hàng.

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

`core-banking` áp dụng cấu hình replay cho chuyển tiền và thay đổi khách, thẻ. `card-gateway` áp dụng cho lần cấp phép thẻ, `settlement-file` cho file theo ngày. Các worker đọc file đã sắp xếp và giữ nguyên `event_time`. `emitted_at` được ghi khi giao bản ghi đến sink.

Để file settlement đến đúng nhịp với giao dịch, chạy `card-gateway` và `settlement-file` cùng lúc với cùng `REPLAY_SPEED`. Với mẫu 14 tháng, tốc độ `10000` mất khoảng một giờ.

| Biến | Ý nghĩa |
| --- | --- |
| `REPLAY_SPEED` | `0` phát ngay. `60` phát một giờ event time trong một phút |
| `REPLAY_START` | Cận đầu bao gồm, dùng ISO 8601 có múi giờ, chẳng hạn `2022-09-01T00:00:00Z` |
| `REPLAY_END` | Cận cuối loại trừ ở cùng định dạng |
| `CHAOS_LEVEL` | `0` sạch, `1` lỗi nhẹ, `2` đủ lỗi. Xem bảng bên dưới |
| `REPLAY_RUN_ID` | Mặc định `default`. Đổi tên để phát lại cùng mẫu và khoảng ngày từ đầu |

Lượt chạy, khoảng ngày, mức chaos và nội dung file đầu vào xác định checkpoint. Đổi mức chaos sẽ phát lại từ đầu. Chạy lại với cùng cấu hình để phát tiếp sau khi job dừng. Checkpoint chỉ tiến sau khi thao tác ghi thành công. Kafka và auth log có thể nhận lại bản ghi nếu worker dừng giữa lúc ghi đầu ra và lưu checkpoint. Hãy dùng `event_id` để dedup phía nhận. Postgres dùng khóa nguồn để chặn chèn lặp.

## Chế độ lỗi

| Nguồn | Mức 1 | Mức 2 có thêm |
| --- | --- | --- |
| `card-gateway` | Trùng, sai thứ tự (giữ lại 1–4 phút) | Trễ 5–30 phút, mất event, `amount="invalid"`, thêm cột `channel` |
| `core-banking` | Sai thứ tự, đổi địa chỉ khách, đổi hạn mức thẻ | Trễ 5–30 phút, xoá thẻ, số tiền âm, thêm cột `is_cross_bank` |
| FX và credit API | 429 ở request 1, 11, 21... | Thay cho mức 1: request 1, 6, 11... lần lượt lỗi 500, 429, timeout |
| `settlement-file` | Không theo mức. Dùng `SETTLEMENT_SKIP_DATE`, `SETTLEMENT_LATE_DATE`, `SETTLEMENT_RESEND` | |

Lỗi được chọn theo `event_id` nên chạy lại cho cùng kết quả, kể cả khi worker dừng giữa chừng. Bản ghi bị giữ không bao giờ chậm hơn event mới nhất đã phát quá 30 phút event time, nên watermark từ 30 phút trở lên không bỏ sót. Trong `chaos_log.jsonl`, `held_seconds` là thời gian giữ và `behind_seconds` là độ chậm so với event mới nhất đã phát. `behind_seconds` bằng 0 nghĩa là không có event nào vượt lên trước.

Tab [Dữ liệu trực tiếp](../ui.md#dữ-liệu-trực-tiếp) trên dashboard hiện các bản ghi vừa phát cùng dấu hiệu lỗi.

Đặt `CHAOS_LEVEL=0` cho lượt sạch. Sự kiện chaos được ghi vào `ground_truth/chaos_log.jsonl` để kiểm tra khi làm ingest. Trong phạm vi nguồn, Postgres đã bật logical WAL, Fluent Bit gửi auth log đến Kafka và SeaweedFS cung cấp S3 cho settlement. Debezium connector và các DAG ingest ở phần kế tiếp.

## Kiểm tra bằng Python

```bash
# Python 3.12 trở lên
python -m pip install -r services/requirements.txt
python -m unittest discover -s tests -v
```

Test dùng file mẫu tạm và sink giả để kiểm tra replay, checkpoint, các chế độ lỗi, settlement và hai API. SQL của core banking cần Postgres thật nên không nằm trong unit test. Mỗi trang nguồn có lệnh kiểm tra đầu ra khi chạy stack.
