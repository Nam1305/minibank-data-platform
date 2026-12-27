# File settlement

`settlement-file` lấy các giao dịch thẻ đã duyệt từ mẫu trước chaos. Nó tạo một CSV mỗi ngày UTC tại `s3://minibank/landing/settlement/YYYY-MM-DD.csv`. Kho dev là SeaweedFS với API tương thích S3. Từ container dùng endpoint `http://seaweedfs:8333`; từ máy dev dùng `http://127.0.0.1:8333`.

```bash
docker compose run --rm --build settlement-file
```

Job in từng object key và số giao dịch. Mỗi dòng `detail` có cùng `event_id` và số tiền với giao dịch đã duyệt. Dòng cuối `trailer` mang `row_count` để bước file ingest kiểm tra đủ dữ liệu. Chạy lại cùng mẫu tạo lại đúng key và nội dung, nên không sinh thêm file.

Với `REPLAY_SPEED=0`, mọi file được ghi ngay. Với tốc độ lớn hơn 0, file của một ngày chỉ xuất hiện khi ngày đó kết thúc theo nhịp replay, và job phát tiếp từ checkpoint khi chạy lại. `REPLAY_START` và `REPLAY_END` chọn các ngày có 00:00 UTC nằm trong khoảng, nên đặt hai mốc này vào nửa đêm.

| Biến | Tác dụng |
| --- | --- |
| `SETTLEMENT_DATE` | Chọn một ngày có trong mẫu; để trống để xuất tất cả ngày đã chuẩn bị. File được ghi ngay, bỏ qua nhịp và khoảng replay |
| `SETTLEMENT_SKIP_DATE` | Bỏ qua upload của ngày đó để thử file thiếu, dùng một key chưa có trong bucket |
| `SETTLEMENT_LATE_DATE`, `SETTLEMENT_LATE_HOURS` | Giao file của ngày đó muộn thêm số giờ event time (mặc định 6). Cần `REPLAY_SPEED` lớn hơn 0 |
| `SETTLEMENT_RESEND=1` | Upload lại cùng key và nội dung để thử file được gửi lại |

Các chế độ lỗi file ghi object key vào `ground_truth/chaos_log.jsonl`. Điều này cho phép so với Kafka để tìm giao dịch bị mất, bị trùng hoặc sai giá trị.
