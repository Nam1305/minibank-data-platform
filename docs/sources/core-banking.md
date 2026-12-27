# Core banking

`core-banking` tạo bốn bảng `public.customers`, `cards`, `bank_accounts`, `transfers` trong Postgres. Nó nạp snapshot các thẻ đã mở trước khoảng dữ liệu cùng chủ thẻ, sau đó phát song song hai luồng: thẻ mở mới theo `opened_on` và chuyển tiền theo thời gian. Hai miền có lịch khác nhau nên mỗi luồng tính nhịp từ mốc đầu của mình. Tài khoản AML được tạo khi gặp giao dịch đầu tiên tham chiếu đến nó. Mỗi giao dịch ghi hai tài khoản và bản ghi chuyển tiền trong cùng một transaction PostgreSQL.

```bash
docker compose run --rm --build core-banking
docker compose exec postgres psql -U minibank -d minibank -c "SHOW wal_level"
docker compose exec postgres psql -U minibank -d minibank -c "SELECT count(*) FROM public.transfers"
```

`wal_level` phải là `logical`. Số chuyển tiền bằng số `event_id` đã nạp. Một volume mới với mẫu mặc định có IBM AML sẽ nhận tối đa 2.000 giao dịch. Có thể kiểm tra các bảng còn lại bằng `\dt` trong `psql`.

Chạy lại một lượt đã hoàn thành sẽ báo `0 transfer records processed` từ checkpoint. Đổi `REPLAY_RUN_ID` phát lại từ file mà không chèn trùng vào cùng DB. Trigger cập nhật `updated_at` mỗi khi khách hoặc thẻ đổi.

Bộ IBM không có lịch sử thay đổi khách, nên các thay đổi dưới đây là giả lập và chỉ chạy khi bật chaos. Mỗi thay đổi có hiệu lực được ghi vào `ground_truth/chaos_log.jsonl`.

- Mức 1: mỗi khách đổi địa chỉ một lần (`customer_moved`) và một thẻ đổi hạn mức (`credit_limit_changed`). Dùng để thử SCD2 và `MERGE`. Một số lệnh chuyển được chèn sai thứ tự.
- Mức 2: xoá một thẻ của mỗi khách thứ tư (`card_closed`), chèn lệnh chuyển trễ 5–30 phút, thêm bản ghi `amount_paid` âm, và `ALTER TABLE` thêm `is_cross_bank` ở nửa sau của mẫu.

Lệnh chuyển đã có trong DB sẽ không được chèn lại. Để thấy đủ lỗi của một mức, chạy trên volume Postgres mới. Bảng `minibank_replay.closed_cards` ghi thẻ đã xoá để lượt sau không tạo lại; đừng đưa schema này vào CDC.

Muốn tự đổi một khách khi demo CDC:

```sql
UPDATE public.customers SET address = 'MiniBank CDC demo' WHERE customer_id = 0;
```

Snapshot khách không có thời điểm mở tài khoản gốc. Ngày mở thẻ có độ chính xác đến tháng. Sự kiện chuyển tiền mới dùng `event_time` từ IBM và `emitted_at` từ replay. Cấu hình cho Debezium có thể đọc các bảng này qua logical WAL khi làm bước CDC.
