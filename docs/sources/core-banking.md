# Core banking

`core-banking` tạo bốn bảng `public.customers`, `cards`, `bank_accounts`, `transfers` trong Postgres. Nó nạp snapshot khách và thẻ trước, sau đó phát chuyển tiền theo thời gian. Tài khoản AML được tạo khi gặp giao dịch đầu tiên tham chiếu đến nó. Mỗi giao dịch ghi hai tài khoản và bản ghi chuyển tiền trong cùng một transaction PostgreSQL.

```bash
docker compose run --rm --build core-banking
docker compose exec postgres psql -U minibank -d minibank -c "SHOW wal_level"
docker compose exec postgres psql -U minibank -d minibank -c "SELECT count(*) FROM public.transfers"
```

`wal_level` phải là `logical`. Số chuyển tiền bằng số `event_id` đã nạp. Một volume mới với mẫu mặc định có IBM AML sẽ nhận tối đa 2.000 giao dịch. Có thể kiểm tra các bảng còn lại bằng `\dt` trong `psql`.

Chạy lại một lượt đã hoàn thành sẽ báo `0 transfer records processed` từ checkpoint. Đổi `REPLAY_RUN_ID` phát lại từ file mà không chèn trùng vào cùng DB. Khi cập nhật một khách để chuẩn bị demo CDC, trigger cập nhật `updated_at`.

```sql
UPDATE public.customers SET address = 'MiniBank CDC demo' WHERE customer_id = 0;
```

Snapshot khách không có thời điểm mở tài khoản gốc. Ngày mở thẻ có độ chính xác đến tháng. Sự kiện chuyển tiền mới dùng `event_time` từ IBM và `emitted_at` từ replay. Cấu hình cho Debezium có thể đọc các bảng này qua logical WAL khi làm bước CDC.
