# Credit bureau API

API phục vụ snapshot FICO từ `data/prepared/credit_scores.jsonl` theo `customer_id`. Chạy `prepare-data` trước. Từ container gọi `http://credit-bureau-api:8000`; từ máy dev gọi `http://127.0.0.1:8002`.

```bash
docker compose up -d --wait --build credit-bureau-api
curl "http://localhost:8002/scores?page=1&page_size=3"
curl "http://localhost:8002/scores?page=2&page_size=3"
```

`page` bắt đầu từ 1 và `page_size` từ 1 đến 100. Đọc `next_page` để biết trang kế. Trang cuối trả `next_page: null`. Các khách trong trang đã được sắp theo ID. Trang lấy dữ liệu mới sau mỗi lần chạy `prepare-data`.

`MINIBANK_CREDIT_RPM` giới hạn số request trong cửa sổ trượt 60 giây cho cả tiến trình. Nếu vượt ngưỡng, API trả 429 cùng `Retry-After`. Đặt `CHAOS_LEVEL=1` hoặc `2` để thử thêm lỗi 429, 500 và timeout theo cùng lịch với [FX API](fx-rate-api.md). Request bị lỗi giả lập không tính vào giới hạn.
