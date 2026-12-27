# FX rate API

API đọc tỷ giá tham chiếu lịch sử từ Frankfurter và lưu cache trên volume `fx-cache` theo cặp ngày và đồng tiền gốc. Từ container gọi `http://fx-rate-api:8000`; từ máy dev gọi `http://127.0.0.1:8001`.

```bash
docker compose up -d --wait --build fx-rate-api
curl "http://localhost:8001/health"
curl "http://localhost:8001/rates?date=2022-09-02&base=USD"
```

Response có `requested_date`, `base` và `rates`. Mỗi tỷ giá có `date`, `base`, `quote`, `rate`; dùng `date` trong từng dòng để biết ngày quan sát thật. Lần gọi đầu cần mạng; gọi lại cùng tham số dùng cache, kể cả sau khi restart container. Lỗi upstream không ghi vào cache.

Khi container khởi động với `CHAOS_LEVEL=1`, request dữ liệu 1, 11, 21... trả 429 và `Retry-After: 1`. Mức 2 làm lỗi request 1, 6, 11... lần lượt với 500, 429 và timeout. Timeout giữ kết nối `CHAOS_TIMEOUT_SECONDS` giây (mặc định 30) rồi trả 504, nên client cần đặt timeout ngắn hơn. Gọi tuần tự thì retry một lần là đủ. `/health` vẫn trả 200 để kiểm tra tiến trình.
