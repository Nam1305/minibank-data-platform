# Card gateway và auth log

`card-gateway` phát giao dịch đã duyệt vào `card.transactions` với key `customer_id:card_index`. Nó ghi mọi lần cấp phép vào `/logs/auth.jsonl`. Fluent Bit tail cùng volume và chuyển các dòng JSON vào `card.auth_logs`, kể cả lần bị từ chối.

Compose đợi Kafka healthy rồi tạo sẵn hai topic bằng `kafka-topics-init`. Job khởi tạo có thể chạy lại và giữ nguyên các topic đã tạo.

```bash
docker compose up -d auth-log-shipper
docker compose run --rm --build card-gateway
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 --topic card.transactions --from-beginning --max-messages 3 --timeout-ms 15000
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 --topic card.auth_logs --from-beginning --max-messages 3 --timeout-ms 15000
```

Hai topic dùng chung `event_id` để nhận ra cùng một lần cấp phép. Khi chạy sạch, `card.transactions` chỉ có `approved=true`; auth log cũng mang `approved=false` và danh sách lỗi. Fluent Bit lưu vị trí tail riêng. Giữ volume auth log và volume state cùng nhau khi dừng stack.

Ở mức 1, một số ID được gửi hai lần và một số khác bị giữ lại 1–4 phút nên đến sai thứ tự. Mức 2 giữ thêm một số lần cấp phép 5–30 phút, thêm trường `channel` ở nửa sau của mẫu, bỏ giao dịch đã duyệt khỏi topic giao dịch hoặc gửi thêm một bản có `amount="invalid"`. Auth log vẫn lưu lần cấp phép gốc, và bản ghi bị giữ đến muộn ở cả hai topic. Quyết định dựa trên `event_id` để tái hiện khi đổi lượt replay. Xem `ground_truth/chaos_log.jsonl` để đối chiếu `topic`, `action`, `event_id` và `run_id`.
