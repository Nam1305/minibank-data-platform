# Contract nguồn dev v1

| Nguồn | Grain và khóa | Dữ liệu phát ra |
| --- | --- | --- |
| Postgres `public.customers` | Một khách thẻ, `customer_id` (integer) | `address`, `city`, `state`, `updated_at` |
| Postgres `public.cards` | Một thẻ của khách, `(customer_id, card_index)` (integer, integer) | `brand`, `card_type`, `opened_on` (ngày đầu tháng mở thẻ), `credit_limit` (numeric), `updated_at`. Thẻ bị đóng là một lệnh `DELETE` |
| Postgres `public.bank_accounts` | Một tài khoản của một ngân hàng AML, `(bank_id, account_id)` (text, text) | `updated_at` |
| Postgres `public.transfers` | Một lệnh chuyển AML, `event_id` (UUID) | Tài khoản gửi và nhận, tiền trả và nhận (numeric), hai tên tiền tệ theo IBM, phương thức, `event_time`, `emitted_at`. Từ chaos mức 2 có thêm `is_cross_bank` (boolean, null ở các dòng cũ) |
| Kafka `card.transactions` | Một lần duyệt thẻ, `event_id` (chuỗi UUID) | Payload JSON bên dưới. Kafka key là `customer_id:card_index` |
| Kafka `card.auth_logs` | Một lần cấp phép thẻ, `event_id` (chuỗi UUID) | Cùng payload, gồm cả lần từ chối. Fluent Bit có thể thêm timestamp vận chuyển |
| FX API `GET /rates?date=YYYY-MM-DD&base=USD` | Một tỷ giá cho mỗi cặp tiền theo ngày được nguồn trả về | `requested_date`, `base`, `rates[]`. Mỗi rate gồm `date`, `base`, `quote`, `rate`. Ngày quan sát có thể khác ngày yêu cầu |
| Credit API `GET /scores?page=1&page_size=50` | Một ảnh chụp điểm FICO cho khách thẻ, `customer_id` | `page`, `next_page` (integer hoặc null), `scores[]` gồm `customer_id` và `fico_score` (integer) |
| S3 `minibank/landing/settlement/YYYY-MM-DD.csv` | Một file theo ngày, một dòng chi tiết mỗi giao dịch dự kiến settlement | CSV gồm `record_type,event_id,event_date,amount,currency,row_count`. Dòng `trailer` ghi tổng số dòng `detail` |

Một record thẻ gồm `event_id`, `event_time` và `emitted_at` (ISO 8601), `customer_id` và `card_index` (integer), `amount` (chuỗi decimal, có thể âm khi hoàn tiền), `currency` (`USD`), `mcc`, `merchant_id`, `entry_mode` (chuỗi), `merchant_city` và `merchant_state` (chuỗi hoặc null), `approved` (boolean) và `errors` (mảng chuỗi). `approved` được suy ra từ trường `Errors?` trống. Giờ gốc không có timezone, nên bản dev gắn UTC theo quy ước để sắp xếp và phát lại. `emitted_at` là giờ phát UTC. Ở chaos mức 2, record có `event_time` thuộc nửa sau của mẫu mang thêm `channel` (`online` hoặc `in_store`, suy ra từ `entry_mode`). Phía nhận phải đọc được cả hai dạng.

ID giao dịch ổn định với cùng bản CSV và thứ tự dòng gốc. `customer_id` là chỉ số dòng bắt đầu từ 0 trong file users của bộ thẻ. Hai miền thẻ và AML giữ bộ khóa riêng. Label và nhật ký chaos nằm trong `ground_truth/`. Luồng replay và các payload không cần label. Tên, số thẻ và CVV từ CSV gốc không được đưa vào bản ghi nguồn.

Khi gateway chạy chaos mức 2, một số bản sao có `amount="invalid"` để kiểm tra quarantine. Core banking ở mức 2 chèn thêm một số lệnh chuyển có `amount_paid` âm với `event_id` riêng. Xem [tài liệu từng nguồn](../docs/sources/README.md) để phân biệt lỗi giả lập với hành vi ở chế độ sạch.
