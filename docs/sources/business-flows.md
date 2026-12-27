# Luồng nghiệp vụ của các nguồn giả lập

Trang này mô tả mỗi service đóng vai hệ thống nào của ngân hàng, xử lý nghiệp vụ gì và đơn giản hóa những gì. Cách chạy nằm ở [hướng dẫn replay](README.md), kiểu dữ liệu từng trường ở [contract nguồn](../../contracts/sources-v1.md).

## Bức tranh chung

| Service | Vai trò | Nghiệp vụ | Đầu ra |
| --- | --- | --- | --- |
| [`core-banking`](#core-banking) | Hệ thống lõi | Quản lý khách và thẻ, ghi nhận chuyển tiền | Postgres |
| [`card-gateway`](#card-gateway) | Cổng cấp phép thẻ | Duyệt hoặc từ chối lần quẹt thẻ | Kafka |
| [`settlement-file`](#settlement-file) | Tổ chức thẻ | Gửi file đối soát cuối ngày | CSV trên S3 |
| [`fx-rate-api`](#fx-rate-api) | Đối tác tỷ giá | Cung cấp tỷ giá theo ngày | REST API |
| [`credit-bureau-api`](#credit-bureau-api) | Trung tâm tín dụng | Cung cấp điểm FICO | REST API |

Các nguồn thuộc hai miền độc lập:

- **Miền thẻ** dùng `customer_id` và `card_index`: khách, thẻ, lần quẹt thẻ, settlement và điểm FICO.
- **Miền chuyển tiền** dùng `(bank_id, account_id)`: tài khoản và lệnh chuyển tiền.

Hai miền đến từ hai bộ dữ liệu IBM không có khóa chung, nên không thể biết khách thẻ nào sở hữu tài khoản chuyển tiền nào. Không tự ghép ID giữa hai miền.

```mermaid
flowchart LR
    subgraph card["Miền thẻ"]
        core1["core-banking<br/>khách và thẻ"]
        gateway["card-gateway<br/>cấp phép thẻ"]
        settlement["settlement-file<br/>đối soát cuối ngày"]
        credit["credit-bureau-api<br/>điểm FICO"]
    end
    subgraph aml["Miền chuyển tiền"]
        core2["core-banking<br/>tài khoản và chuyển tiền"]
    end
    fx["fx-rate-api<br/>tỷ giá"]

    core1 -. "customer_id, card_index" .- gateway
    core1 -. "customer_id" .- credit
    gateway -. "event_id" .- settlement
    core2 -. "loại tiền, ngày" .- fx
```

Đường nét đứt là khóa dùng để nối dữ liệu ở phía nhận. Các service không gọi lẫn nhau.

## core-banking

Đóng vai cơ sở dữ liệu lõi của ngân hàng, gồm hai luồng chạy song song.

### Quản lý khách hàng và thẻ

1. Nạp trạng thái ban đầu: các thẻ đã mở trước kỳ dữ liệu và chủ thẻ.
2. Phát các thay đổi theo thời gian:

| Nghiệp vụ | Diễn biến | Thay đổi trong Postgres | Khi nào có |
| --- | --- | --- | --- |
| Mở thẻ | Khách nhận thẻ mới. Nếu là thẻ đầu tiên, khách cũng được tạo lúc này | `INSERT` vào `cards`, có thể cả `customers` | Luôn có |
| Đổi địa chỉ | Khách chuyển nơi ở | `UPDATE customers` | Chaos từ mức 1 |
| Đổi hạn mức | Hạn mức một thẻ tăng thêm 1.000 | `UPDATE cards` | Chaos từ mức 1 |
| Đóng thẻ | Thẻ bị đóng sau giao dịch cuối cùng của nó trong mẫu | `DELETE` khỏi `cards` | Chaos mức 2 |

Ngày mở thẻ lấy từ bộ IBM. Ba nghiệp vụ còn lại là dữ liệu tự tạo, vì IBM không có lịch sử thay đổi khách.

### Chuyển tiền

1. Một tài khoản gửi tiền tới tài khoản khác, cùng hoặc khác ngân hàng. Bộ IBM cũng có lệnh mà bên gửi và bên nhận là cùng một tài khoản, chủ yếu là `Reinvestment`.
2. Hệ thống tạo tài khoản gửi và nhận nếu chưa có.
3. Hệ thống ghi lệnh vào `transfers`: hai bên, số tiền gửi và nhận, loại tiền mỗi bên, hình thức và thời gian.

Bước 2 và 3 nằm trong cùng một transaction, nên không có lệnh nào trỏ tới tài khoản chưa tồn tại. Đây là dữ liệu đầu vào cho các rule AML gom tiền, rải tiền và chuyển vòng tròn. Các rule này cần bỏ qua lệnh tự chuyển, vì chúng không thể hiện quan hệ giữa hai tài khoản.

### Phần được đơn giản hóa

- Không có số dư. Service ghi lại lệnh đã xảy ra, không trừ hoặc cộng tiền và không kiểm tra đủ tiền.
- Lệnh chuyển không có trạng thái chờ duyệt, thất bại hay hoàn tiền.

Chi tiết: [Core banking](core-banking.md).

## card-gateway

Đóng vai cổng cấp phép, nơi quyết định một lần quẹt thẻ được duyệt hay bị từ chối.

1. Khách dùng thẻ tại một merchant, trực tiếp hoặc online.
2. Cổng có kết quả duyệt hoặc từ chối. Lần bị từ chối kèm lý do, chẳng hạn `Bad PIN`.
3. Mọi lần cấp phép được ghi vào auth log. Fluent Bit chuyển log này vào topic `card.auth_logs`.
4. Chỉ lần được duyệt mới thành giao dịch trong topic `card.transactions`.

```mermaid
flowchart LR
    swipe["Lần quẹt thẻ"] --> log["Auth log"]
    log -- "Fluent Bit" --> auth["card.auth_logs"]
    swipe --> approved{"Được duyệt?"}
    approved -- "Có" --> transactions["card.transactions"]
    approved -- "Không" --> stop["Chỉ có trong auth log"]
```

Dùng `card.transactions` để tính chi tiêu và `card.auth_logs` để tìm dấu hiệu như nhiều lần từ chối liên tiếp. Một lần quẹt được duyệt có cùng `event_id` ở cả hai topic, nên đừng cộng hai topic với nhau.

Một số giao dịch được duyệt có `amount` âm. Đa số có một lần mua trước đó cùng thẻ và cùng merchant, nên được hiểu là hoàn tiền. Đây là dữ liệu gốc hợp lệ, không phải lỗi giả lập: giữ lại và trừ vào chi tiêu, đừng đưa vào quarantine.

### Phần được đơn giản hóa

- Kết quả duyệt có sẵn trong dữ liệu IBM: trường lỗi trống nghĩa là được duyệt. Cổng không kiểm tra PIN, hạn mức hay trạng thái thẻ trong `core-banking`.
- Hoàn tiền không có loại sự kiện riêng và không trỏ tới giao dịch gốc, chỉ nhận ra qua số tiền âm.

Chi tiết: [Card gateway và auth log](card-gateway.md).

## settlement-file

Đóng vai tổ chức thẻ gửi danh sách giao dịch cần thanh toán vào cuối ngày.

1. Một ngày giao dịch kết thúc theo giờ UTC.
2. Service gom các giao dịch thẻ đã duyệt của ngày đó.
3. Service ghi file `landing/settlement/YYYY-MM-DD.csv`. Mỗi giao dịch, kể cả khoản âm, là một dòng `detail`, dòng cuối `trailer` ghi tổng số giao dịch.
4. Ngân hàng so file với giao dịch nhận từ `card.transactions` theo `event_id`.

File được tạo từ dữ liệu trước khi bơm lỗi, nên là mốc để đối soát:

| Kết quả so sánh | Ý nghĩa |
| --- | --- |
| Có trong file, không có trong Kafka | Event bị mất hoặc chưa đến |
| Một `event_id` xuất hiện nhiều lần trong Kafka | Event bị gửi trùng, hoặc có thêm bản sai định dạng |
| Số tiền khác nhau | Giá trị phía Kafka bị sai |
| Số dòng `detail` khác `row_count` | File không đầy đủ |

Service cũng giả lập được file thiếu, đến muộn và bị gửi lại.

### Phần được đơn giản hóa

- File không có phí, tỷ giá, tranh chấp hay bù trừ giữa các ngân hàng.
- File chỉ đến theo nhịp cuối ngày khi `REPLAY_SPEED` lớn hơn 0. Với `REPLAY_SPEED=0`, mọi file được ghi ngay.

Chi tiết: [File settlement](settlement-file.md).

## fx-rate-api

Đóng vai đối tác cung cấp tỷ giá, để quy các lệnh chuyển nhiều loại tiền về một đồng tiền chung.

1. Phía nhận hỏi tỷ giá của một đồng tiền gốc vào một ngày.
2. Nếu đã từng được hỏi, API trả kết quả trong cache.
3. Nếu chưa, API lấy tỷ giá lịch sử thật từ Frankfurter, lưu cache rồi trả về.

Khi sử dụng cần lưu ý:

- Ngày của tỷ giá có thể khác ngày yêu cầu. Đọc `date` trong từng dòng để biết ngày thật.
- `transfers` ghi tên tiền tệ theo IBM, chẳng hạn `US Dollar`, còn API dùng mã như `USD`. Phía nhận cần bảng ánh xạ.
- Tỷ giá ngày 2022-09-02 có đủ 15 loại tiền trong bộ AML, kể cả Bitcoin (`BTC`). Vẫn cần xử lý trường hợp một ngày khác thiếu tỷ giá, theo hướng trong [PLAN.md](../../PLAN.md).

Chi tiết: [FX rate API](fx-rate-api.md).

## credit-bureau-api

Đóng vai trung tâm tín dụng bên ngoài, cung cấp điểm FICO để bổ sung vào hồ sơ Customer 360.

1. Phía nhận gọi trang đầu của danh sách điểm.
2. API trả `customer_id`, `fico_score` và số trang kế tiếp.
3. Phía nhận gọi tiếp đến khi `next_page` là `null`.
4. Nếu gọi quá giới hạn mỗi phút, API trả 429 và cho biết cần chờ bao lâu qua `Retry-After`.

Khi sử dụng cần lưu ý:

- Mỗi khách chỉ có một điểm tại một thời điểm chụp. API không có lịch sử điểm.
- API trả điểm cho mọi khách trong mẫu, kể cả khách chưa mở thẻ đầu tiên trong `core-banking`. Phía nhận cần chấp nhận điểm đến trước thông tin khách.

Chi tiết: [Credit bureau API](credit-bureau-api.md).

## Hành vi chung

- **Thời gian:** `event_time` là lúc nghiệp vụ xảy ra theo dữ liệu gốc, `emitted_at` là lúc service phát bản ghi. Dữ liệu gốc không có múi giờ nên được quy ước là UTC.
- **Lịch dữ liệu:** miền thẻ và miền chuyển tiền thuộc hai giai đoạn khác nhau. Không so sánh trực tiếp thời gian giữa hai miền.
- **Nhãn:** nhãn gian lận và rửa tiền chỉ nằm trong `ground_truth/`, dùng để chấm rule và không có trong dữ liệu phát ra.
- **Lỗi giả lập:** `CHAOS_LEVEL` và các biến `SETTLEMENT_*` tạo lỗi có chủ đích. Xem [bảng chế độ lỗi](README.md#chế-độ-lỗi).
