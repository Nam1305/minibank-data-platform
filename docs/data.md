# Dữ liệu nguồn MiniBank

Hai bộ IBM là dữ liệu tổng hợp độc lập. Miền thẻ dùng `customer_id` và `card_index`. Miền AML dùng cặp `(bank_id, account_id)`. Giữ nguyên hai bộ khóa khi dựng bảng nguồn.

| Dataset | File dưới `data/raw/` | Dùng cho |
| --- | --- | --- |
| [IBM Credit Card Transactions](https://www.kaggle.com/datasets/ealtman2019/credit-card-transactions) | `ibm_credit_card/sd254_users.csv`, `ibm_credit_card/sd254_cards.csv`, `ibm_credit_card/credit_card_transactions-ibm_v2.csv` | Khách, thẻ, FICO, sự kiện cấp phép và đối soát |
| [IBM Transactions for AML](https://www.kaggle.com/datasets/ealtman2019/ibm-transactions-for-anti-money-laundering-aml?select=HI-Small_Trans.csv) | `ibm_aml/HI-Small_Trans.csv` (~476 MB) | Tài khoản ngân hàng và giao dịch chuyển tiền |
| [Frankfurter](https://frankfurter.dev/) | API lịch sử, cache theo ngày và đồng tiền gốc | [Nguồn tỷ giá](sources/fx-rate-api.md) |

Sau khi đăng nhập Kaggle CLI, dùng `bash scripts/download_data.sh` để tải theo từng file hoặc thêm `card` hay `aml` để tải riêng. Trên Windows có thể dùng Git Bash hoặc giải nén thủ công vào đúng đường dẫn trong bảng. Hai bộ IBM có sẵn nhãn đánh giá; giữ file và nhãn trong các thư mục đã được Git bỏ qua.

## Tạo mẫu dev

```bash
docker compose run --rm --build prepare-data
```

Nếu đã có Python 3.12, chạy `python -m services.prepare` từ gốc repo cũng tạo cùng đầu ra. Compose mount `data/raw` ở chế độ chỉ đọc. Khi thiếu IBM AML, job chuẩn bị riêng miền thẻ. Đặt `MINIBANK_REQUIRE_IBM_AML=1` trong `.env` để báo lỗi nếu thiếu file AML.

| Đầu ra | Nội dung |
| --- | --- |
| `data/prepared/customers.jsonl`, `cards.jsonl`, `credit_scores.jsonl` | Snapshot theo khách thẻ đã chọn. `customer_id` là vị trí dòng từ 0 trong file users |
| `data/prepared/card_transactions.jsonl` | Mọi lần cấp phép trong mẫu, bao gồm lần bị từ chối |
| `data/prepared/transfers.jsonl` | Giao dịch AML theo timestamp. Tài khoản được xác định từ phía gửi và nhận |
| `data/prepared/core_changes.jsonl` | Thẻ mở trong khoảng dữ liệu, và thay đổi giả lập của khách, thẻ dùng khi bật chaos |
| `data/prepared/settlement_days.jsonl` | Các ngày có giao dịch thẻ, dùng để phát file settlement theo nhịp |
| `data/prepared/manifest.json` | Số dòng và khoảng event time của từng đầu ra |
| `ground_truth/card_fraud.jsonl`, `aml.jsonl`, `label_summary.json` | Nhãn gốc nối bằng `event_id` và số nhãn dương theo nguồn |

Job đọc CSV tuần tự rồi chỉ giữ mẫu để sắp xếp. Ngày giờ gốc thiếu múi giờ được gắn UTC theo quy ước của dự án. ID giao dịch dùng khóa nguồn và vị trí dòng trong file gốc, nên vẫn ổn định khi đổi khoảng ngày hoặc giới hạn mẫu. Tên, số thẻ và CVV không xuất vào dữ liệu nguồn. Xem field và khóa trong [contract v1](../contracts/sources-v1.md).

## Giới hạn và khoảng ngày

| Biến trong `.env` | Mặc định | Tác dụng |
| --- | --- | --- |
| `MINIBANK_SAMPLE_USERS` | `8` | Chọn ID khách từ 0 đến trước giá trị này |
| `MINIBANK_CARD_ROWS_PER_USER` | `500` | Trần số giao dịch mỗi khách |
| `MINIBANK_CARD_SCAN_ROWS` | `250000` | Số dòng tối đa quét từ CSV thẻ |
| `MINIBANK_CARD_FROM`, `MINIBANK_CARD_TO` | `2019-01-01`, `2020-03-01` | Khoảng ngày UTC của giao dịch thẻ. Để trống để lấy từ đầu lịch sử mỗi khách |
| `MINIBANK_AML_ROWS` | `2000` | Trần số giao dịch AML được giữ |
| `MINIBANK_AML_FROM`, `MINIBANK_AML_TO` | Trống | Khoảng ngày UTC của giao dịch AML |

`FROM` tính cả ngày đầu, `TO` loại ngày cuối. Dùng dạng `YYYY-MM-DD`. Nếu mẫu bị cắt sớm, xem `manifest.json` và tăng trần phù hợp với RAM hoặc chọn khoảng ngày hẹp hơn.

Mẫu mặc định dùng để kiểm tra ingestion. Để chấm rule AML, chọn các khoảng liền mạch, giữ lịch sử trước khoảng chấm theo kích thước cửa sổ của rule và kiểm tra độ phủ nhãn trong `label_summary.json`. Rút ngẫu nhiên từng giao dịch có thể làm đứt chuỗi chuyển tiền và giảm fan-in/fan-out.

Để thử đường chuyển nhãn và hiển thị kết quả, giữ khoảng ngày thẻ mặc định, thêm cấu hình sau vào `.env` rồi chạy lại `prepare-data`:

```dotenv
MINIBANK_AML_FROM=2022-09-02
MINIBANK_AML_TO=2022-09-03
MINIBANK_AML_ROWS=20000
```

Với các file IBM đang dùng và giới hạn thẻ mặc định, cấu hình này cho 3.736 giao dịch thẻ với 10 nhãn fraud và 20.000 chuyển tiền với 110 nhãn AML. Trần 20.000 dòng chỉ giữ một phần ngày AML. Dùng mẫu này để kiểm tra luồng dữ liệu có nhãn; khi đo rule theo cửa sổ 24 giờ, cần nạp đầy đủ lịch sử liên quan trước khi chấm.
