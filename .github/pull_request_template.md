<!-- Tên PR theo dạng: loại(phạm vi): mô tả. Ví dụ: feat(spark): merge CDC cards into silver.cards -->

## Mục đích

<!-- Task nào trong PLAN.md (ngày mấy, dòng nào). Vì sao cần làm. -->

## Thay đổi

<!-- Liệt kê ngắn những gì đã thêm hoặc sửa. -->

## Cách kiểm tra

<!-- Lệnh để chạy, kết quả mong đợi (số dòng, bảng nào có dữ liệu, ảnh chụp nếu có). -->

## Checklist

- [ ] Tên PR đúng định dạng `loại(phạm vi): mô tả`
- [ ] Đã chạy thử trên máy, `docker compose up` vẫn lên đủ service
- [ ] Job dữ liệu chạy lại 2 lần cho cùng kết quả (idempotent)
- [ ] Schema khớp `contracts/`, hoặc đã sửa `contracts/`
- [ ] Không đọc `ground_truth/` (trừ job chấm điểm rule)
- [ ] Không commit dữ liệu, secret hay `.env`. Biến mới đã thêm vào `.env.example`

## Học được / còn chưa hiểu

<!-- 1–3 dòng: khái niệm mới gặp trong task này, chỗ còn mơ hồ. Người review dựa vào đây để giải thích thêm. -->
