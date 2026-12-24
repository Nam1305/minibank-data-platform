# UI theo dõi nguồn MiniBank

Chạy từ gốc repo khi Docker Engine đã sẵn sàng.

```bash
docker compose up -d --build ui
```

Mở [localhost:8090](http://localhost:8090). Đổi cổng host bằng `MINIBANK_UI_PORT` trong `.env`. Chỉ bật thêm nhóm nguồn cần dùng theo [hướng dẫn replay](sources/README.md). Xem đường đi và cổng trong [sơ đồ Docker network](docker-network.md).

- **Trực tiếp** đọc số lượng dòng từ `data/prepared/manifest.json`, kiểm tra kết nối dịch vụ và hiển thị tiến độ gần nhất của core banking, card gateway và settlement. Kết nối Kafka hoặc Postgres chỉ cho biết cổng đang mở. Số replay là số đã xử lý trong lượt ghi nhận gần nhất.
- **Mô phỏng** chạy qua từng bước của luồng đã chọn. Nút này minh họa đường dữ liệu trên giao diện. Dùng các lệnh có thể sao chép ở từng bước để thực sự chạy job.
- **Docker images** hiển thị tên image và lệnh build. UI phục vụ qua loopback, chỉ đọc manifest, số liệu tổng hợp và trạng thái mạng. Nội dung CSV, nhãn và mật khẩu không xuất qua UI.

### Xem trước bằng Python

```bash
python ui/server.py --port 8091
```

Mở [localhost:8091](http://localhost:8091). Bản xem trước dùng Python standard library, đọc được manifest local và chế độ mô phỏng. Chỉ bản Docker mới kiểm tra được Fluent Bit qua cổng metrics nội bộ.

### Image nằm ở đâu

| Image | Định nghĩa | Cách build |
| --- | --- | --- |
| `minibank-ui:dev` | `ui/Dockerfile` | `docker compose build ui` |
| `minibank-sources:dev` | `services/Dockerfile` | `docker compose build prepare-data` |
| `minibank-spark:dev` | `infra/spark/Dockerfile` | `docker compose build spark` |
| `minibank-spark-s3:dev` | `infra/spark/Dockerfile` | `docker compose build spark-s3` |

Sau khi build, `docker image ls` hiển thị các tag trong Docker Engine của máy đó. Postgres, Kafka, Fluent Bit, SeaweedFS và Airflow dùng image đã pin trong [Compose](../docker-compose.yml), được tự pull khi bật service tương ứng.

Nếu đã có file export UI `dist/minibank-ui_dev_linux-amd64.tar`, nạp thẳng vào Docker Desktop chạy Linux containers:

```bash
docker load -i dist/minibank-ui_dev_linux-amd64.tar
docker compose up -d --no-build ui
```

File export dùng cho Linux AMD64. Trên ARM64, dùng `docker compose build ui` để build cho kiến trúc máy. File export được giữ ngoài Git.
