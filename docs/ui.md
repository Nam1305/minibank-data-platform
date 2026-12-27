# UI theo dõi nguồn MiniBank

Chạy từ gốc repo khi Docker Engine đã sẵn sàng.

```bash
docker compose up -d --build ui
```

Mở [localhost:8090](http://localhost:8090). Đổi cổng host bằng `MINIBANK_UI_PORT` trong `.env`. Chỉ bật thêm nhóm nguồn cần dùng theo [hướng dẫn replay](sources/README.md). Xem đường đi và cổng trong [sơ đồ Docker network](docker-network.md).

- **Trực tiếp** đọc số lượng dòng từ `data/prepared/manifest.json`, kiểm tra kết nối dịch vụ và hiển thị tiến độ gần nhất của core banking, card gateway và settlement. Kết nối Kafka hoặc Postgres chỉ cho biết cổng đang mở. Số replay là số đã xử lý trong lượt ghi nhận gần nhất.
- **Dữ liệu trực tiếp** là tab riêng, hiện 50 bản ghi mới nhất mỗi nguồn vừa phát cho từng luồng. Xem phần bên dưới.
- **Mô phỏng** chạy qua từng bước của luồng đã chọn. Nút này minh họa đường dữ liệu trên giao diện. Dùng các lệnh có thể sao chép ở từng bước để thực sự chạy job.
- **Docker images** hiển thị tên image và lệnh build. UI phục vụ qua loopback và chỉ đọc: manifest, số liệu tổng hợp, trạng thái mạng và các bản ghi nguồn vừa phát. File CSV gốc, nhãn và mật khẩu không xuất qua UI.

### Dữ liệu trực tiếp

Mở [localhost:8090/#live](http://localhost:8090/#live) rồi bật nguồn với `REPLAY_SPEED` lớn hơn 0. Ở tốc độ `0`, nguồn phát hết ngay nên chỉ còn thấy các bản ghi cuối. Ví dụ trong PowerShell:

```powershell
docker compose run --rm -e REPLAY_SPEED=10000 -e CHAOS_LEVEL=2 card-gateway
```

Lọc theo luồng, chỉ xem bản ghi có dấu hiệu, hoặc tạm dừng để đọc. Bấm vào một bản ghi để xem JSON. Các dấu hiệu gồm trùng, đến trễ, sai thứ tự, sai số tiền, bị mất, cột mới, thay đổi giả lập, lỗi API và lỗi file settlement.

- Danh sách cho biết nguồn đã phát gì, không đọc lại từ Kafka, Postgres hay S3. Để kiểm tra phía nhận, dùng lệnh trong [từng trang nguồn](sources/README.md).
- Dòng "Bị mất, không gửi" là giao dịch nguồn cố ý bỏ, nên không có trong `card.transactions`.
- Settlement chỉ hiện tên file và số giao dịch. Hai API hiện mỗi lần gọi cùng ba dòng đầu của kết quả.
- Số trong ngoặc là tổng của lượt chạy hiện tại. Bản ghi của lượt trước còn hiện cho tới khi nguồn đó phát lại.

Mỗi nguồn ghi `<tên nguồn>.recent.json` vào volume `source-status`. Dấu hiệu lỗi chỉ để xem trên dashboard, pipeline không được dùng.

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
