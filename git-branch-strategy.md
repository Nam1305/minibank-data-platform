# Chiến lược Git và branch

Quy ước làm việc với Git cho 2 thành viên của MiniBank Data Platform. Phân công ai làm gì nằm ở [PLAN.md, mục 2](PLAN.md#2-vai-trò-và-phân-công).

Người chưa quen Git đọc mục 1, 3 và 11 là đủ để bắt đầu ngày 1. Các mục còn lại đọc khi cần.

---

## 1. Tóm tắt

- Dùng mô hình **GitHub Flow**. Chỉ có một nhánh lâu dài là `main`. Mỗi task làm trên một nhánh ngắn hạn tách từ `main`, rồi gộp lại qua Pull Request (PR).
- **`main` luôn chạy được**: `docker compose up` lên đủ service, các job không crash.
- **Không ai push thẳng vào `main`**. Mọi PR phải được người còn lại approve.
- Gộp PR bằng **Squash and merge**: cả PR thành đúng 1 commit trên `main`, tên commit là tên PR.
- **Mỗi nhánh sống tối đa 1 ngày**. Task lớn hơn thì cắt nhỏ.

### Vì sao không dùng Git Flow

Git Flow có thêm `develop`, `release/*`, `hotfix/*`, phục vụ phần mềm phát hành nhiều phiên bản song song. Dự án này có 2 người, 1 tuần và 1 bản demo, nên các nhánh đó chỉ làm tăng việc merge qua lại. Nhánh ngắn và PR nhỏ thì review được trong khoảng 15 phút, và mỗi ngày hai người được đọc code của nhau vài lần. Đây cũng là kênh học chính của dự án.

---

## 2. Hình dung

```
             PR #1 (squash)          PR #3 (squash)
main   ──●──────────────●──────●──────────────●──────── tag: day-1
          \            ↗        \            ↗
           ●──●──●──●            ●──●──●──●
           feat/infra-docker-compose   feat/spark-delta-minio
          \                ↗
           ●──●──●──●──●──●
           docs/contracts-v1   (PR #2, merge origin/main vào giữa chừng)
```

- Mỗi nhánh tách ra từ `main` mới nhất.
- Trong lúc làm, nếu `main` có thay đổi mới thì merge `origin/main` vào nhánh của mình.
- Khi xong, squash về `main`. Mọi commit lẻ trong nhánh gom thành 1.

---

## 3. Vòng đời một task

```bash
# 1. Lấy main mới nhất
git switch main
git pull

# 2. Tạo nhánh cho task
git switch -c feat/spark-silver-cards

# 3. Làm việc, commit nhỏ và thường xuyên
git status                                  # luôn xem trước khi add
git add spark/batch/silver_cards.py         # add từng file, hạn chế "git add ."
git commit -m "feat(spark): merge CDC cards into silver.cards"

# 4. Đẩy nhánh lên và mở PR
git push -u origin feat/spark-silver-cards
# Git in ra một link. Mở link đó để tạo PR, điền template.

# 5. Nếu trong lúc làm main đã có commit mới
git fetch origin
git merge origin/main                       # có conflict thì xem mục 8
git push

# 6. Sau khi được approve: bấm "Squash and merge" trên GitHub, rồi dọn máy mình
git switch main
git pull
git branch -D feat/spark-silver-cards       # -D vì squash xong Git không nhận ra nhánh đã gộp
git fetch --prune                           # xoá tham chiếu tới nhánh đã xoá trên GitHub
```

**Dùng `merge origin/main`, không dùng rebase.** Merge không viết lại lịch sử nên không bao giờ phải force push. Vì cuối cùng PR được squash, các merge commit trong nhánh cũng không xuất hiện trên `main`. Ai đã quen rebase thì vẫn được rebase nhánh của riêng mình, nhưng chỉ push bằng `git push --force-with-lease`, và tuyệt đối không làm vậy với `main`.

---

## 4. Đặt tên nhánh

Định dạng là `<loại>/<phạm-vi>-<mô-tả-ngắn>`, viết thường, nối bằng gạch ngang, tiếng Anh không dấu.

| Loại | Dùng khi |
|---|---|
| `feat` | Thêm chức năng: service, job, DAG, bảng, rule |
| `fix` | Sửa lỗi |
| `chore` | Hạ tầng, cấu hình, thư viện: docker-compose, `.env.example`, script |
| `docs` | Tài liệu, data contract, incident, retro |
| `refactor` | Đổi cấu trúc code, không đổi kết quả |
| `test` | Thêm test hoặc dữ liệu mẫu cho test |
| `spike` | Thử nghiệm để tìm hiểu. **Không merge** (xem dưới) |

**Phạm vi** lấy theo thư mục trong repo: `services`, `ingestion`, `spark`, `airflow`, `contracts`, `quality`, `dashboards`, `infra` (docker-compose, `.env.example`, `scripts/`), `docs`.

Ví dụ:

| Nhánh | Task trong PLAN |
|---|---|
| `chore/infra-docker-compose` | Ngày 1: docker-compose chạy Postgres, Kafka, MinIO, Spark, Airflow |
| `docs/contracts-v1` | Ngày 1: data contract theo schema thật |
| `feat/services-replay-framework` | Ngày 1: khung phát lại chung |
| `feat/airflow-fx-pull-dag` | Ngày 2: DAG pull tỷ giá → Bronze |
| `feat/spark-silver-customers-scd2` | Ngày 3: Silver `customers` SCD2 |
| `feat/spark-rule-velocity` | Ngày 4: rule velocity |
| `fix/spark-stream-checkpoint-path` | Sửa lỗi hai stream dùng chung checkpoint |
| `spike/graphframes-cycle` | Thử GraphFrames trước khi viết rule 7 |

**Nhánh `spike/`** dùng để thử: một thư viện mới, một cấu hình Kafka, một cách viết job. Nhánh này được push lên để người kia xem, nhưng không bao giờ merge. Thử xong thì ghi kết luận vào `docs/`, rồi viết lại phần cần giữ trên một nhánh `feat/` mới, gọn gàng.

---

## 5. Commit message

Theo [Conventional Commits](https://www.conventionalcommits.org/), viết tiếng Anh, câu mệnh lệnh, không quá 72 ký tự:

```
<loại>(<phạm vi>): <mô tả>

feat(services): replay card transactions in event-time order
fix(airflow): retry fx pull with exponential backoff
chore(infra): pin MinIO image and add healthcheck
docs(contracts): add schema for card.auth_logs
```

- Mỗi commit một ý. "Sửa 3 thứ không liên quan" thì tách thành 3 commit.
- Commit trong nhánh có thể viết thoải mái, vì chúng sẽ được squash.
- **Tên PR thì phải đúng định dạng này**, vì nó trở thành commit trên `main`.

---

## 6. Pull Request

### Tác giả

- Mở PR sớm ở dạng **Draft** nếu muốn người kia góp ý hướng làm trước khi viết xong.
- Giữ PR nhỏ: khoảng **400 dòng thay đổi trở xuống**, không tính file sinh tự động. Lớn hơn thì tách.
- Điền template ([.github/pull_request_template.md](.github/pull_request_template.md)), nhất là phần **Cách kiểm tra** và **Học được / chưa hiểu**.
- Dùng AI để viết code thì được, nhưng tác giả phải giải thích được từng dòng. Khi review, "AI viết" không phải câu trả lời.
- Sau khi được approve và mọi comment đã resolve, **tác giả tự bấm merge** rồi xoá nhánh.

### Người review

- Review trong vòng **nửa ngày**: PR mở buổi sáng thì review xong trước khi hết chiều.
- **Giải thích lại trước khi approve**: viết 2–3 câu trong phần comment, nói PR này làm gì và tại sao làm vậy. Không viết được nghĩa là chưa hiểu, nên hỏi tiếp thay vì approve.
- Gắn nhãn đầu comment để tác giả biết mức độ:
  - `blocking:` phải sửa mới merge được
  - `question:` cần giải thích, chưa chắc là lỗi
  - `nit:` góp ý nhỏ, sửa hay không tuỳ tác giả
  - `learn:` chia sẻ kiến thức, không cần sửa gì

### Checklist review cho code dữ liệu

Ngoài "code đọc được, chạy được", người review kiểm tra thêm những điểm riêng của Data Engineering:

- [ ] **Idempotent**: chạy lại job hai lần với cùng input thì kết quả không đổi, không nhân đôi dữ liệu
- [ ] **Schema** khớp `contracts/`. Nếu đổi schema thì `contracts/` đã được sửa trong cùng PR hoặc ở PR trước đó
- [ ] **Streaming**: mỗi stream một checkpoint riêng, có watermark khi dùng state, dedup theo `event_id`
- [ ] **Dữ liệu lỗi** được đưa vào `quarantine` kèm lý do, không làm chết job
- [ ] **Không đọc `ground_truth/`**, trừ job chấm điểm rule
- [ ] **Không hard-code** host, mật khẩu, đường dẫn. Biến mới đã có trong `.env.example`
- [ ] **Không commit** `data/`, `ground_truth/`, `.env`, `kaggle.json`, thư mục checkpoint, bảng Delta chạy thử ở máy, output của notebook

---

## 7. File dùng chung và người chịu trách nhiệm

Người chịu trách nhiệm là người nắm file đó rõ nhất và được hỏi đầu tiên. Người kia vẫn được sửa, miễn là qua PR như mọi thay đổi khác.

| Đường dẫn | Người chịu trách nhiệm | Quy tắc |
|---|---|---|
| `docker-compose.yml`, `ingestion/`, `services/`, `spark/streaming/` | A | |
| `spark/common/`, `spark/batch/`, `airflow/dags/`, `quality/` | B | |
| `contracts/` | B dẫn, cả hai duyệt | Đổi contract thì làm **PR riêng, merge trước** code dùng contract mới, và báo người kia |
| `.env.example` | Cả hai | Chỉ thêm dòng, không đổi tên hay xoá biến người kia đang dùng |
| `PLAN.md`, `README.md`, `docs/` | Cả hai | |

Hai file dễ xung đột nhất là `docker-compose.yml` và `.env.example`, vì cả hai người đều cần thêm vào. Khi phải sửa chúng, hãy làm một PR nhỏ chỉ gồm thay đổi đó, merge sớm và nhắn người kia `git pull`.

---

## 8. Xử lý sự cố

### Conflict khi merge `origin/main`

1. Git báo `CONFLICT` kèm tên file. Mở file trong VS Code, chỗ xung đột nằm giữa `<<<<<<<` và `>>>>>>>`.
2. Chọn *Accept Current*, *Accept Incoming* hoặc *Accept Both*, hoặc tự sửa tay cho đúng. Nếu file thuộc phần người kia phụ trách thì gọi họ cùng xem.
3. Chạy lại phần bị ảnh hưởng để chắc là vẫn chạy được.
4. `git add <file>`, rồi `git commit` (Git đã soạn sẵn message), rồi `git push`.

Muốn huỷ giữa chừng để làm lại từ đầu thì dùng `git merge --abort`.

### `main` bị hỏng sau khi merge

Không sửa trực tiếp trên `main`. Mở PR vừa gây lỗi trên GitHub, bấm **Revert** để tạo PR hoàn tác, rồi merge PR đó ngay. Sau đó sửa lỗi trên một nhánh `fix/...` như bình thường.

### Lỡ commit vào `main` ở máy mình (chưa push)

```bash
git switch -c feat/ten-task        # nhánh mới giữ nguyên các commit vừa làm
git switch main
git reset --hard origin/main       # đưa main ở máy về giống GitHub
```

Lệnh `reset --hard` xoá các thay đổi chưa commit, nên chạy `git status` trước để chắc mọi thứ đã nằm trong nhánh mới.

### Lỡ commit secret (`kaggle.json`, mật khẩu, token)

- **Chưa push**: `git reset --soft HEAD~1`, bỏ file ra khỏi stage, thêm nó vào `.gitignore`, rồi commit lại.
- **Đã push**: coi như secret đã lộ, vì repo đang public. **Thu hồi ngay**, ví dụ tạo lại API token trên Kaggle, rồi mới tính tới chuyện xoá khỏi lịch sử. Báo người kia trước khi làm bất cứ thao tác nào viết lại lịch sử.

---

## 9. Mốc cuối ngày (tag)

Cuối mỗi ngày, nếu `main` chạy được, gắn tag cho ngày đó. Ngày 7 gắn `v1.0`.

```bash
git switch main && git pull
git tag -a day-1 -m "Day 1: stack up, contracts v1, replay framework"
git push origin day-1
```

Tag giúp quay lại xem dự án ở từng mốc, và rất có ích khi viết retro:

```bash
git switch --detach day-3           # xem toàn bộ repo như cuối ngày 3
git switch main                     # quay về
git diff day-2 day-3 --stat         # ngày 3 đã thay đổi những file nào
git log day-2..day-3 --oneline      # các PR đã merge trong ngày 3
```

---

## 10. Thiết lập GitHub (chủ repo làm một lần)

1. **Settings → Collaborators**: mời người kia với quyền *Write*.
2. **Settings → General → Pull Requests**:
   - Chỉ bật **Allow squash merging**, chọn *Default to pull request title*. Tắt merge commit và rebase merging.
   - Bật **Always suggest updating pull request branches**.
   - Bật **Automatically delete head branches**.
3. **Settings → Rules → Rulesets → New branch ruleset**, đặt *Enforcement status: Active*, *Target branches: Include default branch*, để trống *Bypass list* để cả chủ repo cũng phải qua PR. Bật:
   - **Restrict deletions**
   - **Require a pull request before merging**, *Required approvals: 1*, kèm *Require conversation resolution before merging*
   - **Block force pushes**

   Nếu giao diện chưa có Rulesets thì dùng **Settings → Branches → Add branch protection rule** cho `main`, với các tuỳ chọn tương tự.

---

## 11. Lệnh hay dùng

| Lệnh | Làm gì |
|---|---|
| `git status` | Xem đang ở nhánh nào, file nào đã đổi, file nào đã add |
| `git switch main` / `git switch -c <nhánh>` | Chuyển nhánh / tạo nhánh mới và chuyển sang |
| `git switch -` | Quay về nhánh vừa ở trước đó |
| `git pull` | Kéo thay đổi mới của nhánh hiện tại từ GitHub |
| `git add <file>` | Đưa file vào lần commit sắp tới |
| `git restore <file>` | Bỏ thay đổi chưa add của một file (không lấy lại được) |
| `git restore --staged <file>` | Bỏ file ra khỏi stage, giữ nguyên nội dung |
| `git diff` / `git diff --staged` | Xem thay đổi chưa add / đã add |
| `git commit -m "..."` | Tạo commit |
| `git push` | Đẩy commit lên GitHub |
| `git fetch origin && git merge origin/main` | Cập nhật nhánh của mình với `main` mới nhất |
| `git stash` / `git stash pop` | Cất tạm thay đổi dở dang / lấy lại |
| `git log --oneline --graph -20` | Xem lịch sử dạng cây |

### Line ending trên Windows

Repo có file [.gitattributes](.gitattributes) ép mọi file text về line ending kiểu Unix (LF). Không có nó, Git trên Windows có thể đổi file `.sh` sang CRLF, và script chạy trong container Linux sẽ báo lỗi kiểu `/bin/bash^M: bad interpreter`. Không xoá file này.
