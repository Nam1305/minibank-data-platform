const q = (selector) => document.querySelector(selector);
const number = new Intl.NumberFormat("vi-VN");
const clock = new Intl.DateTimeFormat("vi-VN", { hour: "2-digit", minute: "2-digit", second: "2-digit" });
const dataCommand = "docker compose run --rm --build prepare-data";

const node = (stage, name, meta, description, kind, key, command = "") =>
  ({ stage, name, meta, description, kind, key, command });
const cardInput = node("Dữ liệu", "IBM Credit Card", "card_transactions.jsonl",
  "Chuẩn bị mẫu từ CSV. Nhãn fraud được tách khỏi giao dịch trước khi phát.", "dataset", "card_transactions", dataCommand);
const gateway = node("Replay", "Card gateway", "event time · checkpoint",
  "Đọc theo event time, ghi mọi lần cấp phép vào auth log và chỉ gửi giao dịch được duyệt vào Kafka.",
  "job", "card-gateway", "docker compose run --rm --build card-gateway");
const next = (name, meta, description) => node("Bước tiếp theo", name, meta, description, "planned");

const routes = {
  card: [
    cardInput, gateway,
    node("Vận chuyển", "Kafka", "card.transactions",
      "Topic nhận giao dịch đã duyệt. Key là customer_id:card_index.", "service", "kafka",
      "docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 --topic card.transactions --from-beginning --max-messages 3"),
    next("Bronze", "Spark Streaming", "Bước ingest sẽ append các event thô từ Kafka vào Delta."),
  ],
  auth: [
    cardInput, gateway,
    node("Vận chuyển", "Fluent Bit", "card.auth_logs",
      "Tail file auth.jsonl và đưa cả các lần cấp phép bị từ chối vào Kafka.", "service", "auth-log-shipper",
      "docker compose up -d auth-log-shipper"),
    next("Bronze", "Spark Streaming", "Auth log là nguồn dùng để phân tích cả giao dịch bị từ chối."),
  ],
  bank: [
    node("Dữ liệu", "IBM HI-Small", "transfers.jsonl", "Giao dịch chuyển tiền AML có khóa tài khoản theo ngân hàng và event time.",
      "dataset", "transfers", dataCommand),
    node("Replay", "Core banking", "khách · thẻ · AML", "Nạp khách và thẻ, rồi replay giao dịch và các tài khoản AML vào Postgres.",
      "job", "core-banking", "docker compose run --rm --build core-banking"),
    node("Vận chuyển", "Postgres", "logical WAL", "Bốn bảng nguồn đã sẵn sàng cho bước đọc CDC qua Debezium.",
      "service", "postgres", "docker compose exec postgres psql -U minibank -d minibank -c \"SELECT count(*) FROM public.transfers\""),
    next("Debezium", "CDC → Kafka", "Connector CDC là bước kế tiếp để gửi thay đổi từ Postgres đến Kafka."),
  ],
  fx: [
    node("Dữ liệu", "Frankfurter", "tỷ giá theo ngày", "Tỷ giá tham chiếu lịch sử, lấy lần đầu theo ngày và đồng tiền gốc.", "external"),
    node("Nguồn API", "FX rate API", "GET /rates", "Trả tỷ giá theo ngày yêu cầu và dùng cache cục bộ cho các lần đọc sau.",
      "service", "fx-rate-api", "docker compose up -d --wait --build fx-rate-api"),
    node("Vận chuyển", "HTTP", "fx-rate-api:8000", "Máy host gọi vào cổng 8001 mặc định. Bên trong Docker dùng tên service.",
      "service", "fx-rate-api", 'curl "http://localhost:8001/rates?date=2022-09-02&base=USD"'),
    next("Airflow", "DAG pull FX", "DAG sẽ gọi API tỷ giá theo lịch, rồi đẩy dữ liệu vào Bronze."),
  ],
  credit: [
    node("Dữ liệu", "IBM Users", "credit_scores.jsonl", "Mẫu FICO được lấy từ dữ liệu khách hàng IBM.",
      "dataset", "credit_scores", dataCommand),
    node("Nguồn API", "Credit bureau", "GET /scores", "Trả snapshot FICO có phân trang, rate limit và Retry-After.",
      "service", "credit-bureau-api", "docker compose up -d --wait --build credit-bureau-api"),
    node("Vận chuyển", "HTTP", "credit-bureau-api:8000", "Máy host gọi vào cổng 8002 mặc định. Bên trong Docker dùng tên service.",
      "service", "credit-bureau-api", 'curl "http://localhost:8002/scores?page=1&page_size=3"'),
    next("Airflow", "DAG pull FICO", "DAG sẽ đọc từng trang và nạp snapshot vào Bronze."),
  ],
  file: [
    cardInput,
    node("Nguồn file", "Settlement file", "CSV theo ngày", "Tạo file từ giao dịch đã duyệt trước chaos. Trailer chứa tổng số dòng để đối soát.",
      "job", "settlement-file", "docker compose run --rm --build settlement-file"),
    node("Vận chuyển", "SeaweedFS", "landing/settlement/", "Kho S3 của dev giữ file dưới cùng object key theo ngày.",
      "service", "seaweedfs", "docker compose up -d --wait seaweedfs"),
    next("Airflow", "File sensor", "Sensor sẽ kiểm tra file đến và đưa dữ liệu vào Bronze."),
  ],
};

const services = [
  ["postgres", "Postgres", "postgres:5432", "5432"],
  ["kafka", "Kafka", "kafka:19092", "9092"],
  ["auth-log-shipper", "Fluent Bit", "auth-log-shipper:2020", "—"],
  ["fx-rate-api", "FX rate API", "fx-rate-api:8000", "8001"],
  ["credit-bureau-api", "Credit bureau", "credit-bureau-api:8000", "8002"],
  ["seaweedfs", "SeaweedFS", "seaweedfs:8333", "8333"],
  ["airflow", "Airflow", "airflow:8080", "8080"],
];
const labels = {
  online: "Kết nối được", offline: "Chưa kết nối", unavailable: "Chưa kiểm tra",
  ready: "Có dữ liệu", missing: "Chưa có dữ liệu", planned: "Bước kế hoạch", external: "Nguồn ngoài",
  running: "Đang ghi nhận", done: "Đã chạy xong", failed: "Job gặp lỗi", stale: "Lần ghi cuối",
  waiting: "Đang chờ", checking: "Đang kiểm tra", idle: "Chưa có lượt chạy", demo: "Mô phỏng",
};

let status;
let route = "card";
let selected = 1;
let demo = false;
let demoStep = -1;
let demoDone = false;
let timer;
let noticeTimer;
let refreshing = false;

function setMode(isDemo) {
  clearTimeout(timer);
  demo = isDemo;
  demoStep = -1;
  demoDone = false;
  q("#demo-mode").setAttribute("aria-pressed", String(demo));
  q("#live-mode").setAttribute("aria-pressed", String(!demo));
  q("#play").hidden = !demo;
  q("#play").textContent = "▶ Chạy mô phỏng";
  renderMetrics();
  renderServices();
  renderSteps();
}

function renderMetrics() {
  const values = demo ? [3736, 2000, 8] : ["card_transactions", "transfers", "customers"]
    .map((key) => status?.datasets?.[key]?.rows);
  for (const [index, id] of ["cards-total", "aml-total", "customers-total"].entries()) {
    q("#" + id).textContent = Number.isFinite(values[index]) ? number.format(values[index]) : "—";
  }
  const up = Object.values(status?.services ?? {}).filter((check) => check.state === "online").length;
  q("#online-total").textContent = demo ? "—" : status ? up + "/" + services.length : "—";
  q("#last-check").textContent = demo ? "Số liệu minh họa" :
    status ? "Cập nhật " + clock.format(new Date(status.updated)) : "Chưa cập nhật";
  q("#network").textContent = demo ? "Chế độ mô phỏng" : status?.network === "compose" ? "Docker network" : "Máy local";
  q("#spark-check").textContent = status?.delta_smoke ? "Delta smoke test đã ghi bảng" : "Chưa thấy Delta smoke test";
}

function showPill(element, state, label = labels[state]) {
  element.className = "pill";
  element.dataset.state = state;
  element.textContent = label;
}

function renderServices() {
  q("#service-mode").textContent = demo ? "Mô phỏng" : "Kiểm tra trực tiếp";
  q("#service-rows").replaceChildren(...services.map(([id, name, internal, host]) => {
    const row = document.createElement("tr");
    for (const value of [name, internal, host]) {
      const td = document.createElement("td");
      td.textContent = value;
      row.append(td);
    }
    const cell = document.createElement("td");
    const pill = document.createElement("span");
    showPill(pill, demo ? "demo" : status?.services?.[id]?.state ?? "unavailable");
    cell.append(pill);
    row.append(cell);
    return row;
  }));
}

function renderSteps() {
  q("#steps").replaceChildren(...routes[route].map((item, index) => {
    const button = document.createElement("button");
    button.type = "button";
    button.className = "step";
    if (demo && index <= demoStep) button.classList.add(index === demoStep && !demoDone ? "running" : "completed");
    button.setAttribute("aria-pressed", String(index === selected));
    for (const [text, type] of [[item.stage, "stage"], [item.name, "title"], [item.meta, "meta"]]) {
      const line = document.createElement("span");
      line.className = "step-" + type;
      line.textContent = text;
      button.append(line);
    }
    button.addEventListener("click", () => {
      selected = index;
      for (const [i, step] of [...q("#steps").children].entries()) step.setAttribute("aria-pressed", String(i === index));
      renderDetail();
    });
    return button;
  }));
  renderDetail();
}

function renderDetail() {
  const item = routes[route][selected];
  let state = item.kind;
  let metric = "";
  let label;
  if (demo) {
    state = "demo";
    label = demoStep === -1 ? "Mô phỏng" : selected < demoStep || demoDone ? "Đã mô phỏng" :
      selected === demoStep ? "Đang mô phỏng" : "Chờ bước trước";
  } else if (item.kind === "dataset") {
    const data = status?.datasets?.[item.key];
    state = data ? "ready" : "missing";
    if (data) metric = number.format(data.rows) + " bản ghi trong mẫu";
  } else if (item.kind === "job") {
    const job = status?.jobs?.[item.key];
    state = job?.state ?? "idle";
    if (state === "running" && Date.now() - Date.parse(job.updated) > 30_000) state = "stale";
    if (job?.updated) {
      const parts = [
        ["rows", "bản ghi xử lý"], ["approved", "giao dịch đã gửi"], ["files", "file đã ghi"],
      ].filter(([key]) => Number.isFinite(job[key])).map(([key, meaning]) => number.format(job[key]) + " " + meaning);
      metric = [...parts, "Lần ghi gần nhất " + clock.format(new Date(job.updated))].join(" · ");
      if (job.error) metric += " · " + job.error;
    }
  } else if (item.kind === "service") {
    const check = status?.services?.[item.key];
    state = check?.state ?? "unavailable";
    if (Number.isFinite(check?.records)) metric = number.format(check.records) + " auth log đã chuyển";
  }
  showPill(q("#step-status"), state, label);
  q("#step-name").textContent = item.name;
  q("#step-description").textContent = item.description;
  q("#step-metrics").textContent = metric;
  q("#command-box").hidden = !item.command;
  q("#step-command").textContent = item.command;
}

function notify(text) {
  clearTimeout(noticeTimer);
  q("#notice").textContent = text;
  q("#notice").hidden = false;
  noticeTimer = setTimeout(() => { q("#notice").hidden = true; }, 2600);
}

async function copy(text) {
  try {
    await navigator.clipboard.writeText(text);
    notify("Đã sao chép lệnh.");
  } catch {
    notify("Không sao chép tự động được. Anh có thể chọn lệnh để sao chép.");
  }
}

async function refresh(announce = false) {
  if (refreshing) return;
  refreshing = true;
  q("#refresh").disabled = true;
  try {
    const response = await fetch("/api/status", { cache: "no-store", signal: AbortSignal.timeout(4000) });
    if (!response.ok) throw new Error("Status unavailable");
    status = await response.json();
    if (announce) notify("Đã cập nhật trạng thái.");
  } catch {
    if (announce) notify("Chưa đọc được trạng thái.");
    if (!demo) q("#last-check").textContent = "Mất kết nối tới dashboard";
    return;
  } finally {
    refreshing = false;
    q("#refresh").disabled = false;
  }
  renderMetrics();
  renderServices();
  renderDetail();
}

q("#routes").addEventListener("click", (event) => {
  const button = event.target.closest("[data-route]");
  if (!button || button.dataset.route === route) return;
  clearTimeout(timer);
  for (const choice of q("#routes").children) choice.setAttribute("aria-pressed", String(choice === button));
  route = button.dataset.route;
  selected = 1;
  demoStep = -1;
  demoDone = false;
  q("#play").textContent = "▶ Chạy mô phỏng";
  renderSteps();
});
q("#play").addEventListener("click", () => {
  if (demoStep >= 0 && !demoDone) {
    clearTimeout(timer);
    demoStep = -1;
    q("#play").textContent = "▶ Chạy mô phỏng";
    renderSteps();
    return;
  }
  demoStep = -1;
  demoDone = false;
  q("#play").textContent = "■ Dừng mô phỏng";
  const advance = () => {
    if (demoStep >= routes[route].length - 1) {
      demoDone = true;
      q("#play").textContent = "↻ Chạy lại";
      renderSteps();
      return;
    }
    demoStep += 1;
    selected = demoStep;
    renderSteps();
    timer = setTimeout(advance, 750);
  };
  advance();
});
q("#live-mode").addEventListener("click", () => setMode(false));
q("#demo-mode").addEventListener("click", () => setMode(true));
q("#refresh").addEventListener("click", () => refresh(true));
q("#copy-step").addEventListener("click", () => copy(q("#step-command").textContent));
for (const button of document.querySelectorAll("[data-copy]")) button.addEventListener("click", () => copy(button.dataset.copy));
for (const link of document.querySelectorAll("nav a")) link.addEventListener("click", () => {
  for (const item of document.querySelectorAll("nav a")) item.classList.toggle("active", item === link);
});

setMode(false);
refresh();
setInterval(() => { if (!demo && !document.hidden) refresh(); }, 5000);
