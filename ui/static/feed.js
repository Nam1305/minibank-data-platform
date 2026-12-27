// "Dữ liệu trực tiếp" view. Uses q, number, clock, notify and copy from app.js.
const streamNames = {
  "card.transactions": "Giao dịch thẻ",
  "card.auth_logs": "Auth log",
  "public.transfers": "Chuyển tiền",
  "core.changes": "Khách và thẻ",
  "landing/settlement": "Settlement",
  "fx-rate-api": "Tỷ giá FX",
  "credit-bureau-api": "Điểm FICO",
};
const flagNames = {
  duplicate: ["Trùng"], late: ["Đến trễ"], out_of_order: ["Sai thứ tự"], late_file: ["File muộn"],
  resend_file: ["Gửi lại"], invalid_amount: ["Sai số tiền", "bad"], drop: ["Bị mất, không gửi", "bad"],
  skip_file: ["Thiếu file", "bad"], http_error: ["API lỗi", "bad"],
  schema_change: ["Bắt đầu có cột mới", "info"], simulated: ["Thay đổi giả lập", "info"],
};
const changeNames = {
  card_opened: "mở thẻ", customer_moved: "đổi địa chỉ", credit_limit_changed: "đổi hạn mức", card_closed: "đóng thẻ",
};
const cardText = (r) => `Khách ${r.customer_id}, thẻ ${r.card_index} · ${r.amount} ${r.currency}`;
const apiText = (path) => (r) =>
  `GET ${path}?${new URLSearchParams(r.request)} · ${r.status}${r.items === undefined ? "" : ` · ${r.items} dòng`}`;
const summaries = {
  "card.transactions": (r) => [cardText(r), r.merchant_city].filter(Boolean).join(" · "),
  "card.auth_logs": (r) => `${cardText(r)} · ${r.approved ? "Duyệt" : `Từ chối: ${r.errors.join(", ")}`}`,
  "public.transfers": (r) =>
    `${r.from_bank}/${r.from_account} → ${r.to_bank}/${r.to_account} · ${r.amount_paid} ${r.payment_currency} · ${r.payment_format}`,
  "core.changes": (r) =>
    `Khách ${r.customer_id}${r.card_index === undefined ? "" : `, thẻ ${r.card_index}`} · ${changeNames[r.action] ?? r.action}`,
  "landing/settlement": (r) =>
    `${r.key}${r.transactions === undefined ? "" : ` · ${number.format(r.transactions)} giao dịch`}`,
  "fx-rate-api": apiText("/rates"),
  "credit-bureau-api": apiText("/scores"),
};

let feed;
let feedStream = "all";
let feedPaused = false;
let feedBusy = false;
let feedSelected;
const feedNodes = new Map();

function entryText(entry) {
  try {
    return summaries[entry.stream](entry.record);
  } catch {
    return JSON.stringify(entry.record);
  }
}

function makeRow(entry) {
  const row = document.createElement("tr");
  const cells = Array.from({ length: 5 }, () => row.appendChild(document.createElement("td")));
  cells[0].textContent = clock.format(new Date(entry.at));
  cells[1].textContent = streamNames[entry.stream] ?? entry.stream;
  const open = document.createElement("button");
  open.type = "button";
  open.className = "feed-open";
  open.textContent = entryText(entry);
  open.addEventListener("click", () => selectEntry(entry));
  cells[2].append(open);
  cells[3].textContent = entry.record.event_time?.slice(0, 16).replace("T", " ") ?? entry.record.event_date ?? "—";
  return row;
}

function updateRow(row, entry) {
  row.dataset.selected = String(entry.id === feedSelected);
  const flags = entry.flags.join();
  if (row.dataset.flags === flags) return;
  row.dataset.flags = flags;
  row.dataset.fault = String(entry.flags.some((flag) => flagNames[flag]?.[1] !== "info"));
  row.lastChild.replaceChildren(...entry.flags.map((flag) => {
    const [text, tone = "warn"] = flagNames[flag] ?? [flag];
    const label = document.createElement("span");
    label.className = "flag";
    label.dataset.tone = tone;
    label.textContent = text;
    return label;
  }));
}

function selectEntry(entry) {
  feedSelected = entry.id;
  q("#feed-detail-name").textContent = `${streamNames[entry.stream] ?? entry.stream} · bản ghi ${number.format(entry.number)}`;
  q("#feed-json").textContent = JSON.stringify(entry.record, null, 2);
  q("#feed-copy").hidden = false;
  renderFeed();
}

function renderStreams() {
  const streams = feed?.streams ?? {};
  const wanted = ["all", ...Object.keys(streamNames)];
  const box = q("#feed-streams");
  if (!box.children.length) {
    for (const name of wanted) {
      const button = document.createElement("button");
      button.type = "button";
      button.dataset.stream = name;
      box.append(button);
    }
  }
  for (const button of box.children) {
    const name = button.dataset.stream;
    const total = streams[name]?.total;
    button.textContent = name === "all" ? "Tất cả" : streamNames[name] + (total ? ` (${number.format(total)})` : "");
    button.setAttribute("aria-pressed", String(name === feedStream));
  }
}

function renderFeed() {
  renderStreams();
  const onlyFlagged = q("#feed-faults").checked;
  const all = Object.entries(feed?.streams ?? {}).flatMap(([stream, { entries }]) =>
    entries.map((entry) => ({ ...entry, stream, id: `${stream}/${entry.number}/${entry.at}` })));
  const entries = all
    .filter((entry) => (feedStream === "all" || entry.stream === feedStream) && (!onlyFlagged || entry.flags.length))
    .sort((a, b) => b.at.localeCompare(a.at) || b.number - a.number);
  const body = q("#feed-rows");
  // Rows already on screen stay in place, so focus and scroll survive each update.
  const visible = new Set(entries.map((entry) => entry.id));
  for (const [id, row] of feedNodes) {
    if (!visible.has(id)) {
      row.remove();
      feedNodes.delete(id);
    }
  }
  entries.forEach((entry, index) => {
    let row = feedNodes.get(entry.id);
    if (!row) feedNodes.set(entry.id, row = makeRow(entry));
    updateRow(row, entry);
    if (body.children[index] !== row) body.insertBefore(row, body.children[index] ?? null);
  });
  q("#feed-empty").hidden = entries.length > 0;
  q("#feed-empty").textContent = all.length
    ? "Không có bản ghi nào khớp bộ lọc trong 50 bản ghi gần nhất của mỗi luồng."
    : "Chưa có nguồn nào phát dữ liệu. Bật một nguồn ở mục Luồng dữ liệu, và đặt REPLAY_SPEED lớn hơn 0 để thấy bản ghi đến dần.";
  if (feed && all.length) {
    const latest = all.reduce((last, entry) => (entry.at > last ? entry.at : last), "");
    q("#feed-state").textContent = `${feedPaused ? "Đang tạm dừng. " : ""}Hiện ${number.format(entries.length)} bản ghi. Bản ghi mới nhất phát lúc ${clock.format(new Date(latest))}.`;
  } else {
    q("#feed-state").textContent = feedPaused ? "Đang tạm dừng." : "Đang chờ bản ghi đầu tiên.";
  }
}

async function refreshFeed() {
  if (feedBusy || feedPaused || q("#live").hidden || document.hidden) return;
  feedBusy = true;
  try {
    const response = await fetch("/api/feed", { cache: "no-store", signal: AbortSignal.timeout(4000) });
    if (!response.ok) throw new Error("Feed unavailable");
    const latest = await response.json();
    if (feedPaused) return;
    feed = latest;
    renderFeed();
  } catch {
    q("#feed-state").textContent = "Mất kết nối tới dashboard. Đang thử lại.";
  } finally {
    feedBusy = false;
  }
}

function showView() {
  const target = location.hash || "#overview";
  const live = target === "#live";
  for (const part of document.querySelectorAll("main > .intro, main > .metrics, main > .panel")) part.hidden = live;
  q("#live").hidden = !live;
  q("#refresh").hidden = live;
  q(".breadcrumb strong").textContent = live ? "Dữ liệu trực tiếp" : "Nguồn dữ liệu";
  for (const link of document.querySelectorAll("nav a")) link.classList.toggle("active", link.hash === target);
  if (live) {
    scrollTo(0, 0);
    refreshFeed();
  } else {
    q(target)?.scrollIntoView();
  }
}

q("#feed-streams").addEventListener("click", (event) => {
  const button = event.target.closest("[data-stream]");
  if (!button) return;
  feedStream = button.dataset.stream;
  renderFeed();
});
q("#feed-faults").addEventListener("change", renderFeed);
q("#feed-pause").addEventListener("click", () => {
  feedPaused = !feedPaused;
  q("#feed-pause").textContent = feedPaused ? "Tiếp tục" : "Tạm dừng";
  q("#feed-pause").setAttribute("aria-pressed", String(feedPaused));
  renderFeed();
  refreshFeed();
});
q("#feed-copy").addEventListener("click", () => copy(q("#feed-json").textContent, "Đã sao chép bản ghi."));
addEventListener("hashchange", showView);

renderFeed();
showView();
setInterval(refreshFeed, 1000);
