// AgriStream web dashboard.
// Live part: /api/stream (Server-Sent Events) pushes every new Kafka message; nothing is polled.
// Analytics part: Gold, alerts and pipeline figures come from the lakehouse over REST and are
// re-read only when Spark has committed a new Delta version.

const $ = (id) => document.getElementById(id);
const TZ = "Asia/Ho_Chi_Minh";
const SPARK_POINTS = 40;
const FEED_ROWS = 30;
const COLORS = ["#207653", "#1d5d99", "#b85c00", "#7a3fa0", "#a12b5e", "#3c7d8c", "#6b6b00"];

const TOPIC = { "soil-readings": ["Đất", "soil"], "weather-readings": ["Thời tiết", "weather"], "farm-activities": ["Hoạt động", "activity"] };
const ACTIVITY = {
  irrigation: "Tưới nước", soil_test: "Kiểm tra đất", pest_scouting: "Thăm đồng, sâu bệnh", weeding: "Làm cỏ",
  top_dressing: "Bón thúc", basal_fertilizing: "Bón lót", fertilizing: "Bón phân", fertilization: "Bón phân",
  sowing: "Gieo hạt", thinning: "Tỉa cây", land_prep: "Làm đất", harvest: "Thu hoạch",
};
const ALERT = { drought_at_flowering: "Khô hạn khi ra hoa / tạo quả", waterlogging: "Ngập úng" };
const SEVERITY = { critical: ["Nghiêm trọng", "risk"], warning: ["Cảnh báo", "watch"] };
const HOPS = [
  ["sent_to_iot", "Generator → IoT Core"], ["iot_to_kafka", "IoT Core → Kafka (MSK)"],
  ["kafka_to_bronze", "Kafka → Bronze (S1)"], ["sent_to_bronze", "Tổng: gửi → Bronze"],
];

const S = {
  farms: [], settings: {}, farm: null, blocks: {}, live: {}, weather: null, spark: {}, feed: [],
  latencies: [], arrivals: [], status: null, offset: 0, lastFarmMessage: null, es: null, esDown: false,
  goldVersion: null, health: null, view: "farm", regionDay: null,
};

// ---------------------------------------------------------------- formatting

const nf = (digits) => new Intl.NumberFormat("vi-VN", { minimumFractionDigits: digits, maximumFractionDigits: digits });
function num(value, digits = 1, unit = "") {
  if (value === null || value === undefined || Number.isNaN(value)) return "—";
  return `${nf(digits).format(value)}${unit ? ` ${unit}` : ""}`;
}
function signed(current, previous, digits = 1, unit = "") {
  if (current == null || previous == null) return "";
  const change = Number((current - previous).toFixed(digits));
  if (change === 0) return `±${num(0, digits, unit)} so với lần trước`;
  return `${change > 0 ? "▲ +" : "▼ −"}${num(Math.abs(change), digits, unit)} so với lần trước`;
}
const dtf = new Intl.DateTimeFormat("vi-VN", { timeZone: TZ, day: "2-digit", month: "2-digit", hour: "2-digit", minute: "2-digit" });
const tf = new Intl.DateTimeFormat("vi-VN", { timeZone: TZ, hour: "2-digit", minute: "2-digit", second: "2-digit" });
const hf = new Intl.DateTimeFormat("en-GB", { timeZone: TZ, day: "2-digit", month: "2-digit", hour: "2-digit", hourCycle: "h23" });
function hourLabel(epoch) {
  const part = Object.fromEntries(hf.formatToParts(new Date(epoch * 1000)).map((p) => [p.type, p.value]));
  return `${part.day}/${part.month} ${part.hour}h`;
}
const when = (epoch) => (epoch ? dtf.format(new Date(epoch * 1000)) : "—");
const clockTime = (epoch) => (epoch ? tf.format(new Date(epoch * 1000)) : "—");
const now = () => Date.now() / 1000 + S.offset;
function ago(epoch) {
  if (!epoch) return "—";
  const seconds = Math.max(0, now() - epoch);
  if (seconds < 90) return `${Math.round(seconds)} giây trước`;
  if (seconds < 5400) return `${Math.round(seconds / 60)} phút trước`;
  if (seconds < 172800) return `${Math.round(seconds / 3600)} giờ trước`;
  return when(epoch);
}
const esc = (text) => String(text ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const stat = (label, value, small = "") => `<div><dt>${esc(label)}</dt><dd>${value}${small ? ` <small>${esc(small)}</small>` : ""}</dd></div>`;
function quantile(values, q) {
  if (!values.length) return null;
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.round(q * (sorted.length - 1)))];
}

async function api(path) {
  const response = await fetch(`/api/${path}`);
  const body = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(body.error || `HTTP ${response.status}`);
  return body;
}
function showError(message) {
  $("error").hidden = !message;
  $("error").textContent = message || "";
}

// ---------------------------------------------------------------- live: state updates

function applySnapshot(live) {
  S.live = {};
  S.spark = {};
  for (const block of live.blocks) {
    if (!block.latest) continue;
    S.live[block.block_id] = { latest: block.latest, previous: block.previous };
    S.spark[block.block_id] = [block.previous, block.latest]
      .filter(Boolean).map((e) => e.values.soil_moisture_pct).filter((v) => v != null);
  }
  S.weather = live.weather;
  S.feed = live.recent.slice(0, FEED_ROWS);
  S.latencies = live.recent.map((e) => e.latency_s).filter((v) => v != null);
  S.arrivals = live.recent.map((e) => e.received_at).filter((t) => t >= now() - 60);
  S.lastFarmMessage = live.last_message_at;
  if (live.status) onStatus(live.status);
  if (live.storage_error) showError(live.storage_error);
}

function onReading(event) {
  if (S.status && S.status.counters) {
    S.status.counters.received = (S.status.counters.received || 0) + 1;
    if (event.valid === false) S.status.counters.flagged = (S.status.counters.flagged || 0) + 1;
  }
  if (event.farm_id !== S.farm) return;
  S.lastFarmMessage = event.received_at;
  S.arrivals.push(event.received_at);
  if (event.latency_s != null) S.latencies = [...S.latencies.slice(-199), event.latency_s];
  if (event.topic === "soil-readings" && event.block_id) {
    const current = S.live[event.block_id];
    if (!current || (event.event_time ?? 0) >= (current.latest.event_time ?? 0)) {
      S.live[event.block_id] = { latest: event, previous: current ? current.latest : null };
      const values = S.spark[event.block_id] || [];
      if (event.values.soil_moisture_pct != null) values.push(event.values.soil_moisture_pct);
      S.spark[event.block_id] = values.slice(-SPARK_POINTS);
      renderBlocks(event.block_id);
    }
  } else if (event.topic === "weather-readings") {
    const current = S.weather;
    if (!current || (event.event_time ?? 0) >= (current.latest.event_time ?? 0)) {
      S.weather = { latest: event, previous: current ? current.latest : null };
      renderWeather(true);
    }
  }
  S.feed = [event, ...S.feed].slice(0, FEED_ROWS);
  renderFeed(true);
  renderLiveStats();
  renderEmptyState();
  renderBadge();
}

function onStatus(status) {
  S.status = status;
  if (status.server_time) S.offset = status.server_time - Date.now() / 1000;
  renderBadge();
}

function connectStream() {
  if (S.es) S.es.close();
  const es = new EventSource(`/api/stream?farm_id=${encodeURIComponent(S.farm)}`);
  es.addEventListener("reading", (e) => onReading(JSON.parse(e.data)));
  es.addEventListener("status", (e) => onStatus(JSON.parse(e.data)));
  es.onopen = () => { S.esDown = false; renderBadge(); };
  es.onerror = () => { S.esDown = true; renderBadge(); }; // the browser reconnects by itself
  S.es = es;
}

// ---------------------------------------------------------------- live: rendering

function isCurrent(event) {
  return event && event.received_at && event.received_at >= now() - (S.settings.live_window_seconds || 1800);
}

function renderBadge() {
  const badge = $("live-badge");
  if (S.view === "region") {
    badge.className = "badge idle";
    $("live-text").textContent = "Số liệu tổng hợp theo ngày · trang công khai không có luồng trực tiếp";
    return;
  }
  const status = S.status || {};
  const idle = S.settings.idle_seconds || 120;
  const receiving = S.lastFarmMessage && now() - S.lastFarmMessage <= idle;
  let kind = "idle";
  let text;
  if (S.esDown) {
    kind = "down"; text = "Mất kết nối tới backend, đang thử lại…";
  } else if (status.state === "error") {
    kind = "down"; text = `Không đọc được Kafka: ${status.detail}`;
  } else if (status.state === "disabled") {
    text = "Luồng Kafka đang tắt trên backend";
  } else if (receiving) {
    kind = "live"; text = `Đang nhận dữ liệu trực tiếp · bản tin cuối ${ago(S.lastFarmMessage)}`;
  } else if (status.state === "connected") {
    text = `Đã kết nối luồng, chưa có dữ liệu mới${S.lastFarmMessage ? ` · lần cuối ${ago(S.lastFarmMessage)}` : ""}`;
  } else {
    text = status.detail || "Đang kết nối luồng…";
  }
  badge.className = `badge ${kind}`;
  $("live-text").textContent = text;
}

function renderLiveStats() {
  S.arrivals = S.arrivals.filter((t) => t >= now() - 60);
  const counters = (S.status && S.status.counters) || {};
  $("live-stats").innerHTML = [
    stat("Bản tin 60 giây qua", String(S.arrivals.length), "của trang trại"),
    stat("Độ trễ gửi → dashboard", S.latencies.length
      ? `${num(quantile(S.latencies, 0.5), 2)} / ${num(quantile(S.latencies, 0.95), 2)}` : "—", "giây, p50 / p95"),
    stat("Bản tin gần nhất", ago(S.lastFarmMessage)),
    stat("Backend đã nhận (mọi farm)", num(counters.received ?? 0, 0), `trùng ${num(counters.duplicates ?? 0, 0)} · gắn cờ ${num(counters.flagged ?? 0, 0)}`),
  ].join("");
}

function renderEmptyState() {
  const anyBlock = Object.values(S.live).some((pair) => isCurrent(pair.latest));
  const anyWeather = S.weather && isCurrent(S.weather.latest);
  const empty = !anyBlock && !anyWeather;
  $("live-empty").hidden = !empty;
  $("live-body").hidden = empty;
  const minutes = Math.round((S.settings.live_window_seconds || 1800) / 60);
  $("live-empty-text").textContent = `Pipeline chưa gửi dữ liệu nào của trang trại này trong ${minutes} phút qua. `
    + "Khi Generator gửi qua MQTT → IoT Core → MSK, số đo sẽ hiện ở đây ngay lập tức, không cần tải lại trang.";
}

function renderWeather(flash = false) {
  const farm = S.farms.find((f) => f.farm_id === S.farm);
  $("weather-station").textContent = farm ? `· ${farm.station_id}` : "";
  const pair = S.weather && isCurrent(S.weather.latest) ? S.weather : null;
  const items = [
    ["Nhiệt độ không khí", "air_temp_c", 1, "°C"], ["Độ ẩm không khí", "air_rh_pct", 0, "%"],
    ["Mưa (lần đo này)", "rain_mm", 1, "mm"], ["Gió", "wind_speed_ms", 1, "m/s"], ["Bức xạ mặt trời", "solar_rad_wm2", 0, "W/m²"],
  ];
  $("weather").innerHTML = items.map(([label, key, digits, unit]) => {
    const value = pair ? pair.latest.values[key] : null;
    const previous = pair && pair.previous ? pair.previous.values[key] : null;
    return `<div class="tile${flash ? " flash" : ""}"><div class="label">${label}</div>`
      + `<div class="value">${num(value, digits, unit)}</div><div class="delta">${signed(value, previous, digits, unit)}</div></div>`;
  }).join("");
  $("weather-caption").textContent = pair
    ? `Đo lúc ${when(pair.latest.event_time)} (event time) · nhận ${ago(pair.latest.received_at)} · nguồn: ${pair.latest.source === "silver" ? "Silver" : "luồng Kafka"}`
    : "Chưa có số đo thời tiết trong cửa sổ trực tiếp.";
}

function gaugeStyle(block) {
  const lo = Math.max(0, block.wilting_point_pct - 10);
  const hi = block.waterlogging_threshold + 10;
  const pct = (v) => `${((v - lo) / (hi - lo)) * 100}%`;
  return { lo, hi, pct, css: `--wp:${pct(block.wilting_point_pct)};--dt:${pct(block.drought_threshold)};--wl:${pct(block.waterlogging_threshold)}` };
}

function blockCard(block, pair, flash) {
  const latest = pair.latest;
  const v = latest.values;
  const prev = pair.previous ? pair.previous.values : {};
  const g = gaugeStyle(block);
  const moisture = v.soil_moisture_pct;
  const marker = moisture == null ? "" : `<i style="left:${g.pct(Math.min(g.hi, Math.max(g.lo, moisture)))}"></i>`;
  const stage = latest.crop_stage ? `${latest.crop_stage} · ngày ${latest.days_after_sowing} sau gieo` : "";
  const flags = latest.flags && latest.flags.length ? ` <span class="tag flag">${esc(latest.flags.join("; "))}</span>` : "";
  return `<article class="card${flash ? " flash" : ""}" data-block="${esc(block.block_id)}">
    <div class="card-head">
      <div><div class="card-title">${esc(block.name)} (${esc(block.short)})</div>
      <div class="card-sub">${esc(block.variety_name)} · ${num(block.area_ha, 1, "ha")} · ${esc(stage)}</div></div>
      <span class="pill ${esc(latest.state || "nodata")}">${esc(latest.state_label || "—")}</span>
    </div>
    <div class="big"><span class="value">${num(moisture, 1, "%")}</span><span class="delta">độ ẩm đất · ${signed(moisture, prev.soil_moisture_pct, 1, "%")}</span></div>
    <div class="gauge" style="${g.css}">${marker}</div>
    <div class="gauge-labels"><span>héo ${num(block.wilting_point_pct, 0)}</span><span>hạn ${num(block.drought_threshold, 0)}</span><span>đồng ruộng ${num(block.field_capacity_pct, 0)}</span><span>úng ${num(block.waterlogging_threshold, 0)}</span></div>
    <canvas class="spark" data-spark="${esc(block.block_id)}" aria-label="Độ ẩm các lần đo gần nhất"></canvas>
    <div class="minis">
      <div><span>Nhiệt độ đất</span><b>${num(v.soil_temp_c, 1, "°C")}</b></div>
      <div><span>EC</span><b>${num(v.soil_ec_ds_m, 2)}</b></div>
      <div><span>Pin</span><b>${num(v.battery_v, 2, "V")}</b></div>
      <div><span>RSSI</span><b>${num(v.rssi_dbm, 0)}</b></div>
    </div>
    <div class="card-foot">Đo lúc ${when(latest.event_time)} · nhận ${ago(latest.received_at)} · ${latest.source === "silver" ? "từ Silver" : "từ luồng Kafka"}${flags}</div>
  </article>`;
}

function renderBlocks(flashBlock = null) {
  const farm = S.farms.find((f) => f.farm_id === S.farm);
  if (!farm) return;
  const shown = [];
  const missing = [];
  for (const block of farm.blocks) {
    const pair = S.live[block.block_id];
    if (pair && isCurrent(pair.latest)) shown.push([block, pair]);
    else missing.push(block.short);
  }
  $("blocks").innerHTML = shown.map(([block, pair]) => blockCard(block, pair, block.block_id === flashBlock)).join("");
  for (const [block] of shown) drawSpark(block);
  $("blocks-missing").textContent = missing.length
    ? `${missing.length} ô chưa có cảm biến gửi dữ liệu trong cửa sổ trực tiếp: ${missing.join(", ")}.` : "";
}

function setupCanvas(canvas) {
  const { width, height } = canvas.getBoundingClientRect();
  if (!width || !height) return null;
  const ratio = window.devicePixelRatio || 1;
  canvas.width = Math.round(width * ratio);
  canvas.height = Math.round(height * ratio);
  const ctx = canvas.getContext("2d");
  ctx.scale(ratio, ratio);
  return { ctx, width, height };
}

function drawSpark(block) {
  const canvas = document.querySelector(`canvas[data-spark="${CSS.escape(block.block_id)}"]`);
  const values = S.spark[block.block_id] || [];
  if (!canvas) return;
  const setup = setupCanvas(canvas);
  if (!setup) return;
  const { ctx, width, height } = setup;
  const base = values.length ? values : [block.drought_threshold];
  const lo = Math.min(...base) - 3;
  const hi = Math.max(...base) + 3;
  const lines = [block.drought_threshold, block.waterlogging_threshold].filter((v) => v > lo && v < hi);
  const y = (v) => height - 4 - ((v - lo) / (hi - lo)) * (height - 8);
  const x = (i) => (values.length < 2 ? width - 6 : 4 + (i * (width - 10)) / (values.length - 1));
  ctx.setLineDash([4, 3]);
  ctx.strokeStyle = "#d9a52b";
  ctx.lineWidth = 1;
  for (const line of lines) { ctx.beginPath(); ctx.moveTo(0, y(line)); ctx.lineTo(width, y(line)); ctx.stroke(); }
  ctx.setLineDash([]);
  ctx.fillStyle = "#5b6f66";
  ctx.font = "11px system-ui";
  if (values.length < 2) {
    ctx.fillText("Đồ thị hiện khi có thêm lần đo mới", 6, height / 2 + 4);
  }
  ctx.strokeStyle = "#207653";
  ctx.lineWidth = 2;
  ctx.beginPath();
  values.forEach((v, i) => (i ? ctx.lineTo(x(i), y(v)) : ctx.moveTo(x(i), y(v))));
  ctx.stroke();
  if (values.length) {
    ctx.fillStyle = "#207653";
    ctx.beginPath();
    ctx.arc(x(values.length - 1), y(values[values.length - 1]), 3, 0, 2 * Math.PI);
    ctx.fill();
  }
}

function feedValue(event) {
  const v = event.values || {};
  if (event.topic === "soil-readings") return `${esc(event.block_id)} · độ ẩm ${num(v.soil_moisture_pct, 1, "%")} · ${num(v.soil_temp_c, 1, "°C")}`;
  if (event.topic === "weather-readings") return `Trạm · ${num(v.air_temp_c, 1, "°C")} · ẩm ${num(v.air_rh_pct, 0, "%")} · mưa ${num(v.rain_mm, 1, "mm")}`;
  return `${esc(event.block_id || "")} · ${esc(ACTIVITY[v.activity_type] || v.activity_type || "hoạt động")}`;
}

function renderFeed(newest = false) {
  if (!S.feed.length) {
    $("feed").innerHTML = `<li class="placeholder">Chưa có bản tin nào từ khi mở trang.</li>`;
    return;
  }
  $("feed").innerHTML = S.feed.map((event, index) => {
    const [label, cls] = TOPIC[event.topic] || [event.topic, ""];
    const flag = event.valid === false ? ` <span class="tag flag">gắn cờ</span>` : "";
    const latency = event.latency_s != null ? `${num(event.latency_s, 2)} s` : "";
    return `<li class="${newest && index === 0 ? "new" : ""}"><time>${clockTime(event.received_at)}</time>`
      + `<span><span class="tag ${cls}">${label}</span></span><span>${feedValue(event)}${flag}</span>`
      + `<span class="lat" title="Từ lúc gateway gửi đến lúc backend nhận">${latency}</span></li>`;
  }).join("");
}

// ---------------------------------------------------------------- analytics (Gold)

function drawGold(canvas, hours, blocks, reference) {
  const setup = setupCanvas(canvas);
  if (!setup) return;
  const { ctx, width, height } = setup;
  ctx.font = "12px system-ui";
  ctx.fillStyle = "#5b6f66";
  if (!hours.length) {
    ctx.fillText("Chưa có Gold cho trang trại này. B1 tính Gold sau khi S2 đã ghi Silver.", 12, 24);
    return;
  }
  const values = blocks.flatMap((b) => b.series.filter((v) => v != null));
  const lines = reference ? [reference.drought_threshold, reference.waterlogging_threshold] : [];
  const lo = Math.floor(Math.min(...values, ...lines) / 5) * 5;
  const hi = Math.ceil(Math.max(...values, ...lines) / 5) * 5 || lo + 5;
  const left = 40; const right = width - 16; const top = 10; const bottom = height - 28;
  const x = (i) => left + (i * (right - left)) / Math.max(1, hours.length - 1);
  const y = (v) => bottom - ((v - lo) / Math.max(1, hi - lo)) * (bottom - top);
  ctx.textAlign = "right"; ctx.textBaseline = "middle"; ctx.strokeStyle = "#e3ebe6"; ctx.lineWidth = 1;
  for (let tick = lo; tick <= hi; tick += 5) {
    ctx.fillText(`${tick}%`, left - 6, y(tick));
    ctx.beginPath(); ctx.moveTo(left, y(tick)); ctx.lineTo(right, y(tick)); ctx.stroke();
  }
  ctx.textAlign = "center"; ctx.textBaseline = "alphabetic";
  const divisions = width < 500 ? 3 : 6;
  for (let part = 0; part <= divisions; part += 1) {
    const index = Math.round((part * (hours.length - 1)) / divisions);
    ctx.textAlign = part === 0 ? "left" : part === divisions ? "right" : "center";
    ctx.fillText(hourLabel(hours[index]), x(index), height - 8);
  }
  ctx.setLineDash([5, 4]); ctx.strokeStyle = "#d9a52b"; ctx.lineWidth = 1.2;
  for (const line of lines) { ctx.beginPath(); ctx.moveTo(left, y(line)); ctx.lineTo(right, y(line)); ctx.stroke(); }
  ctx.setLineDash([]);
  blocks.forEach((block, index) => {
    ctx.strokeStyle = COLORS[index % COLORS.length]; ctx.lineWidth = 2; ctx.beginPath();
    let open = false;
    block.series.forEach((v, i) => {
      if (v == null) { open = false; return; }
      if (open) ctx.lineTo(x(i), y(v)); else ctx.moveTo(x(i), y(v));
      open = true;
    });
    ctx.stroke();
  });
}

async function loadAnalytics(force = false) {
  if (S.view !== "farm") return;
  const farmId = S.farm;
  let body;
  try { body = await api(`farms/${encodeURIComponent(farmId)}/analytics`); } catch (error) { showError(error.message); return; }
  if (farmId !== S.farm) return;
  const version = `${body.gold.version}/${body.alerts_table.version}`;
  $("gold-caption").textContent = body.gold.exists
    ? `Bảng block_hourly_metrics, phiên bản Delta ${body.gold.version}, commit ${ago(body.gold.last_commit)}. Chỉ đọc lại khi B1 ghi phiên bản mới.`
    : "Chưa có bảng Gold.";
  if (!force && version === S.goldVersion) return;
  S.goldVersion = version;
  const farm = S.farms.find((f) => f.farm_id === farmId);
  const refs = Object.fromEntries(farm.blocks.map((b) => [b.block_id, b]));
  $("gold-stats").innerHTML = [
    stat("Số giờ đã tổng hợp", String(body.totals.hours), `trong ${body.event_hours} giờ event time`),
    stat(`Tổng mưa ${body.event_hours} giờ`, num(body.totals.rain_sum_mm, 1, "mm")),
    stat("Nhiệt độ KK trung bình", num(body.totals.air_temp_avg, 1, "°C")),
    stat("Giờ-ô thiếu mẫu đất", String(body.totals.incomplete_rows)),
  ].join("");
  const reference = body.blocks.length ? refs[body.blocks[0].block_id] : null;
  drawGold($("gold-chart"), body.hours, body.blocks, reference);
  $("gold-legend").innerHTML = body.blocks.map((b, i) => `<span style="--c:${COLORS[i % COLORS.length]}">${esc(refs[b.block_id]?.short || b.block_id)}</span>`).join("")
    + (reference ? `<span class="dash" style="--c:#d9a52b">Ngưỡng hạn ${num(reference.drought_threshold, 0, "%")} / úng ${num(reference.waterlogging_threshold, 0, "%")}</span>` : "");
  $("gold-table").innerHTML = body.blocks.length ? `<thead><tr><th>Ô</th><th>Giờ gần nhất</th><th>Giai đoạn</th><th>Độ ẩm TB</th><th>Thấp – cao</th><th>Nhiệt độ đất</th><th>Mưa trong giờ</th><th>Đủ mẫu đất / thời tiết</th><th>Độ ẩm TB cả khoảng</th></tr></thead><tbody>`
    + body.blocks.map((b) => {
      const l = b.latest;
      return `<tr><td>${esc(refs[b.block_id]?.name || b.block_id)}</td><td>${when(l.window_start)}</td><td>${esc(l.crop_stage || "—")} · ngày ${l.days_after_sowing ?? "—"}</td>`
        + `<td>${num(l.soil_moisture_avg, 1, "%")}</td><td>${num(l.soil_moisture_min, 1)} – ${num(l.soil_moisture_max, 1, "%")}</td>`
        + `<td>${num(l.soil_temp_avg, 1, "°C")}</td><td>${num(l.rain_sum_mm, 1, "mm")}</td>`
        + `<td>${num(l.soil_completeness_pct, 0)} / ${num(l.weather_completeness_pct, 0, "%")}</td><td>${num(b.moisture_avg_period, 1, "%")}</td></tr>`;
    }).join("") + "</tbody>" : "";
  $("alert-stats").innerHTML = [
    stat("Tổng cảnh báo", String(body.alerts_summary.total)),
    stat("Nghiêm trọng", String(body.alerts_summary.critical)),
    stat("Cảnh báo thường", String(body.alerts_summary.total - body.alerts_summary.critical)),
  ].join("");
  $("alerts").innerHTML = body.alerts.length ? body.alerts.slice(0, 8).map((a) => {
    const [label, cls] = SEVERITY[a.severity] || [a.severity, "nodata"];
    return `<li><span class="pill ${cls}">${esc(label)}</span> <b>${esc(ALERT[a.alert_type] || a.alert_type)}</b> · ${esc(refs[a.block_id]?.name || a.block_id)} · ${when(a.detected_at)}<div class="sub">${esc(a.message || "")}</div></li>`;
  }).join("") : `<li class="sub">Chưa có cảnh báo, hoặc B1 chưa chạy.</li>`;
  $("activities").innerHTML = body.activities.length ? body.activities.map((a) => {
    const details = Object.entries(a.details || {}).map(([k, v]) => `${k}: ${v}`).join(" · ");
    return `<li><b>${esc(ACTIVITY[a.activity_type] || a.activity_type)}</b> · ${esc(refs[a.block_id]?.name || a.block_id || "cả trang trại")} · ${when(a.event_time)}${details ? `<div class="sub">${esc(details)}</div>` : ""}</li>`;
  }).join("") : `<li class="sub">Chưa có hoạt động nào được ghi nhận.</li>`;
}

// ---------------------------------------------------------------- pipeline and quality

async function loadPipeline() {
  if (S.view !== "farm") return;
  const farmId = S.farm;
  let body;
  try { body = await api(`farms/${encodeURIComponent(farmId)}/pipeline`); } catch (error) { showError(error.message); return; }
  if (farmId !== S.farm) return;
  $("pipe-caption").textContent = `Từ Bronze, ${body.arrival_minutes} phút thời gian thực gần nhất · cập nhật mỗi 20 giây. Các mốc thời gian đến từ nhiều đồng hồ khác nhau; giá trị âm nhỏ là do lệch đồng hồ.`;
  const topics = body.bronze_per_topic;
  $("pipe-stats").innerHTML = [
    stat("S1 ghi vào Bronze, 60 giây qua", String(body.bronze_last_60s)),
    stat(`Bronze, ${body.arrival_minutes} phút qua`, String(body.bronze_window)),
    stat("…trong đó đất", String(topics["soil-readings"])),
    stat("…trong đó thời tiết", String(topics["weather-readings"])),
    stat("…trong đó hoạt động", String(topics["farm-activities"])),
  ].join("");
  $("latency").innerHTML = HOPS.map(([key, label]) => {
    const q = body.latency[key];
    return stat(label, q ? `${num(q.p50, 2)} / ${num(q.p95, 2)}` : "—", q ? `giây · ${q.count} sự kiện` : "chưa có mốc thời gian");
  }).join("");
  const quality = body.quality;
  const silver = quality.silver_rows;
  $("quality").innerHTML = [
    stat("Bản ghi trong Silver", num(silver["soil-readings"] + silver["weather-readings"] + silver["farm-activities"], 0)),
    stat("Bị đưa vào Quarantine", String(quality.quarantine)),
    stat("Số đo bị gắn cờ", String(quality.flagged)),
    stat("Đi qua IoT Core (MQTT)", quality.via_iot_pct == null ? "—" : num(quality.via_iot_pct, 0, "%")),
    stat("Gateway đã xác thực", quality.gateways.length ? esc(quality.gateways.join(", ")) : "—"),
  ].join("");
  $("quarantine").innerHTML = Object.entries(quality.quarantine_reasons)
    .map(([reason, count]) => `<li><b>${count}</b> bản ghi · <code>${esc(reason)}</code></li>`).join("");
  const names = { bronze: "Bronze events", soil: "Silver đất", weather: "Silver thời tiết", gold: "Gold theo giờ", alerts: "Gold cảnh báo" };
  $("tables").innerHTML = `<thead><tr><th>Bảng Delta</th><th>Phiên bản</th><th>Commit gần nhất</th></tr></thead><tbody>`
    + Object.entries(body.tables).map(([name, t]) => `<tr><td>${names[name] || name}</td><td>${t.exists ? t.version : "chưa có"}</td><td>${t.exists ? ago(t.last_commit) : "—"}</td></tr>`).join("")
    + "</tbody>";
}


// ---------------------------------------------------------------- "Thông tin chung" (regional view)

const STAGE_COLORS = { "Chưa gieo": "#9aa0a6", "Nảy mầm": "#8fbf6a", "Thân lá": "#3f9a5a", "Ra hoa": "#d9a52b", "Tạo quả": "#c46a2b", "Chín": "#8a4b2b", "Quá lịch thu hoạch": "#5f6368" };
const withheld = (reason) => `<span class="withheld">${esc(reason || "Ẩn")}</span>`;

function stack(barId, legendId, items) {
  const shown = items.filter((item) => item.pct > 0);
  $(barId).innerHTML = shown.map((item) => `<span style="--c:${item.color};width:${item.pct}%" title="${esc(item.label)}: ${item.pct} %">${item.pct >= 10 ? `${item.pct} %` : ""}</span>`).join("");
  $(legendId).innerHTML = shown.map((item) => `<span style="--c:${item.color}">${esc(item.label)} ${item.pct} %</span>`).join("");
}

function withheldBlock(barId, legendId, captionId, reason) {
  $(barId).innerHTML = "";
  $(legendId).innerHTML = "";
  $(captionId).innerHTML = withheld(reason);
}

async function loadRegion() {
  if (S.view !== "region") return;
  let body;
  try { body = await api(S.regionDay ? `region?day=${encodeURIComponent(S.regionDay)}` : "region"); } catch (error) { showError(error.message); return; }
  if (S.view !== "region") return;
  const dayFmt = (iso) => new Intl.DateTimeFormat("vi-VN", { timeZone: TZ, day: "2-digit", month: "2-digit", year: "numeric" }).format(new Date(`${iso}T00:00:00+07:00`));
  const computed = body.computed_at ? ` · B2 tính lúc ${new Intl.DateTimeFormat("vi-VN", { timeZone: TZ, hour: "2-digit", minute: "2-digit", day: "2-digit", month: "2-digit" }).format(new Date(body.computed_at * 1000))}` : "";
  $("region-caption").textContent = body.as_of
    ? `Số liệu ngày ${dayFmt(body.as_of)} (${body.as_of_basis})${body.season ? ` · vụ ${body.season}` : ""}${computed}`
    : body.as_of_basis;
  const picker = $("region-day");
  picker.parentElement.hidden = body.days.length < 2;
  picker.innerHTML = body.days.slice().reverse().map((d) => `<option value="${d}"${d === body.as_of ? " selected" : ""}>${dayFmt(d)}</option>`).join("");
  picker.onchange = () => { S.regionDay = picker.value === body.days[body.days.length - 1] ? null : picker.value; loadRegion(); };
  const scale = body.scale;
  const cov = body.coverage;
  $("region-stats").innerHTML = [
    stat("Trang trại tham gia", scale.published ? String(scale.farms) : withheld(scale.reason)),
    stat("Tổng diện tích mè", scale.published ? num(scale.area_ha, 1, "ha") : withheld(scale.reason), scale.published ? scale.provinces.join(", ") : ""),
    stat("Đã gieo", body.progress.published ? `${body.progress.sown_pct} %` : withheld(body.progress.reason), "diện tích"),
    stat("Trang trại có cảm biến gửi số liệu", cov.farms_total != null ? `${cov.farms_reporting} / ${cov.farms_total}` : "—", cov.completeness_pct != null ? `đủ mẫu đất ${cov.completeness_pct} %` : ""),
  ].join("");

  if (body.progress.published) {
    $("stage-caption").textContent = "Tỷ lệ diện tích theo giai đoạn sinh trưởng, tính từ ngày gieo và giống.";
    stack("stage-bar", "stage-legend", body.progress.stages.map((s) => ({ label: s.stage, pct: s.share_pct, color: STAGE_COLORS[s.stage] || "#5f6368" })));
  } else withheldBlock("stage-bar", "stage-legend", "stage-caption", body.progress.reason);
  if (scale.published) {
    stack("variety-bar", "variety-legend", scale.varieties.map((v, i) => ({ label: v.name, pct: v.share_pct, color: COLORS[i % COLORS.length] })));
  } else { $("variety-bar").innerHTML = ""; $("variety-legend").innerHTML = withheld(scale.reason); }

  const harvest = body.harvest;
  const df = (iso) => new Intl.DateTimeFormat("vi-VN", { timeZone: TZ, day: "2-digit", month: "2-digit", year: "numeric" }).format(new Date(`${iso}T00:00:00+07:00`));
  $("harvest").innerHTML = harvest.published ? [
    stat("Bắt đầu thu hoạch sớm nhất", df(harvest.window_start)),
    stat("Kết thúc muộn nhất", df(harvest.window_end)),
    stat("Sản lượng ước tính", `${num(harvest.yield_t[0], 1)} – ${num(harvest.yield_t[1], 1, "tấn")}`),
  ].join("") : stat("Dự kiến thu hoạch", withheld(harvest.reason));
  $("harvest-caption").textContent = harvest.published ? `Ước tính: ${harvest.basis}. Không phải sản lượng thực tế.` : "";

  const risk = body.risk;
  if (risk.published) {
    $("risk-caption").textContent = `Tỷ lệ diện tích có cảm biến (${num(risk.measured_area_ha, 1, "ha")}) theo độ ẩm trung bình trong ngày so với ngưỡng của từng ô.`;
    stack("risk-bar", "risk-legend", [
      { label: "Dưới ngưỡng hạn", pct: risk.drought_pct, color: "#b42318" },
      { label: "Đủ ẩm", pct: risk.ok_pct, color: "#1f7a3a" },
      { label: "Trên ngưỡng úng", pct: risk.waterlogging_pct, color: "#1d5d99" },
    ]);
  } else withheldBlock("risk-bar", "risk-legend", "risk-caption", risk.reason);

  const alerts = body.alerts;
  $("region-alerts").innerHTML = alerts.published ? [
    stat("Tổng cảnh báo", String(alerts.total)),
    stat("Khô hạn khi ra hoa", String(alerts.by_type.drought_at_flowering || 0)),
    stat("Ngập úng", String(alerts.by_type.waterlogging || 0)),
  ].join("") : stat("Cảnh báo", withheld(alerts.reason));

  const weather = body.weather;
  $("region-weather").innerHTML = weather.published ? [
    stat("Mưa trong ngày", num(weather.rain_day_mm, 0, "mm"), "trung bình các trạm"),
    stat("Mưa 7 ngày", num(weather.rain_7d_mm, 0, "mm")),
    stat("Nhiệt độ KK trung bình", num(weather.air_temp_avg, 1, "°C")),
  ].join("") : stat("Thời tiết vùng", withheld(weather.reason));
  $("weather-region-caption").textContent = weather.published ? "Trung bình của các trạm thời tiết tại trang trại, theo ngày." : "";

  $("districts").innerHTML = `<thead><tr><th>Huyện</th><th>Trang trại</th><th>Diện tích</th></tr></thead><tbody>`
    + body.districts.map((d) => d.published
      ? `<tr><td>${esc(d.district)}</td><td>${d.farms}</td><td>${num(d.area_ha, 1, "ha")}</td></tr>`
      : `<tr><td>${esc(d.district)}</td><td colspan="2">${withheld(d.reason)}</td></tr>`).join("") + "</tbody>";

  const rules = body.rules;
  $("region-rules").innerHTML = [
    rules ? `Một con số chỉ được hiện khi có ít nhất <b>${rules.min_farms}</b> trang trại góp vào (cấu hình <code>REGION_MIN_FARMS</code> của job B2).` : "",
    rules ? `Ẩn khi một trang trại chiếm hơn ${rules.max_share_pct} % diện tích của nhóm, vì khi đó số tổng hợp gần như là số của trang trại đó.` : "",
    rules ? `Làm tròn: ${esc(rules.rounding)}.` : "",
    "Không công bố tên, chủ sở hữu, toạ độ, số đo từng ô, nhật ký canh tác, mã thiết bị hay luồng dữ liệu trực tiếp.",
    "Số liệu đọc từ bảng <code>gold/region_daily</code> do job Spark B2 ghi, đã áp dụng các quy tắc trên trước khi ghi; backend chỉ đọc. Bản công khai thật dùng API có quyền chỉ đọc bảng này (ADR-0008).",
  ].filter(Boolean).map((text) => `<li>${text}</li>`).join("");
}

function selectRegion() {
  if (S.es) { S.es.close(); S.es = null; }
  showView("region");
  history.replaceState(null, "", "#region");
  $("farm-name").textContent = "Toàn vùng trồng mè";
  $("farm-meta").textContent = "Số liệu tổng hợp của mọi trang trại đã đăng ký";
  renderHeader();
  $("farm-name").textContent = "Toàn vùng trồng mè";
  $("farm-meta").textContent = "Số liệu tổng hợp của mọi trang trại đã đăng ký";
  showError("");
  renderBadge();
  loadRegion();
}

// ---------------------------------------------------------------- page

function renderHeader() {
  const farm = S.farms.find((f) => f.farm_id === S.farm);
  $("farm-name").textContent = farm ? farm.name : S.farm;
  const season = S.season && S.season.name ? ` · vụ ${S.season.name}` : "";
  $("farm-meta").textContent = farm
    ? `${farm.farm_id} · ${farm.district}, ${farm.province} · ${farm.owner} · ${farm.blocks.length} ô, ${num(farm.area_ha, 1, "ha")}${season}`
    : "";
  for (const button of $("farm-picker").children) {
    const active = S.view === "region" ? button.dataset.view === "region" : button.dataset.farm === S.farm;
    button.setAttribute("aria-pressed", String(active));
  }
}

function showView(view) {
  S.view = view;
  $("farm-view").hidden = view !== "farm";
  $("region-view").hidden = view !== "region";
}

async function selectFarm(farmId) {
  showView("farm");
  S.farm = farmId;
  S.goldVersion = null;
  history.replaceState(null, "", `#${farmId}`);
  renderHeader();
  showError("");
  try {
    applySnapshot(await api(`farms/${encodeURIComponent(farmId)}/live`));
  } catch (error) {
    showError(error.message);
  }
  renderWeather();
  renderBlocks();
  renderFeed();
  renderLiveStats();
  renderEmptyState();
  renderBadge();
  connectStream();
  loadAnalytics(true);
  loadPipeline();
}

async function initialize() {
  try {
    const [farms, health] = await Promise.all([api("farms"), api("health")]);
    S.farms = farms.farms;
    S.settings = farms.settings;
    S.season = farms.season;
    S.health = health;
    $("footer").textContent = `Lakehouse: ${health.storage_root || health.storage_error} · Kafka: ${health.kafka.bootstrap || "tắt"} (${health.kafka.auth})`;
  } catch (error) {
    showError(`Không tải được cấu hình: ${error.message}`);
    return;
  }
  $("farm-picker").innerHTML = S.farms.map((farm, index) => `<button type="button" data-farm="${esc(farm.farm_id)}">Farm ${index + 1} · ${esc(farm.name)}</button>`).join("")
    + `<button type="button" class="region" data-view="region">Thông tin chung</button>`;
  $("farm-picker").addEventListener("click", (event) => {
    const button = event.target.closest("button");
    if (!button) return;
    if (button.dataset.view === "region") { if (S.view !== "region") selectRegion(); }
    else if (button.dataset.farm && (S.view !== "farm" || button.dataset.farm !== S.farm)) selectFarm(button.dataset.farm);
  });
  const wanted = location.hash.slice(1);
  if (wanted === "region") selectRegion();
  else selectFarm(S.farms.some((f) => f.farm_id === wanted) ? wanted : S.farms[0].farm_id);

  setInterval(() => { renderBadge(); if (S.view === "farm") renderLiveStats(); }, 1000);
  setInterval(() => { if (S.view === "farm") { renderEmptyState(); renderWeather(); renderBlocks(); } }, 15000); // drop readings older than the live window
  setInterval(loadRegion, 60000);
  setInterval(() => loadAnalytics(false), 30000);
  setInterval(loadPipeline, 20000);
  let resize;
  window.addEventListener("resize", () => { clearTimeout(resize); resize = setTimeout(() => { if (S.view === "farm") { renderBlocks(); S.goldVersion = null; loadAnalytics(true); } }, 200); });
}

initialize();
