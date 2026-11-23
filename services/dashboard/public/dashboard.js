const byId = (id) => document.getElementById(id);
const statuses = {
  normal: "Bình thường",
  watch: "Cần theo dõi",
  risk: "Có nguy cơ",
  missing: "Thiếu dữ liệu",
};
const metricLabels = { moisture: "Độ ẩm đất (%)", temperature: "Nhiệt độ đất (°C)" };
const dateFormat = new Intl.DateTimeFormat("vi-VN", {
  day: "2-digit", month: "2-digit", year: "numeric",
  hour: "2-digit", minute: "2-digit", timeZone: "Asia/Ho_Chi_Minh",
});
const dayFormat = new Intl.DateTimeFormat("vi-VN", {
  day: "2-digit", month: "2-digit", timeZone: "Asia/Ho_Chi_Minh",
});
const numberFormat = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 1 });
const formatTime = (value) => dateFormat.format(new Date(value));

async function request(path, options) {
  const response = await fetch(`/api/${path}`, options);
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || `HTTP ${response.status}`);
  return data;
}

function drawChart(times, values, metric) {
  const canvas = byId("chart");
  const { width, height } = canvas.getBoundingClientRect();
  if (!width || !height) return;
  const ratio = window.devicePixelRatio || 1;
  canvas.width = Math.round(width * ratio);
  canvas.height = Math.round(height * ratio);
  const context = canvas.getContext("2d");
  context.scale(ratio, ratio);
  context.font = "14px system-ui";
  context.fillStyle = "#486158";
  const valid = values.filter(Number.isFinite);
  canvas.setAttribute("aria-label", valid.length
    ? `${metricLabels[metric]}, từ ${numberFormat.format(Math.min(...valid))} đến ${numberFormat.format(Math.max(...valid))}`
    : `${metricLabels[metric]}: không có số đo`);
  if (!times.length) {
    context.fillText("Chưa có lịch sử đo", 12, 24);
    return;
  }
  const left = 36;
  const right = width - 24;
  const top = 12;
  const bottom = height - 30;
  const step = metric === "moisture" ? 10 : 5;
  const min = valid.length ? Math.floor(Math.min(...valid) / step) * step : 0;
  const max = valid.length ? Math.max(min + step, Math.ceil(Math.max(...valid) / step) * step) : step;
  const x = (index) => left + index * (right - left) / Math.max(1, times.length - 1);
  const y = (value) => bottom - (value - min) * (bottom - top) / (max - min);

  context.textAlign = "right";
  context.textBaseline = "middle";
  context.strokeStyle = "#d5e0d9";
  for (let tick = min; tick <= max; tick += step) {
    context.fillText(String(tick), left - 8, y(tick));
    context.beginPath();
    context.moveTo(left, y(tick));
    context.lineTo(right, y(tick));
    context.stroke();
  }
  context.textAlign = "center";
  const divisions = width < 450 ? 2 : 4;
  for (let part = 0; part <= divisions; part += 1) {
    const index = Math.round(part * (times.length - 1) / divisions);
    context.fillText(dayFormat.format(new Date(times[index])), x(index), height - 12);
  }
  context.strokeStyle = "#207653";
  context.lineWidth = 2;
  context.beginPath();
  let previousValid = false;
  values.forEach((value, index) => {
    if (Number.isFinite(value)) {
      if (previousValid) context.lineTo(x(index), y(value));
      else context.moveTo(x(index), y(value));
    }
    previousValid = Number.isFinite(value);
  });
  context.stroke();
  context.fillStyle = "#207653";
  values.forEach((value, index) => {
    if (Number.isFinite(value) && !Number.isFinite(values[index - 1]) && !Number.isFinite(values[index + 1])) {
      context.beginPath();
      context.arc(x(index), y(value), 3, 0, 2 * Math.PI);
      context.fill();
    }
  });
}

async function initialize() {
  const overview = await request("overview");
  byId("farm").textContent = overview.farm.name;
  byId("snapshot").textContent = `Dữ liệu mô phỏng · ${formatTime(overview.as_of)}`;
  const summary = byId("summary");
  for (const [status, label] of Object.entries(statuses)) {
    const item = document.createElement("div");
    const term = document.createElement("dt");
    const count = document.createElement("dd");
    term.textContent = label;
    count.className = status;
    count.textContent = overview.plots.filter((plot) => plot.status === status).length;
    item.append(term, count);
    summary.append(item);
  }

  let detail;
  let selection = 0;
  const buttons = new Map();
  for (const plot of overview.plots) {
    const button = document.createElement("button");
    button.type = "button";
    const name = document.createElement("strong");
    const status = document.createElement("span");
    const measurements = document.createElement("span");
    name.textContent = plot.name;
    status.className = plot.status;
    status.textContent = statuses[plot.status];
    const measures = [
      [plot.latest?.moisture, "%"],
      [plot.latest?.temperature, " °C"],
    ].filter(([value]) => Number.isFinite(value));
    measurements.textContent = measures.map(([value, unit]) => numberFormat.format(value) + unit)
      .join(" · ") || "Chưa có số đo";
    button.append(name, status, measurements);
    button.addEventListener("click", () => renderPlot(plot));
    buttons.set(plot.block_id, button);
    byId("plots").append(button);
  }

  function renderHistory() {
    if (!detail) return;
    const metric = byId("metric").value;
    const values = detail[metric];
    const count = values.filter(Number.isFinite).length;
    byId("coverage").textContent = `7 ngày · Có số đo trong ${count}/${values.length} giờ`;
    drawChart(detail.hours, values, metric);
  }

  async function renderPlot(plot) {
    const current = ++selection;
    detail = null;
    for (const [id, button] of buttons) button.setAttribute("aria-pressed", id === plot.block_id);
    byId("plot-title").textContent = plot.name;
    byId("source").textContent = plot.latest
      ? `Cảm biến ${plot.node_id} · Số đo cuối ${formatTime(plot.latest.at)}`
      : `Cảm biến ${plot.node_id} · Chưa có số đo`;
    byId("alerts").replaceChildren();
    byId("chart").hidden = true;
    byId("coverage").textContent = "Đang tải lịch sử và cảnh báo…";
    try {
      const data = await request(`plots/${encodeURIComponent(plot.block_id)}`);
      if (current !== selection) return;
      detail = data;
      byId("chart").hidden = false;
      renderHistory();
      renderAlerts(data.alerts);
    } catch (error) {
      if (current === selection) byId("coverage").textContent = `Không tải được chi tiết. ${error.message}`;
    }
  }

  function renderAlerts(alerts) {
    if (!alerts.length) {
      const row = document.createElement("li");
      row.textContent = "Không có cảnh báo đang mở.";
      byId("alerts").append(row);
    }
    for (const alert of alerts) {
      const row = document.createElement("li");
      const title = document.createElement("strong");
      const details = document.createElement("p");
      title.className = alert.severity === "critical" ? "risk" : "watch";
      title.textContent = `${alert.title} · ${alert.severity === "critical" ? "Nghiêm trọng" : "Cảnh báo"}`;
      details.textContent = `${formatTime(alert.detected_at)} · ${alert.message}`;
      const acknowledge = document.createElement("button");
      const feedback = document.createElement("span");
      acknowledge.type = "button";
      acknowledge.className = "acknowledge";
      feedback.setAttribute("role", "status");
      function updateButton() {
        acknowledge.textContent = alert.seen_at ? "Đã xem" : "Đánh dấu đã xem";
        acknowledge.disabled = Boolean(alert.seen_at);
      }
      acknowledge.addEventListener("click", async () => {
        acknowledge.disabled = true;
        feedback.textContent = "";
        try {
          const result = await request(`alerts/${alert.alert_id}/seen`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
          });
          alert.seen_at = result.seen_at;
          feedback.textContent = `Đã lưu lúc ${formatTime(alert.seen_at)}`;
        } catch (error) {
          feedback.textContent = error.message;
        } finally {
          updateButton();
        }
      });
      updateButton();
      row.append(title, details, acknowledge, feedback);
      byId("alerts").append(row);
    }
    renderHistory();
  }

  byId("metric").addEventListener("change", renderHistory);
  byId("dashboard").hidden = false;
  if (overview.plots.length) renderPlot(overview.plots[0]);
  else byId("coverage").textContent = "Trang trại chưa có ô trồng.";
  new ResizeObserver(renderHistory).observe(byId("chart"));
}

initialize().catch((error) => {
  byId("dashboard").hidden = true;
  byId("snapshot").textContent = "";
  byId("error").textContent = `Không tải được dữ liệu trang trại. ${error.message}`;
  byId("error").hidden = false;
});
