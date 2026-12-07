const bridge = window.AstrBotPluginView;
const element = (id) => document.getElementById(id);
const navigation = [...document.querySelectorAll(".navigation a")];
const kinds = {
  city: "城市",
  station: "监测站",
  feed: "监测站",
  geo: "坐标",
  here: "IP 定位",
  map: "地图范围",
  search: "站点搜索",
};
const dateFormat = new Intl.DateTimeFormat("zh-CN", {
  dateStyle: "medium",
  timeStyle: "medium",
  hourCycle: "h23",
});

const targetView = element("target-view");
const recordView = element("record-view");
const detailView = element("detail-view");
const moreRecords = element("more-records");
let currentTarget = null;
let currentRecord = null;
let nextCursor = null;

function targetName({ kind, display_kind, target, display_name }) {
  const labelKind = display_kind || kind;
  return `${kinds[labelKind] ?? labelKind} · ${display_name || target}`;
}

function sourceName(source) {
  return source === "query" ? "手动查询" : "订阅轮询";
}

function formatTime(timestamp) {
  return dateFormat.format(timestamp * 1000);
}

function status(id, message = "", error = false) {
  const output = element(id);
  output.textContent = message;
  output.dataset.error = String(error);
}

function listItem(title, description, onClick) {
  const item = document.createElement("li");
  const button = document.createElement("button");
  button.type = "button";
  const name = document.createElement("span");
  name.className = "item-title";
  name.textContent = title;
  const meta = document.createElement("span");
  meta.className = "item-meta";
  meta.textContent = description;
  const chevron = document.createElement("span");
  chevron.className = "chevron";
  chevron.textContent = "›";
  chevron.setAttribute("aria-hidden", "true");
  button.append(name, meta, chevron);
  button.addEventListener("click", () => onClick(button));
  item.append(button);
  return item;
}

async function loadTargets() {
  const refresh = element("refresh-history");
  refresh.disabled = true;
  status("target-status", "正在读取查询目标…");
  try {
    const { items } = await bridge.apiGet("history/targets");
    element("targets").replaceChildren(...items.map((item) =>
      listItem(targetName(item), `${item.count} 条`, (button) => openTarget(item, button)),
    ));
    status("target-status", items.length ? "" : "暂无查询记录。");
  } catch (error) {
    status("target-status", error.message, true);
  } finally {
    refresh.disabled = false;
  }
}

function openTarget(item, button) {
  currentTarget = { item, button };
  nextCursor = null;
  element("records").replaceChildren();
  moreRecords.hidden = true;
  targetView.hidden = true;
  recordView.hidden = false;
  const heading = element("record-heading");
  heading.textContent = targetName(item);
  heading.focus();
  void loadRecords();
}

async function loadRecords() {
  const selection = currentTarget;
  if (!selection) return;
  const { kind, target } = selection.item;
  const params = nextCursor ? { kind, target, ...nextCursor } : { kind, target };

  moreRecords.disabled = true;
  status("record-status", "正在读取记录…");
  try {
    const { items, next_cursor: cursor } = await bridge.apiGet("history/records", params);
    if (currentTarget !== selection) return;
    const list = element("records");
    list.append(...items.map((record) =>
      listItem(formatTime(record.observed_at), sourceName(record.source), (button) =>
        openRecord(record, button),
      ),
    ));
    nextCursor = cursor;
    moreRecords.hidden = !cursor;
    status("record-status", list.childElementCount ? "" : "该目标暂无可用记录。");
  } catch (error) {
    if (currentTarget !== selection) return;
    moreRecords.hidden = false;
    status("record-status", error.message, true);
  } finally {
    if (currentTarget === selection) moreRecords.disabled = false;
  }
}

async function openRecord(record, button) {
  const selection = { button };
  currentRecord = selection;
  recordView.hidden = true;
  detailView.hidden = false;
  element("detail-heading").focus();
  element("detail-meta").textContent = "";
  const output = element("response");
  output.hidden = true;
  output.textContent = "";
  status("detail-status", "正在读取完整响应…");
  try {
    const item = await bridge.apiGet("history/detail", { id: record.id });
    if (currentRecord !== selection) return;
    const command = item.command ? ` · ${item.command}` : "";
    element("detail-meta").textContent =
      `${targetName(item)} · ${formatTime(item.observed_at)} · ${sourceName(item.source)}${command}`;
    output.textContent = item.response;
    output.hidden = false;
    status("detail-status");
  } catch (error) {
    if (currentRecord === selection) status("detail-status", error.message, true);
  }
}

const dialog = element("cancel-dialog");
let pendingSubscription = null;

function subscriptionRow(item) {
  const row = document.createElement("tr");
  row.insertCell().textContent = targetName(item);

  const [platform = "", type, ...id] = item.session_origin.split(":");
  const session = row.insertCell();
  const chatType = { GroupMessage: "群聊", FriendMessage: "私聊" }[type] ?? type ?? "";
  session.textContent = [chatType, platform].filter(Boolean).join(" · ");
  const sessionId = document.createElement("span");
  sessionId.className = "session-id";
  sessionId.textContent = id.join(":");
  session.append(sessionId);

  const timestamp = document.createElement("time");
  timestamp.dateTime = new Date(item.created_at * 1000).toISOString();
  timestamp.textContent = formatTime(item.created_at);
  row.insertCell().append(timestamp);

  const cancel = document.createElement("button");
  cancel.type = "button";
  cancel.className = "danger";
  cancel.textContent = "取消订阅";
  cancel.addEventListener("click", () => {
    pendingSubscription = { item, row, cancel };
    dialog.returnValue = "";
    element("cancel-details").textContent =
      `取消 ${targetName(item)} 在 ${item.session_origin} 的订阅？`;
    dialog.showModal();
  });
  row.insertCell().append(cancel);
  return row;
}

async function loadSubscriptions() {
  const refresh = element("refresh-subscriptions");
  refresh.disabled = true;
  status("subscription-status", "正在读取订阅…");
  try {
    const { items } = await bridge.apiGet("subscriptions");
    element("subscription-rows").replaceChildren(...items.map(subscriptionRow));
    element("subscription-table").hidden = !items.length;
    status("subscription-status", items.length ? "" : "暂无活跃订阅。");
  } catch (error) {
    status("subscription-status", error.message, true);
  } finally {
    refresh.disabled = false;
  }
}

dialog.addEventListener("close", async () => {
  const pending = pendingSubscription;
  pendingSubscription = null;
  if (!pending || dialog.returnValue !== "remove") return;
  const { item, cancel } = pending;
  cancel.disabled = true;
  try {
    const { session_origin, kind, target } = item;
    const { removed } = await bridge.apiPost("subscriptions/cancel", {
      session_origin, kind, target,
    });
    pending.row.remove();
    const hasRows = !!element("subscription-rows").childElementCount;
    element("subscription-table").hidden = !hasRows;
    const outcome = removed ? "已取消订阅。" : "该订阅已不存在。";
    status("subscription-status", hasRows ? outcome : outcome + " 暂无活跃订阅。");
  } catch (error) {
    status("subscription-status", error.message, true);
  } finally {
    cancel.disabled = false;
  }
});

function showSettings({ configured, aqi_change_threshold }) {
  element("key-state").textContent = configured
    ? "已配置。需要更换时输入新的 Key。"
    : "尚未配置。";
  element("aqi-change-threshold").value = aqi_change_threshold;
}

async function loadSettings() {
  showSettings(await bridge.apiGet("settings"));
  element("api-key").disabled = false;
  element("aqi-change-threshold").disabled = false;
  element("save-settings").disabled = false;
}

element("settings-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const field = element("api-key");
  const threshold = element("aqi-change-threshold");
  const save = element("save-settings");
  const api_key = field.value.trim();
  const aqi_change_threshold = threshold.valueAsNumber;
  if (!Number.isSafeInteger(aqi_change_threshold) || aqi_change_threshold < 0) {
    status("settings-status", "AQI 推送阈值必须是非负整数。", true);
    return;
  }
  const settings = { aqi_change_threshold };
  if (api_key) settings.api_key = api_key;
  field.disabled = threshold.disabled = save.disabled = true;
  status("settings-status", "正在保存…");
  try {
    showSettings(await bridge.apiPost("settings", settings));
    field.value = "";
    status("settings-status", "已保存。");
  } catch (error) {
    status("settings-status", error.message, true);
  } finally {
    field.disabled = threshold.disabled = save.disabled = false;
  }
});

element("refresh-history").addEventListener("click", loadTargets);
element("refresh-subscriptions").addEventListener("click", loadSubscriptions);
moreRecords.addEventListener("click", loadRecords);
element("back-to-targets").addEventListener("click", () => {
  const button = currentTarget?.button;
  currentTarget = null;
  recordView.hidden = true;
  targetView.hidden = false;
  button?.focus();
});
element("back-to-records").addEventListener("click", () => {
  const button = currentRecord?.button;
  currentRecord = null;
  detailView.hidden = true;
  recordView.hidden = false;
  button?.focus();
});

function showSection() {
  const hash = window.location.hash;
  const active = navigation.some((link) => link.hash === hash) ? hash : "#history";
  for (const link of navigation) {
    const selected = link.hash === active;
    element(link.hash.slice(1)).hidden = !selected;
    if (selected) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  }
  if (active === "#subscriptions") void loadSubscriptions();
  if (active === "#settings") {
    void loadSettings().catch((error) => {
      element("key-state").textContent = "配置状态暂不可用。";
      status("settings-status", error.message, true);
    });
  }
  if (active === "#history" && !targetView.hidden) void loadTargets();
}

try {
  await bridge.ready();
  element("startup-status").hidden = true;
  window.addEventListener("hashchange", showSection);
  showSection();
} catch {
  status("startup-status", "无法连接 AstrBot。请从 AstrBot 插件详情页重新打开。", true);
}
