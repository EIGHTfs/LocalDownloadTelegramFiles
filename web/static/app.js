"use strict";
  var KEY = "tgdl_web_token";
  var token = localStorage.getItem(KEY) || "";
  var timer = null;

  var $ = function (id) { return document.getElementById(id); };
  function esc(s) {
    return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) {
      return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c];
    });
  }
  function fmtSize(bytes) {
    if (bytes == null) return "—";
    var mb = bytes / 1024 / 1024;
    return mb >= 1024 ? (mb / 1024).toFixed(2) + " GB" : mb.toFixed(1) + " MB";
  }
  function fmtUptime(secs) {
    if (typeof secs !== "number") return "—";
    var d = Math.floor(secs / 86400), h = Math.floor(secs % 86400 / 3600), m = Math.floor(secs % 3600 / 60);
    if (d) return d + " 天 " + h + " 小时";
    if (h) return h + " 小时 " + m + " 分";
    return m + " 分";
  }

  function setStatus(kind, text) {
    var dot = $("statusDot");
    dot.className = "dot" + (kind ? " " + kind : "");
    $("statusText").textContent = text;
  }

  function api(path) {
    return fetch(path, { headers: { "Authorization": "Bearer " + token } }).then(function (resp) {
      if (resp.status === 401) { throw new Error("token 无效"); }
      if (!resp.ok) { throw new Error("请求失败 " + resp.status); }
      return resp.json();
    });
  }
  // 阶段2：POST 请求（WEB_TOKEN 即管理员）。
  function apiPost(path, body) {
    return fetch(path, {
      method: "POST",
      headers: { "Authorization": "Bearer " + token, "Content-Type": "application/json" },
      body: body ? JSON.stringify(body) : undefined
    }).then(function (resp) {
      if (resp.status === 401) { throw new Error("token 无效"); }
      if (!resp.ok) { return resp.text().then(function (t) { throw new Error("操作失败 " + resp.status + ": " + t); }); }
      return resp.json();
    });
  }
  function showAction(msg, isError) {
    var el = $("actionMsg");
    el.textContent = msg;
    el.style.color = isError ? "var(--err)" : "var(--ok)";
  }

  function renderTasks(items) {
    var body = $("taskBody");
    $("taskCount").textContent = items.length ? "(" + items.length + ")" : "";
    if (!items.length) { body.innerHTML = '<div class="empty">当前没有进行中的任务</div>'; return; }
    var rows = items.map(function (t) {
      var badge = '<span class="badge ' + esc(t.state) + '">' +
        (t.state === "downloading" ? "下载中" : t.state === "retry" ? "重试中" : "等待中") + "</span>";
      var progress = "—";
      if (typeof t.progress_pct === "number") {
        var pct = Math.max(0, Math.min(100, t.progress_pct));
        progress = '<span class="bar"><i style="width:' + pct.toFixed(1) + '%"></i></span>' +
          '<span class="pct">' + pct.toFixed(0) + "%</span>";
      }
      return "<tr>" +
        '<td class="fname" title="' + esc(t.file_name) + '">' + esc(t.file_name) + "</td>" +
        "<td>" + badge + "</td>" +
        "<td>" + progress + "</td>" +
        '<td class="num">' + fmtSize(t.size_bytes) + "</td>" +
        '<td class="num">' + esc(t.source_chat_id) + "</td>" +
        "</tr>";
    }).join("");
    body.innerHTML = '<table><thead><tr>' +
      "<th>文件</th><th>状态</th><th>进度</th><th class=\"num\">大小</th><th class=\"num\">来源群</th>" +
      "</tr></thead><tbody>" + rows + "</tbody></table>";
  }

  function renderSwitches(items) {
    var body = $("switchBody");
    if (!items.length) { body.innerHTML = '<div class="empty">暂无按群开关记录</div>'; return; }
    body.innerHTML = items.map(function (s) {
      var label = s.enabled ? "关闭" : "开启";
      return '<div class="kv"><span class="k">' + esc(s.chat_id) + "</span>" +
        '<span class="v ' + (s.enabled ? "on" : "off") + '">' + (s.enabled ? "开启" : "关闭") + "</span>" +
        '<button type="button" style="padding:2px 10px;min-height:28px;font-size:12px" onclick="toggleSwitch(' + s.chat_id + ',' + !s.enabled + ')">' + label + "</button></div>";
    }).join("");
  }
  // 阶段2：切换群开关（全局函数供 onclick 使用）。
  function toggleSwitch(chatId, enabled) {
    apiPost("/api/switch", { chat_id: chatId, enabled: enabled })
      .then(function () { showAction("已" + (enabled ? "开启" : "关闭") + "群 " + chatId + " 的自动下载"); refresh(); })
      .catch(function (err) { showAction(err.message, true); });
  }
  function reloadResolvers() {
    apiPost("/api/reload", null)
      .then(function (r) { showAction("解析站已重载：" + r.sites + " 个站点" + (r.degraded ? "（配置损坏，已保留旧配置）" : "")); refresh(); })
      .catch(function (err) { showAction(err.message, true); });
  }

  function renderResolvers(items) {
    var body = $("resolverBody");
    if (!items.length) { body.innerHTML = '<div class="empty">未配置解析站</div>'; return; }
    body.innerHTML = items.map(function (r) {
      return '<div class="kv"><span class="k" title="' + esc(r.base) + '">' + esc(r.base) + "</span>" +
        '<span class="v">P' + esc(r.priority) + "</span></div>";
    }).join("");
  }

  function refresh() {
    Promise.all([api("/api/health"), api("/api/stats"), api("/api/tasks"), api("/api/switches"), api("/api/resolvers")])
      .then(function (r) {
        var health = r[0], stats = r[1];
        $("statPending").textContent = stats.pending_count;
        $("statDone").textContent = stats.done_count;
        $("statFailed").textContent = stats.failed_count;
        $("statUptime").textContent = fmtUptime(health.uptime_secs);
        $("metaLine").textContent = "Telegram Downloader · v" + health.version + " · 只读";
        renderTasks(r[2]); renderSwitches(r[3]); renderResolvers(r[4]);
        setStatus("on", "已连接");
      })
      .catch(function (err) {
        setStatus("err", err.message || "连接失败");
        if (err.message === "token 无效") { logout(); }
      });
  }

  function start() {
    $("gate").hidden = true;
    $("dash").hidden = false;
    refresh();
    if (timer) clearInterval(timer);
    timer = setInterval(function () { if ($("autoRefresh").checked) refresh(); }, 5000);
  }
  function logout() {
    localStorage.removeItem(KEY);
    token = "";
    if (timer) { clearInterval(timer); timer = null; }
    $("dash").hidden = true;
    $("gate").hidden = false;
    $("gateErr").textContent = "";
    $("tokenInput").value = "";
    setStatus("", "未连接");
  }

  $("connectBtn").addEventListener("click", function () {
    var input = $("tokenInput").value.trim();
    if (!input) { $("gateErr").textContent = "请输入 token"; return; }
    token = input;
    api("/api/health").then(function () {
      localStorage.setItem(KEY, token);
      $("gateErr").textContent = "";
      start();
    }).catch(function () {
      $("gateErr").textContent = "连接失败：token 无效或服务未启动";
      token = "";
    });
  });
  $("tokenInput").addEventListener("keydown", function (e) { if (e.key === "Enter") $("connectBtn").click(); });
  $("refreshBtn").addEventListener("click", refresh);
  $("disconnectBtn").addEventListener("click", logout);
  $("reloadBtn").addEventListener("click", reloadResolvers);
  // onclick 内联调用需要全局可见。
  window.toggleSwitch = toggleSwitch;

  if (token) { start(); } else { $("gate").hidden = false; }

