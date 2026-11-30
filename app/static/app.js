"use strict";

const POLL_MS = 900;

const PHASE_LABEL = {
  producing: "主容器运行中",
  awaiting_main: "已上传 · 等主容器退出",
  produced: "主容器成功 · 待上传",
  uploading: "上传中",
  retrying: "上传失败 · 可重传",
  published: "成功 · 可下载",
  main_failed: "主容器失败 · 可重跑",
};

const EVENT_KIND_LABEL = {
  submitted: "提交",
  "producer-dispatched": "主容器启动",
  produced: "生成文件",
  "main-exit": "主容器退出",
  "upload-start": "上传开始",
  "upload-done": "上传完成",
  "upload-failed": "上传失败",
  "upload-ignored": "忽略迟到结果",
  "upload-retry-requested": "请求重传",
  "upload-lease-expired": "上传租约过期",
  "timeout-started": "时限开始",
  "timeout-extended": "延期",
  "timeout-overdue": "超时",
  quarantine: "隔离失败文件",
  "staging-discarded": "丢弃暂存",
  state: "状态",
  publish: "发布",
  published: "已发布",
  "publish-failed": "发布失败",
  rerun: "重跑",
};

const $ = (sel, root = document) => root.querySelector(sel);
const $$ = (sel, root = document) => Array.from(root.querySelectorAll(sel));

const state = { runs: [], toastTimer: null, pending: new Set() };

function fmtBytes(n) {
  if (!n && n !== 0) return "—";
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KiB`;
  return `${(n / 1024 / 1024).toFixed(2)} MiB`;
}

function fmtSha(s) {
  return s ? s.slice(0, 12) + "…" : "—";
}

function fmtTime(iso) {
  if (!iso) return "—";
  // "2026-11-30T10:00:00Z" -> "11-30 10:00:00"
  return `${iso.slice(5, 10)} ${iso.slice(11, 19)}`;
}

function fmtDuration(seconds) {
  if (seconds === null || seconds === undefined) return "—";
  const s = Math.max(0, Math.round(seconds));
  if (s < 60) return `${s}s`;
  if (s < 3600) return `${Math.floor(s / 60)}m${String(s % 60).padStart(2, "0")}s`;
  return `${Math.floor(s / 3600)}h${String(Math.floor((s % 3600) / 60)).padStart(2, "0")}m`;
}

const TIMEOUT_STATUS = {
  pending: { label: "未开始", cls: "pending" },
  running: { label: "计时中", cls: "running" },
  timed_out: { label: "已超时", cls: "timed_out" },
  finished: { label: "已结束", cls: "finished" },
};

function toast(message, kind = "info") {
  let el = $(".toast");
  if (!el) {
    el = document.createElement("div");
    el.className = "toast";
    document.body.appendChild(el);
  }
  el.textContent = message;
  el.className = `toast show ${kind}`;
  clearTimeout(state.toastTimer);
  state.toastTimer = setTimeout(() => el.classList.remove("show"), 3600);
}

async function api(method, path, body) {
  const opts = { method, headers: { Accept: "application/json" } };
  if (body !== undefined) {
    opts.headers["Content-Type"] = "application/json";
    opts.body = JSON.stringify(body);
  }
  const resp = await fetch(path, opts);
  let data = null;
  try {
    data = await resp.json();
  } catch (_) {
    /* non-JSON error page */
  }
  if (!resp.ok) {
    const msg = (data && (data.error || data.reason)) || `HTTP ${resp.status}`;
    throw new Error(msg);
  }
  return data;
}

function setConnection(ok) {
  const el = $("#conn");
  el.textContent = ok ? "控制面在线" : "控制面离线";
  el.className = `status-pill ${ok ? "online" : "offline"}`;
}

function mainExitAction(run) {
  // Only offer the manual exit once the file is already delivered and the run
  // is just waiting on the main container. Clicking earlier would mean "exited
  // without a complete file", which is correctly treated as a failure.
  if (run.phase === "awaiting_main") {
    return { action: "exit", label: "让主容器现在退出" };
  }
  return null;
}

function renderActions(run, box) {
  box.innerHTML = "";
  const add = (label, handler, extra = "") => {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = `small ${extra}`;
    btn.textContent = label;
    btn.addEventListener("click", async () => {
      btn.disabled = true;
      try {
        await handler(btn);
      } catch (err) {
        toast(err.message || String(err), "error");
      } finally {
        btn.disabled = false;
      }
    });
    box.appendChild(btn);
  };

  if (run.downloadable && run.download_url) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "small primary";
    btn.textContent = `下载 ${run.download_name || "文件"}`;
    btn.addEventListener("click", () => window.location.assign(run.download_url));
    box.appendChild(btn);
  }

  if (run.can_retry_upload) {
    add("重传原文件", async () => {
      await api("POST", `/api/runs/${run.run_id}/retry-upload`);
      toast("已安排重传原始文件", "ok");
      await refresh();
    });
  }

  if (run.can_rerun) {
    add("重跑", async () => {
      await api("POST", `/api/runs/${run.run_id}/rerun`);
      toast("已启动新一轮尝试", "ok");
      await refresh();
    }, "primary");
  }

  const manual = mainExitAction(run);
  if (manual) {
    add(manual.label, async () => {
      const code = Number(run.plan && run.plan.main_exit_code) || 0;
      await api("POST", `/api/runs/${run.run_id}/main-exit`, { exit_code: code });
      toast("已安排主容器退出", "ok");
      await refresh();
    });
  }
}

function renderTimeouts(box, run) {
  const t = run.timeouts;
  if (!t) {
    box.innerHTML = "";
    return;
  }
  box.innerHTML = "";

  const head = document.createElement("div");
  head.className = "timeout-head";
  head.textContent = `第 ${t.attempt} 轮时限`;
  box.appendChild(head);

  const sides = [
    ["main", "主容器"],
    ["sidecar", "边车"],
  ];
  for (const [key, label] of sides) {
    const side = t[key];
    const status = TIMEOUT_STATUS[side.status] || { label: side.status, cls: "pending" };
    const row = document.createElement("div");
    row.className = `timeout-row ${status.cls}`;

    const title = document.createElement("div");
    title.className = "timeout-title";
    title.innerHTML =
      `<span class="side">${label}</span>` +
      `<span class="tstate ${status.cls}">${status.label}</span>` +
      `<span class="limit">时限 <b>${fmtDuration(side.timeout_s)}</b></span>`;
    row.appendChild(title);

    const detail = document.createElement("div");
    detail.className = "timeout-detail";
    const bits = [];
    bits.push(`起 ${fmtTime(side.started)}`);
    bits.push(`止 ${fmtTime(side.deadline)}`);
    if (side.status === "running") bits.push(`剩余 ${fmtDuration(side.remaining_s)}`);
    if (side.finished_at) bits.push(`结束于 ${fmtTime(side.finished_at)}`);
    if (side.extension_s) bits.push(`已延时 ${fmtDuration(side.extension_s)}`);
    detail.textContent = bits.join(" · ");
    row.appendChild(detail);

    if (side.spans && side.spans.length) {
      const spans = document.createElement("ol");
      spans.className = "spans";
      side.spans.forEach((span, idx) => {
        const li = document.createElement("li");
        // A span that has no end but whose clock has stopped (the side later
        // succeeded/failed) was an overrun that was never extended.
        const stillOpen =
          span.open && (side.status === "timed_out" || side.status === "running");
        li.className = stillOpen ? "open" : "";
        li.textContent =
          `第 ${idx + 1} 段：${fmtTime(span.started)} → ` +
          `${span.open ? (stillOpen ? "至今未结束" : "随本轮结束") : fmtTime(span.ended)}` +
          `（截止 ${fmtTime(span.deadline)}）`;
        spans.appendChild(li);
      });
      row.appendChild(spans);
    }

    const canExtend = side.status === "running" || side.status === "timed_out";
    if (canExtend) {
      const ext = document.createElement("div");
      ext.className = "extend";
      const input = document.createElement("input");
      input.type = "number";
      input.min = "1";
      input.step = "1";
      input.value = "60";
      input.setAttribute("aria-label", `${label}延期秒数`);
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "small";
      btn.textContent = "延期（秒）";
      btn.addEventListener("click", async () => {
        const seconds = Number(input.value);
        if (!seconds || seconds <= 0) {
          toast("延期秒数需为正数", "error");
          return;
        }
        btn.disabled = true;
        try {
          const res = await api("POST", `/api/runs/${run.run_id}/timeout/extend`, {
            side: key,
            seconds,
          });
          toast(
            res && res.timed_out
              ? `${label}时限已加 ${seconds} 秒，仍未到期`
              : `${label}时限已延长 ${seconds} 秒`,
            res && res.timed_out ? "error" : "ok"
          );
          await refresh();
        } catch (err) {
          toast(err.message || String(err), "error");
        } finally {
          btn.disabled = false;
        }
      });
      ext.append(btn, input);
      row.appendChild(ext);
    }
    box.appendChild(row);
  }
}

function renderHistory(details, run) {
  const body = $(".history-body", details);
  if (!run.history || !run.history.length) {
    details.hidden = true;
    return;
  }
  details.hidden = false;
  body.innerHTML = "";
  for (const attempt of run.history.slice().reverse()) {
    const card = document.createElement("div");
    card.className = "history-attempt";
    const t = attempt.timeouts || {};
    const timed = Boolean((t.main && t.main.spans && t.main.spans.length) ||
      (t.sidecar && t.sidecar.spans && t.sidecar.spans.length));
    const title = document.createElement("div");
    title.className = "history-title";
    title.textContent =
      `第 ${attempt.attempt} 轮 · ${attempt.phase} · 退出码 ${attempt.main_exit_code}` +
      `${timed ? " · 有超时记录" : ""}` +
      `${attempt.published_sha256 ? " · 已发布" : ""}`;
    card.appendChild(title);
    for (const [key, label] of [["main", "主容器"], ["sidecar", "边车"]]) {
      const side = t[key];
      if (!side) continue;
      const line = document.createElement("div");
      line.className = "history-line";
      const parts = [`${label}时限 ${fmtDuration(side.timeout_s)}`];
      if (side.spans && side.spans.length) {
        parts.push(
          side.spans
            .map(
              (span) =>
                `${fmtTime(span.started)}→${span.open ? "未结束" : fmtTime(span.ended)}`
            )
            .join("，")
        );
      } else {
        parts.push("无超时");
      }
      line.textContent = parts.join(" · ");
      card.appendChild(line);
    }
    body.appendChild(card);
  }
}

function renderRun(run) {
  const tpl = $("#run-template").content.firstElementChild.cloneNode(true);
  tpl.dataset.phase = run.phase;
  $(".run-id", tpl).textContent = run.run_id;
  $(".run-file", tpl).textContent = run.filename;

  const badge = $(".badge", tpl);
  badge.textContent = PHASE_LABEL[run.phase] || run.phase;
  badge.classList.add(run.phase);

  const meta = $(".run-meta", tpl);
  const bits = [];
  bits.push(`<span>第 <b>${run.attempt}</b> 轮</span>`);
  bits.push(`<span>主容器退出码 <b>${run.main_exit_code ?? "—"}</b></span>`);
  bits.push(`<span>上传次数 <b>${run.upload_attempts}</b></span>`);
  if (run.has_timeout_record) bits.push('<span class="timeout-flag">本轮/历史有超时记录</span>');
  if (run.produced_bytes) {
    bits.push(`<span>文件 <b>${fmtBytes(run.produced_bytes)}</b></span>`);
    bits.push(`<span>sha256 <b>${fmtSha(run.produced_sha256)}</b></span>`);
  }
  if (run.published_at) bits.push(`<span>发布于 <b>${run.published_at}</b></span>`);
  meta.innerHTML = bits.join("");
  if (run.last_upload_error) {
    const err = document.createElement("div");
    err.className = "error-line";
    err.textContent = `最近错误：${run.last_upload_error}`;
    meta.appendChild(err);
  }

  renderTimeouts($(".timeout-box", tpl), run);
  renderHistory($(".run-history", tpl), run);

  const actions = $(".run-actions", tpl);
  renderActions(run, actions);

  const log = $(".run-log ol", tpl);
  for (const ev of run.events.slice().reverse()) {
    const li = document.createElement("li");
    li.dataset.kind = ev.kind;
    const at = document.createElement("span");
    at.className = "at";
    at.textContent = ev.at.slice(11, 19);
    const kind = document.createElement("span");
    kind.className = "kind";
    kind.textContent = `[${EVENT_KIND_LABEL[ev.kind] || ev.kind}]`;
    li.append(at, kind, document.createTextNode(" " + ev.detail));
    log.appendChild(li);
  }

  return tpl;
}

function renderRuns() {
  const box = $("#runs");
  if (!state.runs.length) {
    box.innerHTML = '<p class="empty">还没有运行记录。</p>';
    return;
  }
  const frag = document.createDocumentFragment();
  for (const run of state.runs) frag.appendChild(renderRun(run));
  box.replaceChildren(frag);
}

async function refresh() {
  try {
    const data = await api("GET", "/api/runs");
    state.runs = data.runs || [];
    setConnection(true);
    renderRuns();
  } catch (err) {
    setConnection(false);
    console.error(err);
  }
}

$("#create-form").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  const form = ev.currentTarget;
  const fd = new FormData(form);
  const body = {
    filename: fd.get("filename") || "reconciliation.csv",
    lines: Number(fd.get("lines") || 400),
    order: fd.get("order"),
    main_delay: Number(fd.get("main_delay") || 0),
    upload_delay: Number(fd.get("upload_delay") || 0),
    main_exit_code: Number(fd.get("main_exit_code") || 0),
    upload_fail_once: fd.get("upload_fail_once") === "on",
    main_timeout_s: Number(fd.get("main_timeout_s") || 300),
    sidecar_timeout_s: Number(fd.get("sidecar_timeout_s") || 180),
  };
  const btn = $("button[type=submit]", form);
  btn.disabled = true;
  try {
    await api("POST", "/api/runs", body);
    toast("Job 已启动", "ok");
    await refresh();
  } catch (err) {
    toast(err.message || String(err), "error");
  } finally {
    btn.disabled = false;
  }
});

$("#refresh").addEventListener("click", refresh);

refresh();
setInterval(refresh, POLL_MS);
