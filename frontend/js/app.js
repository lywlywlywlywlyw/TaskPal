/* TaskPal 前端逻辑（原生 JS）
 * 在 mini-workbuddy 事件渲染骨架上的产品化重写：
 *  - 会话列表可点击（活跃会话回放缓冲区；历史会话经 /api/sessions/{id}/messages 回放）
 *  - 文本增量合并：连续 TEXT_BLOCK_DELTA 合并为一个段落，修复逐片换行
 *  - WorkBuddy 风格欢迎页 / 示例卡片 / 模态确认
 */
"use strict";

const $ = (id) => document.getElementById(id);

function esc(s) {
  return String(s ?? "").replace(/[&<>"']/g, (c) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  }[c]));
}

function hms(ts) {
  const d = ts ? new Date(ts * 1000) : new Date();
  const p = (n) => String(n).padStart(2, "0");
  return `${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}

const state = {
  sessionId: null,
  messages: [],        // { id, role, blocks: [], els: {} }
  tasks: [],
  stats: { calls: 0, tools: 0, inTok: 0, outTok: 0, cacheTok: 0, cost: 0, startAt: 0 },
  lastEventId: 0,
  streaming: false,
  connecting: false,
  stick: true,
  abort: null,
};

// 多会话并行：每个会话一份视图快照（消息、流式状态、续传位点）。
// 流式状态不再是全局布尔——会话 A 在跑不挡会话 B 发消息。
const sessionViews = new Map();   // sid -> { messages, tasks, stats, lastEventId, streaming, stick }

function saveView() {
  if (!state.sessionId) return;
  sessionViews.set(state.sessionId, {
    messages: state.messages,
    tasks: state.tasks,
    stats: state.stats,
    lastEventId: state.lastEventId,
    streaming: state.streaming,
    stick: state.stick,
  });
}

function loadView(sid) {
  const v = sessionViews.get(sid);
  if (v) {
    state.messages = v.messages;
    state.tasks = v.tasks;
    state.stats = v.stats;
    state.lastEventId = v.lastEventId;
    state.streaming = v.streaming;
    state.stick = v.stick;
    // 消息区 DOM 已被清空，缓存节点已分离，丢掉引用让 renderMessages 重建
    for (const msg of state.messages) {
      delete msg.el; delete msg.bubbleEl; delete msg.timelineEl;
      for (const b of msg.blocks) { delete b.el; delete b.pEl; delete b.bodyEl; }
    }
  } else {
    state.messages = [];
    state.tasks = [];
    state.stats = { calls: 0, tools: 0, inTok: 0, outTok: 0, cacheTok: 0, cost: 0, startAt: 0 };
    state.lastEventId = 0;
    state.streaming = false;
    state.stick = true;
  }
}
/* ================= SSE 客户端 ================= */

async function readStream(url, { onFrame, onOpen, signal }) {
  const res = await fetch(url, { signal, headers: { Accept: "text/event-stream" } });
  if (!res.ok || !res.body) throw new Error(`HTTP ${res.status}`);
  if (onOpen) onOpen();
  const reader = res.body.getReader();
  const decoder = new TextDecoder("utf-8");
  let buf = "";
  while (true) {
    const { value, done } = await reader.read();
    if (done) break;
    buf += decoder.decode(value, { stream: true });
    let idx;
    while ((idx = buf.indexOf("\n\n")) !== -1) {
      const raw = buf.slice(0, idx);
      buf = buf.slice(idx + 2);
      const frame = parseFrame(raw);
      if (frame) onFrame(frame);
    }
  }
}

function parseFrame(raw) {
  let id = null, event = "message", data = "";
  for (const line of raw.split("\n")) {
    if (!line || line.startsWith(":")) continue;
    const i = line.indexOf(":");
    const key = line.slice(0, i);
    const val = line.slice(i + 1).trimStart();
    if (key === "id") id = Number(val);
    else if (key === "event") event = val;
    else if (key === "data") data += val;
  }
  if (!data) return null;
  try { return { id, event, data: JSON.parse(data) }; } catch { return null; }
}

async function connect() {
  if (!state.sessionId) return;
  // 一个前端只保留一条 SSE：切会话时先掐断旧连接，旧会话由服务端后台任务
  // 继续跑、帧进缓冲区，回来时凭 lastEventId 续传，不丢事件。
  if (state.abort) state.abort.abort();
  const abort = new AbortController();
  state.abort = abort;
  setConn("busy", "连接中");
  try {
    while (!abort.signal.aborted) {
      try {
        await readStream(`/api/stream/${state.sessionId}?last_event_id=${state.lastEventId}`, {
          signal: abort.signal,
          onOpen: () => setConn("ok", "已连接"),
          onFrame: (frame) => {
            if (frame.id) state.lastEventId = frame.id;
            handle(frame.event, frame.data);
          },
        });
        break;
      } catch (err) {
        if (err.name === "AbortError" || abort.signal.aborted) break;
        setConn("off", "连接断开，3 秒后重连");
        await new Promise((r) => setTimeout(r, 3000));
      }
    }
  } catch (err) {
    if (!err || err.name !== "AbortError") throw err;
  }
}

/* ================= 事件 reducer ================= */

function lastMsg() { return state.messages[state.messages.length - 1]; }

function findByReply(replyId) {
  for (let i = state.messages.length - 1; i >= 0; i--) {
    if (state.messages[i].id === replyId) return state.messages[i];
  }
  return null;
}

// 连续文本增量合并：演示模型每个分片是独立 TextBlock（各带 block_id），
// 按 id 分段会导致每 8 字一个 <p> 的碎片换行。这里统一合并：
// 同一回合内，只要"最后一个块还是文本"就继续追加；出现工具/思考块才起新段。
function appendTextDelta(msg, _blockId, delta) {
  if (delta == null) return;
  let block = msg.blocks[msg.blocks.length - 1];
  if (!block || block.kind !== "text") {
    block = { key: `t${msg.blocks.length}`, kind: "text", text: "", ended: false };
    msg.blocks.push(block);
  }
  block.text += delta;
  renderText(msg, block);
}

function ensureBlock(msg, blockId, kind) {
  const key = blockId || `${kind}-${msg.blocks.length}`;
  let block = msg.blocks.find((b) => b.key === key);
  if (!block) {
    block = { key, kind, text: "" };
    msg.blocks.push(block);
  }
  return block;
}

function handle(type, d) {
  addLog(type, d);
  switch (type) {
    case "USER_MESSAGE": {
      const last = lastMsg();
      const same = last && last.role === "user" && last.blocks[0]?.text === d.text;
      if (!same) {
        state.messages.push({ id: `u-${Date.now()}`, role: "user", blocks: [{ key: "t", kind: "text", text: d.text }] });
        renderMessages();
      }
      break;
    }
    case "REPLY_START":
      state.streaming = true;
      state.stats.startAt = performance.now();
      state.messages.push({ id: d.reply_id, role: "assistant", blocks: [], els: {} });
      renderMessages();
      break;
    case "TEXT_BLOCK_DELTA": {
      const msg = findByReply(d.reply_id) || lastMsg();
      if (msg) appendTextDelta(msg, d.block_id, d.delta || "");
      break;
    }
    case "TEXT_BLOCK_END": {
      const msg = findByReply(d.reply_id) || lastMsg();
      if (msg) {
        // 块完结：按 id 收尾；无 id 时收尾最后一个开放文本块，后续文本起新段
        const block = (d.block_id && msg.blocks.find((b) => b.kind === "text" && b.key === d.block_id))
          || msg.blocks.filter((b) => b.kind === "text").pop();
        if (block) block.ended = true;
      }
      break;
    }
    case "THINKING_BLOCK_DELTA": {
      const msg = findByReply(d.reply_id) || lastMsg();
      if (!msg) break;
      const block = ensureBlock(msg, d.block_id, "thinking");
      block.text += d.delta || "";
      updateThinking(msg, block);
      break;
    }
    case "TOOL_CALL_START": {
      const msg = findByReply(d.reply_id) || lastMsg();
      if (!msg) break;
      const block = ensureBlock(msg, d.tool_call_id, "tool");
      block.name = d.tool_call_name;
      block.status = "running";
      block.input = "";
      block.output = "";
      block.startedAt = d.ts ? d.ts * 1000 : performance.now();
      renderTool(msg, block);
      state.stats.tools += 1;
      renderStats();
      break;
    }
    case "TOOL_RESULT_START": {
      const msg = findByReply(d.reply_id) || lastMsg();
      if (!msg) break;
      const existed = msg.blocks.some((b) => b.kind === "tool" && b.key === d.tool_call_id);
      const block = ensureBlock(msg, d.tool_call_id, "tool");
      block.name = d.tool_call_name || block.name;
      block.status = "running";
      if (!block.startedAt) block.startedAt = d.ts ? d.ts * 1000 : performance.now();
      renderTool(msg, block);
      if (!existed) { state.stats.tools += 1; renderStats(); }
      break;
    }
    case "TOOL_CALL_DELTA": {
      const msg = findByReply(d.reply_id) || lastMsg();
      if (!msg) break;
      const block = ensureBlock(msg, d.tool_call_id, "tool");
      block.input = (block.input || "") + (d.delta || "");
      renderTool(msg, block);
      break;
    }
    case "TOOL_RESULT_TEXT_DELTA": {
      const msg = findByReply(d.reply_id) || lastMsg();
      if (!msg) break;
      const block = ensureBlock(msg, d.tool_call_id, "tool");
      block.output = (block.output || "") + (d.delta || "");
      renderTool(msg, block);
      break;
    }
    case "TOOL_RESULT_END": {
      const msg = findByReply(d.reply_id) || lastMsg();
      if (!msg) break;
      const block = msg.blocks.find((b) => b.kind === "tool" && b.key === d.tool_call_id)
        || msg.blocks.find((b) => b.kind === "tool" && b.status === "running");
      if (block) {
        block.status = d.state === "error" ? "error" : "success";
        block.elapsed = (d.ts ? d.ts * 1000 : performance.now()) - block.startedAt;
        renderTool(msg, block);
        renderTimeline(msg);
      }
      break;
    }
    case "MODEL_CALL_END":
      state.stats.calls += 1;
      state.stats.inTok += d.input_tokens || 0;
      state.stats.outTok += d.output_tokens || 0;
      state.stats.cacheTok += d.cache_input_tokens || 0;
      renderStats();
      break;
    case "REQUIRE_USER_CONFIRM": {
      const msg = lastMsg();
      if (msg) msg.status = "waiting";
      openConfirm(d.tool_calls || []);
      break;
    }
    case "confirm_required":
      if (!pending) setStatus("等你确认");
      break;
    case "error": {
      const msg = lastMsg();
      if (msg) {
        msg.status = "error";
        msg.blocks.push({ kind: "notice", text: d.message, level: "error" });
        renderMessages();
      }
      closeConfirm();
      setStatus("出错了");
      break;
    }
    case "REPLY_END":
      state.streaming = false;
      closeConfirm();
      renderStats();
      if (d.finished_reason === "interrupted") {
        const msg = lastMsg();
        if (msg) {
          msg.blocks.push({ kind: "notice", level: "info", text: "回复已被中断，已生成部分保留在上下文中。" });
          renderMessages();
        }
        setStatus("已中断");
      } else {
        setStatus("");
      }
      unlockInput();
      break;
    case "done":
      state.streaming = false;
      refreshUsage();
      refreshTasks();
      closeConfirm();
      unlockInput();
      renderStats();
      refreshSessions();   // 新会话出现在列表里
      break;
    case "TASKS_UPDATED":
      // run_tasks 一执行就实时点亮右栏任务清单（不等 done）
      state.tasks = d.items || [];
      renderTasks(state.tasks);
      break;
  }
}

/* ================= 渲染 ================= */

// Markdown 渲染（仅助手消息）：marked 解析 + 白名单清洗防 XSS。
// 模型默认就输出 markdown，与其纠正模型不如前端正确渲染。
function sanitizeHtml(html) {
  const doc = new DOMParser().parseFromString(html, "text/html");
  const ALLOWED_TAGS = new Set([
    "p", "br", "hr", "h1", "h2", "h3", "h4", "h5", "h6",
    "ul", "ol", "li", "blockquote", "pre", "code",
    "strong", "em", "del", "s", "a", "img", "table", "thead",
    "tbody", "tr", "th", "td", "span", "input", "sup", "sub",
  ]);
  const drop = [];
  for (const node of doc.body.querySelectorAll("*")) {
    if (!ALLOWED_TAGS.has(node.tagName.toLowerCase())) { drop.push(node); continue; }
    for (const attr of [...node.attributes]) {
      const name = attr.name.toLowerCase();
      const val = attr.value;
      const safe =
        (node.tagName === "A" && name === "href" && /^(https?:|mailto:|#|\/)/i.test(val)) ||
        (node.tagName === "IMG" && name === "src" && /^(https?:|data:image\/)/i.test(val)) ||
        (node.tagName === "TH" || node.tagName === "TD") && name === "align" ||
        (node.tagName === "INPUT" && (name === "type" || name === "checked" || name === "disabled"));
      if (!safe || /^\s*javascript:/i.test(val)) node.removeAttribute(attr.name);
    }
    if (node.tagName === "A") { node.target = "_blank"; node.rel = "noopener noreferrer"; }
  }
  for (const node of drop) node.remove();
  return doc.body.innerHTML;
}

function renderMarkdown(text) {
  if (!window.marked) return esc(text);
  try {
    marked.setOptions({ gfm: true, breaks: true });
    return sanitizeHtml(marked.parse(text));
  } catch {
    return esc(text);   // 解析失败退回纯文本，不让消息消失
  }
}

// 代码块加上复制按钮
function enhanceCodeBlocks(container) {
  container.querySelectorAll("pre").forEach((pre) => {
    if (pre.parentElement.classList.contains("code-wrap")) return;
    const wrap = document.createElement("div");
    wrap.className = "code-wrap";
    pre.replaceWith(wrap);
    wrap.appendChild(pre);
    const btn = document.createElement("button");
    btn.className = "code-copy";
    btn.textContent = "复制";
    btn.onclick = async () => {
      try { await navigator.clipboard.writeText(pre.querySelector("code")?.innerText || pre.innerText); } catch { /* 无剪贴板权限就算了 */ }
      btn.textContent = "已复制";
      setTimeout(() => { btn.textContent = "复制"; }, 1200);
    };
    wrap.appendChild(btn);
  });
}

function renderMessages() {
  const box = $("messages");
  for (const msg of state.messages) {
    if (!msg.el) {
      const el = document.createElement("div");
      el.className = `msg ${msg.role}`;
      el.innerHTML = `<div class="wrap"><div class="who">${msg.role === "user" ? "你" : "TaskPal"}</div><div class="bubble"></div><div class="timeline"></div></div>`;
      msg.el = el;
      msg.bubbleEl = el.querySelector(".bubble");
      msg.timelineEl = el.querySelector(".timeline");
      box.appendChild(el);
    }
    for (const b of msg.blocks) {
      if (!b.el) buildBlockEl(msg, b);
    }
  }
  scrollToBottom();
}

function buildBlockEl(msg, block) {
  if (block.kind === "text") {
    const el = document.createElement("div");
    el.className = "block-text";
    const p = document.createElement("p");
    // 用户消息保持纯文本原样显示；助手消息按 markdown 渲染
    if (msg.role === "assistant") {
      el.classList.add("md");
      el.innerHTML = renderMarkdown(block.text);
      enhanceCodeBlocks(el);
    } else {
      p.textContent = block.text;
      el.appendChild(p);
    }
    block.el = el; block.pEl = p;
    msg.bubbleEl.appendChild(el);
  } else if (block.kind === "thinking") {
    const el = document.createElement("div");
    el.className = "block-thinking";
    el.innerHTML = `<div class="toggle">▸ 思考过程</div><div class="body"></div>`;
    el.querySelector(".toggle").onclick = () => {
      el.classList.toggle("open");
      el.querySelector(".toggle").textContent = (el.classList.contains("open") ? "▾" : "▸") + " 思考过程";
    };
    block.el = el; block.bodyEl = el.querySelector(".body");
    msg.bubbleEl.appendChild(el);
  } else if (block.kind === "tool") {
    renderTool(msg, block);
  } else if (block.kind === "notice") {
    const el = document.createElement("div");
    el.className = `notice ${block.level}`;
    el.textContent = block.text;
    block.el = el;
    msg.bubbleEl.appendChild(el);
  }
}

function renderText(msg, block) {
  if (!block.el) { buildBlockEl(msg, block); renderTimeline(msg); }
  if (msg.role === "assistant") {
    // 流式期间整块重渲染 markdown；收尾后加代码块复制按钮
    block.el.innerHTML = renderMarkdown(block.text);
    if (block.ended) enhanceCodeBlocks(block.el);
  } else {
    block.pEl.textContent = block.text;
  }
  scrollToBottom();
}

function updateThinking(msg, block) {
  if (!block.el) buildBlockEl(msg, block);
  block.bodyEl.textContent = block.text;
}

function formatArgs(block) {
  if (!block.input) return "";
  try {
    const obj = JSON.parse(block.input);
    return Object.entries(obj).map(([k, v]) => `${k}=${String(v).slice(0, 28)}`).join("  ");
  } catch {
    return String(block.input).slice(0, 40);
  }
}

function renderTool(msg, block) {
  if (!block.el) {
    const el = document.createElement("div");
    el.className = "tool-card";
    el.innerHTML = `<div class="hd"><span class="ic">▸</span><span class="name"></span><span class="args"></span><span class="st"></span></div><div class="bd"></div>`;
    el.querySelector(".hd").onclick = () => {
      el.classList.toggle("open");
      el.querySelector(".ic").textContent = el.classList.contains("open") ? "▾" : "▸";
    };
    block.el = el;
    msg.bubbleEl.appendChild(el);
  }
  const label = { running: "执行中", success: "完成", error: "失败" }[block.status] || "";
  block.el.querySelector(".name").textContent = block.name || "tool";
  block.el.querySelector(".args").textContent = formatArgs(block);
  const st = block.el.querySelector(".st");
  st.className = `st ${block.status || "running"}`;
  st.textContent = label;
  if (block.output) block.el.querySelector(".bd").textContent = block.output;
  scrollToBottom();
}

function renderTimeline(msg) {
  const tools = msg.blocks.filter((b) => b.kind === "tool");
  if (!msg.timelineEl) return;
  msg.timelineEl.innerHTML = tools.map((b) => {
    const cls = b.status === "running" ? "run" : b.status === "error" ? "bad" : "ok";
    const ic = b.status === "running" ? "◌" : b.status === "error" ? "✕" : "✓";
    const ms = b.elapsed ? `<span class="ms">${Math.round(b.elapsed)}ms</span>` : "";
    return `<span class="tl-item ${cls}"><span class="ic">${ic}</span>${esc(b.name || "tool")}${ms}</span>`;
  }).join("");
}

function scrollToBottom() {
  if (!state.stick) return;
  const box = $("messages");
  box.scrollTop = box.scrollHeight;
}

$("messages").addEventListener("scroll", () => {
  const box = $("messages");
  state.stick = box.scrollHeight - box.scrollTop - box.clientHeight < 40;
});

/* ================= 欢迎页 / 视图切换 ================= */

function showWelcome() {
  $("welcome").style.display = "flex";
  $("chat").hidden = true;
}

function showChat() {
  $("welcome").style.display = "none";
  $("chat").hidden = false;
}

document.querySelectorAll(".example").forEach((btn) => {
  btn.onclick = () => { $("input").value = btn.dataset.q; send(); };
});
document.querySelectorAll(".chip").forEach((c) => {
  c.onclick = () => {
    document.querySelectorAll(".chip").forEach((x) => x.classList.remove("active"));
    c.classList.add("active");
  };
});

/* ================= 输入与发送 ================= */

const input = $("input");
input.addEventListener("input", () => {
  input.style.height = "auto";
  input.style.height = Math.min(input.scrollHeight, 150) + "px";
});
input.addEventListener("keydown", (e) => {
  if (e.key === "Enter" && !e.shiftKey) { e.preventDefault(); send(); }
});
$("btn-send").onclick = send;

async function send() {
  const text = input.value.trim();
  if (!text) return;
  // 流式状态是会话级的：只有当前会话自己还在回复才拦，别的会话在跑不影响这里
  if (state.streaming) { setStatus("本会话上一条还没结束"); return; }
  showChat();
  // 没有会话时先创建（欢迎页直接发送的路径），带上选定的工作区
  if (!state.sessionId) {
    try {
      const ws = wsState.pending || wsState.defaultPath || null;
      const res = await fetch("/api/sessions", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(ws ? { workspace: ws } : {}),
      });
      const data = await res.json();
      state.sessionId = data.session_id;
      wsState.current = data.workspace || wsState.pending || "";
      renderWsChips();
      $("session-title").textContent = "新会话";
      refreshSessions();
      initModelSwitcher();   // 新会话回到 .env 默认模型，chip 同步
    } catch {
      setStatus("创建会话失败，请重试");
      return;
    }
  }
  state.messages.push({ id: `u-${Date.now()}`, role: "user", blocks: [{ key: "t", kind: "text", text }], els: {} });
  input.value = "";
  input.style.height = "auto";
  lockInput();
  state.stick = true;
  renderMessages();
  await fetch("/api/chat", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ session_id: state.sessionId, text }),
  });
  connect();
}

function lockInput() {
  $("btn-send").disabled = true;
  $("btn-stop").hidden = false;
}
function unlockInput() {
  $("btn-send").disabled = false;
  $("btn-stop").hidden = true;
  input.focus();
}

/* 中断 */
$("btn-stop").onclick = async () => {
  if (!state.sessionId) return;
  $("btn-stop").disabled = true;
  try {
    await fetch("/api/interrupt", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ session_id: state.sessionId }),
    });
    connect();
  } finally {
    $("btn-stop").disabled = false;
  }
};

/* 清屏（仅前端显示，不影响服务端上下文） */
$("btn-clear").onclick = () => {
  state.messages = [];
  $("messages").innerHTML = "";
};

/* ================= 会话 ================= */

async function newSession() {
  // 带上欢迎页选定的工作区
  const ws = wsState.pending || wsState.defaultPath || null;
  const res = await fetch("/api/sessions", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(ws ? { workspace: ws } : {}),
  });
  const data = await res.json();
  wsState.current = data.workspace || wsState.pending || "";
  renderWsChips();
  openLocal(data.session_id, "新会话");
  refreshSessions();
  connect();
}
$("btn-new").onclick = newSession;

function openLocal(sessionId, title) {
  saveView();          // 当前会话视图存档（含流式状态与续传位点）
  loadView(sessionId); // 恢复目标会话视图；没有快照就从零开始
  state.sessionId = sessionId;
  $("messages").innerHTML = "";
  $("session-title").textContent = title;
  renderStats();
  renderTasks(state.tasks);
  closeConfirm();      // 切走的会话若挂着确认弹窗，一并收起
  // 恢复/打开历史会话：权限显示回到全局默认（该会话没切换过）
  permState.current = null;
  renderPermMode();
  renderPermList();
  showChat();
  renderMessages();
  // 输入框状态跟随目标会话：它还在流式就保持锁定
  if (state.streaming) lockInput(); else unlockInput();
}

// 点击会话项：活跃会话直接连 SSE 回放缓冲区；历史会话拉 /messages 重放
async function openSession(sessionId) {
  if (sessionId === state.sessionId) { showChat(); return; }
  const item = await fetch(`/api/sessions/${sessionId}/messages`).then((r) => r.json()).catch(() => null);
  const hasView = sessionViews.has(sessionId);
  openLocal(sessionId, item?.title || sessionId);
  // 工作区 chip 跟随该会话
  wsState.current = item?.workspace || "";
  wsState.pending = wsState.current;
  renderWsChips();
  // 没有前端快照且会话非 live（服务重启过）才走落盘回放；
  // live 会话由 SSE 凭缓冲区整体回放，两份叠加会消息重复
  if (!hasView && !item?.live && item?.items?.length) {
    for (const m of item.items) {
      state.messages.push({ id: `r-${Math.random()}`, role: m.role, blocks: m.blocks.map((b, i) => ({ key: `b${i}`, ...b, ...(b.kind === "tool" ? { status: "success" } : {}) })) });
    }
    renderMessages();
  }
  connect();   // 活跃会话会从缓冲区补帧；历史会话只会收到心跳
  refreshSessions();
}

async function refreshSessions() {
  const res = await fetch("/api/sessions");
  const data = await res.json();
  const box = $("sessions");
  const items = data.items || [];
  if (!items.length) {
    box.innerHTML = '<div class="empty-hint" style="padding:10px">还没有会话</div>';
    return;
  }
  box.innerHTML = items.map((s) => `
    <div class="session-item ${s.session_id === state.sessionId ? "active" : ""}" data-sid="${esc(s.session_id)}">
      <div class="t">${esc(s.title || s.session_id)}</div>
      <div class="m">${s.live ? '<span class="live-dot"></span>' : ""}<span>${s.messages} 条消息${s.live ? " · 活跃" : ""}</span>
        <span class="btn-group">
          <button class="btn-act" data-act="rename" data-sid="${esc(s.session_id)}" title="重命名">✎</button>
          <button class="btn-act" data-act="export" data-sid="${esc(s.session_id)}" title="导出 Markdown">⇩</button>
          <button class="btn-act" data-act="del" data-sid="${esc(s.session_id)}" title="删除会话">✕</button>
        </span></div>
    </div>`).join("");
  box.querySelectorAll(".session-item").forEach((el) => {
    el.onclick = () => openSession(el.dataset.sid);
  });
  box.querySelectorAll(".btn-act").forEach((btn) => {
    btn.onclick = (ev) => {
      ev.stopPropagation();   // 不触发会话打开
      const sid = btn.dataset.sid;
      if (btn.dataset.act === "del") deleteSession(sid);
      else if (btn.dataset.act === "rename") renameSession(sid);
      else exportSession(sid);
    };
  });
}

async function renameSession(sessionId) {
  const item = (await fetch("/api/sessions").then((r) => r.json()).catch(() => ({ items: [] })))
    .items.find((s) => s.session_id === sessionId);
  const current = item?.title || "";
  const title = prompt("新的会话名称：", current);
  if (!title || !title.trim() || title.trim() === current) return;
  const res = await fetch(`/api/sessions/${sessionId}/rename`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ title: title.trim() }),
  });
  if (!res.ok) {
    alert("重命名失败：" + ((await res.json().catch(() => ({}))).detail || res.status));
    return;
  }
  if (sessionId === state.sessionId) $("session-title").textContent = title.trim();
  refreshSessions();
}

async function exportSession(sessionId) {
  const data = await fetch(`/api/sessions/${sessionId}/export`).then((r) => r.json()).catch(() => null);
  if (!data) { alert("导出失败"); return; }
  const blob = new Blob([data.markdown], { type: "text/markdown;charset=utf-8" });
  const a = document.createElement("a");
  a.href = URL.createObjectURL(blob);
  a.download = data.filename;
  a.click();
  URL.revokeObjectURL(a.href);
}

async function deleteSession(sessionId) {
  const item = (await fetch("/api/sessions").then((r) => r.json()).catch(() => ({ items: [] })))
    .items.find((s) => s.session_id === sessionId);
  const title = item?.title || sessionId;
  if (!confirm(`删除会话「${title}」？\n\n删除后不可恢复，工作区文件不受影响。`)) return;
  const res = await fetch(`/api/sessions/${sessionId}`, { method: "DELETE" });
  if (!res.ok) {
    const detail = (await res.json().catch(() => ({}))).detail || `HTTP ${res.status}`;
    alert(`删除失败：${detail}`);
    return;
  }
  if (sessionId === state.sessionId) showWelcome();
  refreshSessions();
}

/* 右栏设置卡：权限模式（会话级可切换） */
const permState = { modes: [], envMode: "default", current: null };

async function loadSettingsCard() {
  try {
    const [cfg, perms] = await Promise.all([
      fetch("/api/config").then((r) => r.json()),
      fetch("/api/permissions").then((r) => r.json()).catch(() => null),
    ]);
    permState.envMode = cfg.permission?.mode || "default";
    permState.modes = perms?.items || [
      { id: "readonly", name: "只读", desc: "只允许查看与搜索" },
      { id: "workspace", name: "仅工作区修改", desc: "文件读写自由，命令仍需确认" },
      { id: "default", name: "危险先确认", desc: "高危操作逐个弹窗确认" },
      { id: "full", name: "完全权限", desc: "一切放行，不再询问" },
    ];
    permState.current = null;   // 尚未按会话切换：跟随全局默认
    renderPermMode(cfg);
    renderPermList();
    const pm = document.getElementById("perm-model");
    if (pm) pm.textContent = cfg.model || "—";
  } catch { /* 忽略 */ }
}

function currentPermMode() {
  return permState.current || permState.envMode || "default";
}

const PERM_LABEL = {
  readonly: "只读（readonly）",
  workspace: "仅工作区修改（workspace）",
  default: "危险操作先确认（default）",
  full: "完全权限（full）",
};

function renderPermMode() {
  const el = document.getElementById("perm-mode");
  if (!el) return;
  const mode = currentPermMode();
  el.textContent = PERM_LABEL[mode] || mode;
  el.className = mode === "full" ? "warn" : "safe";
}

function renderPermList() {
  const list = document.getElementById("perm-list");
  if (!list) return;
  const active = currentPermMode();
  list.innerHTML = permState.modes.map((m) => {
    const isActive = m.id === active;
    const cls = m.id === "full" ? "p-item danger-mode" : "p-item";
    return `<button class="${cls} ${isActive ? "active" : ""}" data-mode="${esc(m.id)}" title="${esc(m.desc || "")}">
      <span class="p-name">${isActive ? '<span class="ck">✓</span> ' : ""}${esc(m.name)}</span>
      <span class="p-desc">${esc(m.desc || "")}</span>
    </button>`;
  }).join("");
  list.querySelectorAll(".p-item").forEach((btn) => {
    btn.onclick = () => switchPermission(btn.dataset.mode);
  });
}

async function switchPermission(mode) {
  if (!state.sessionId) {
    try {
      const res = await fetch("/api/sessions", { method: "POST" });
      const data = await res.json();
      state.sessionId = data.session_id;
      refreshSessions();
      initModelSwitcher();
    } catch { setStatus("创建会话失败"); return; }
  }
  if (state.streaming) { setStatus("本轮结束后再切换权限"); return; }
  try {
    const res = await fetch(`/api/sessions/${state.sessionId}/permission`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ mode }),
    });
    if (!res.ok) {
      const detail = (await res.json().catch(() => ({}))).detail || `HTTP ${res.status}`;
      setStatus("切换失败：" + detail);
      return;
    }
    permState.current = mode;
    renderPermMode();
    renderPermList();
    setStatus(`权限已切换：${PERM_LABEL[mode] || mode}`);
  } catch { setStatus("切换失败，请重试"); }
}

/* ================= 右栏 ================= */

async function refreshTasks() {
  if (!state.sessionId) return;
  try {
    const data = await fetch(`/api/tasks/${state.sessionId}`).then((r) => r.json());
    renderTasks(data.items || []);
  } catch { /* 忽略 */ }
}

function renderTasks(tasks) {
  const done = tasks.filter((t) => t.state === "completed").length;
  $("task-count").textContent = tasks.length ? `${done}/${tasks.length}` : 0;
  if (!tasks.length) {
    $("tasks").innerHTML = '<div class="empty-hint">暂无任务</div>';
    return;
  }
  $("tasks").innerHTML = tasks.map((t) => {
    const cls = t.state === "completed" ? "done" : t.state === "in_progress" ? "doing" : "";
    // 进行中的任务带旋转指示；完成带对勾；未开始空框
    const mark = t.state === "completed" ? "✓" : (t.state === "in_progress" ? '<span class="spin"></span>' : "");
    return `<div class="task ${cls}" title="${esc(t.state || "")}"><span class="box">${mark}</span><span class="sub">${esc(t.subject || "")}</span></div>`;
  }).join("");
}

async function refreshUsage() {
  if (!state.sessionId) return;
  try {
    const [sum, log] = await Promise.all([
      fetch(`/api/usage?session_id=${state.sessionId}`).then((r) => r.json()),
      fetch(`/api/usage/log?session_id=${state.sessionId}&limit=10`).then((r) => r.json()),
    ]);
    renderUsage(sum, log.items || []);
  } catch { /* 记账失败不影响聊天 */ }
}

function renderUsage(data, items) {
  const s = data.summary || {};
  state.stats.cost = s.cost || 0;
  $("cost-badge").textContent = `¥${(s.cost || 0).toFixed(4)}`;
  renderStats();
  const box = $("calls");
  $("call-count").textContent = items.length;
  if (!items.length) {
    box.innerHTML = '<div class="empty-hint">还没有记录</div>';
    return;
  }
  box.innerHTML = items.map((r) => {
    if (r.kind === "model_call") {
      return `<div class="row"><span class="t">${hms(r.ts)}</span>
        <span class="k">模型调用 <span class="m">${r.elapsed_ms}ms</span></span>
        <span class="v">${r.input_tokens}/${r.output_tokens} · ¥${(r.cost || 0).toFixed(5)}</span></div>`;
    }
    return `<div class="row ${r.state === "error" ? "bad" : ""}"><span class="t">${hms(r.ts)}</span>
      <span class="k">工具 ${esc(r.tool || "")} <span class="m">${r.elapsed_ms}ms</span></span>
      <span class="v">${r.state === "error" ? "失败" : "成功"}</span></div>`;
  }).join("");
}

function renderStats() {
  $("s-calls").textContent = state.stats.calls;
  $("s-tools").textContent = state.stats.tools;
  $("s-in").textContent = state.stats.inTok.toLocaleString();
  $("s-out").textContent = state.stats.outTok.toLocaleString();
  $("s-cache").textContent = state.stats.cacheTok.toLocaleString();
}

function setConn(kind, text) {
  $("conn").innerHTML = `<span class="dot ${kind === "ok" ? "" : kind === "busy" ? "busy" : "off"}"></span> ${text}`;
}
function setStatus(text) { $("status").textContent = text; }

function addLog(type, d) {
  let extra = "";
  if (d?.tool_call_name) extra = ` ${d.tool_call_name}`;
  else if (d?.delta) extra = ` +${String(d.delta).length} 字`;
  else if (d?.input_tokens) extra = ` ${d.input_tokens}/${d.output_tokens} tok`;
  const box = $("right-col") ? null : null;
  const logEl = document.querySelector(".col-right .panel-body .card:last-child .bd");
  if (!logEl) return;
  // 右栏"注入与事件"卡片未单独建 id，这里用固定容器
  let el = document.getElementById("event-log");
  if (!el) {
    const card = logEl.closest(".card");
    el = document.createElement("div");
    el.id = "event-log";
    el.className = "rows";
    el.style.cssText = "font-family:Consolas,monospace;font-size:10.5px;color:#9aa4b2;max-height:190px;overflow:auto;line-height:1.7;white-space:pre";
    card.appendChild(el);
  }
  el.textContent = `${hms()}  ${type}${extra}\n` + el.textContent;
}

/* ================= 确认 / 提问模态 ================= */

let pending = null;

function openConfirm(toolCalls) {
  pending = toolCalls[0];
  if (!pending) return;
  let args = {};
  try { args = JSON.parse(pending.input || "{}"); } catch { /* 忽略 */ }

  const isAsk = pending.name === "ask_user";
  const mask = $("modal-mask");
  const el = $("modal");
  setStatus(isAsk ? "等你回答" : "等你确认");

  if (isAsk) {
    const options = (args.options || []).map((o) => `<button class="opt" data-v="${esc(o)}">${esc(o)}</button>`).join("");
    el.innerHTML = `
      <div class="mh"><span class="tag ask">需要你回答</span></div>
      <div class="mb">
        <div class="question">${esc(args.question || "模型有一个问题")}</div>
        <div class="options">${options || '<div class="muted">直接打字回答吧</div>'}</div>
        <div class="free"><input id="free-answer" placeholder="也可以自己写一句"><button id="free-ok" class="primary">回答</button></div>
      </div>
      <div class="mf"><button id="c-deny">跳过这个问题</button></div>`;
  } else {
    el.innerHTML = `
      <div class="mh"><span class="tag danger">需要你确认</span><span class="tool">${esc(pending.name)}</span></div>
      <div class="mb">
        <pre class="args">${esc(JSON.stringify(args, null, 2))}</pre>
        <div class="why">这一步来自权限引擎的判定；确认后才会执行。</div>
      </div>
      <div class="mf">
        <button id="c-deny">拒绝</button>
        <button id="c-always">一直允许</button>
        <button id="c-allow" class="primary">允许一次</button>
      </div>`;
  }
  mask.hidden = false;

  if (isAsk) {
    el.querySelectorAll(".opt").forEach((btn) => {
      btn.onclick = () => sendConfirm("allow", { answer: btn.dataset.v });
    });
    el.querySelector("#free-ok").onclick = () => {
      const v = el.querySelector("#free-answer").value.trim();
      if (v) sendConfirm("allow", { answer: v });
    };
    el.querySelector("#c-deny").onclick = () => sendConfirm("deny");
  } else {
    el.querySelector("#c-allow").onclick = () => sendConfirm("allow");
    el.querySelector("#c-always").onclick = () => sendConfirm("always");
    el.querySelector("#c-deny").onclick = () => sendConfirm("deny");
  }
}

function closeConfirm() {
  $("modal-mask").hidden = true;
  pending = null;
}

async function sendConfirm(decision, extra) {
  if (!pending) return;
  const toolCallId = pending.id;
  closeConfirm();
  await fetch("/api/confirm", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ session_id: state.sessionId, tool_call_id: toolCallId, decision, input: extra || null }),
  });
  connect();
}

/* ================= 模型切换器 ================= */

const modelState = { catalog: [], envModel: "", mock: false, current: "" };

async function initModelSwitcher() {
  try {
    const [models, health] = await Promise.all([
      fetch("/api/models").then((r) => r.json()),
      fetch("/api/health").then((r) => r.json()),
    ]);
    modelState.catalog = models.items || [];
    modelState.envModel = models.env_model || "";
    modelState.mock = health.mock;
    // 当前生效模型：health 返回的是 .env 默认；演示模式标出来
    modelState.current = health.mock ? "taskpal-scripted" : (modelState.envModel || "");
    renderModelChip();
    renderModelMenu();
  } catch { /* 服务未连接时静默 */ }
}

function currentModelLabel() {
  if (modelState.mock) return "离线演示";
  const item = modelState.catalog.find((m) => m.id === modelState.current);
  if (item) return item.name;
  return modelState.current || "模型";
}

function renderModelChip() {
  $("model-chip-name").textContent = currentModelLabel();
}

function renderModelMenu() {
  const menu = $("model-menu");
  const items = [];
  items.push('<div class="m-head">切换模型（本会话生效）</div>');
  // 「默认」项：回到 .env 配置
  const defActive = !modelState.mock && modelState.current === modelState.envModel;
  items.push(
    `<button class="m-item ${defActive ? "active" : ""}" data-model="">
      <span class="m-name">${defActive ? '<span class="ck">✓</span> ' : ""}默认（.env）</span>
      <span class="m-desc">${esc(modelState.envModel || "—")}</span>
    </button>`
  );
  for (const m of modelState.catalog) {
    if (!m.id) continue;                       // 目录里的占位项跳过
    if (m.id === modelState.envModel) continue; // 与默认重复的不再列
    const active = !modelState.mock && modelState.current === m.id;
    items.push(
      `<button class="m-item ${active ? "active" : ""}" data-model="${esc(m.id)}">
        <span class="m-name">${active ? '<span class="ck">✓</span> ' : ""}${esc(m.name)}</span>
        <span class="m-desc">${esc(m.desc || "")}</span>
      </button>`
    );
  }
  if (modelState.mock) {
    items.push('<div class="m-head" style="padding-top:8px">离线演示模式没有可切换的真实模型；在 .env 填入 Key 后重启即可</div>');
  }
  menu.innerHTML = items.join("");
  menu.querySelectorAll(".m-item[data-model]").forEach((btn) => {
    btn.onclick = () => switchModel(btn.dataset.model);
  });
}

async function switchModel(modelId) {
  $("model-menu").hidden = true;
  if (!state.sessionId) {
    // 还没有会话：先建一个再切（切完即可发消息）
    try {
      const res = await fetch("/api/sessions", { method: "POST" });
      const data = await res.json();
      state.sessionId = data.session_id;
      refreshSessions();
    } catch { setStatus("创建会话失败"); return; }
  }
  try {
    const res = await fetch(`/api/sessions/${state.sessionId}/model`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ model: modelId }),
    });
    if (!res.ok) {
      const detail = (await res.json().catch(() => ({}))).detail || `HTTP ${res.status}`;
      setStatus("切换失败：" + detail);
      return;
    }
    const data = await res.json();
    modelState.current = data.model;
    renderModelChip();
    renderModelMenu();
    const pm = document.getElementById("perm-model");
    if (pm) pm.textContent = data.model;
    setStatus(`已切换到 ${data.model}`);
  } catch { setStatus("切换失败，请重试"); }
}

$("model-chip").onclick = (e) => {
  e.stopPropagation();
  const menu = $("model-menu");
  menu.hidden = !menu.hidden;
  if (!menu.hidden) renderModelMenu();
};
document.addEventListener("click", (e) => {
  const menu = $("model-menu");
  if (menu && !menu.hidden && !menu.contains(e.target)) menu.hidden = true;
});

/* ================= 工作区选择（对齐 DSH 的工作区机制） ================= */

const wsState = {
  items: [],          // [{path, name}]
  defaultPath: "",
  // 待用工作区：欢迎页选定、还没有会话时存这里；有会话时表示当前会话的工作区
  pending: null,
  current: "",
};

async function initWorkspaces() {
  try {
    const data = await fetch("/api/workspaces").then((r) => r.json());
    wsState.items = data.items || [];
    wsState.defaultPath = data.default || "";
    if (!wsState.pending && !wsState.current) wsState.pending = wsState.defaultPath;
    renderWsChips();
    renderWsMenus();
  } catch { /* 服务未连接时静默 */ }
}

function wsLabel(path) {
  if (!path) return "默认 workspace";
  const item = wsState.items.find((m) => m.path === path);
  return item ? item.name : (path.split(/[\\/]/).pop() || path);
}

function wsMenuItems(target) {
  const activePath = target === "pick" ? wsState.pending : wsState.current;
  const parts = [];
  for (const m of wsState.items) {
    const active = m.path === activePath;
    parts.push(
      `<button class="m-item ${active ? "active" : ""}" data-ws="${esc(m.path)}">
        <span class="m-name">${active ? '<span class="ck">✓</span> ' : ""}${esc(m.name)}${m.path === wsState.defaultPath ? ' <span class="m-desc">（默认）</span>' : ""}</span>
        <span class="m-desc">${esc(m.path)}</span>
      </button>`
    );
  }
  parts.push('<button class="m-add" data-add="1">＋ 添加工作区文件夹…</button>');
  return parts.join("");
}

function renderWsMenus() {
  for (const [menuId, target] of [["ws-pick-menu", "pick"], ["ws-menu", "session"]]) {
    const menu = $(menuId);
    if (!menu || menu.hidden) continue;
    menu.innerHTML = wsMenuItems(target);
    menu.querySelectorAll(".m-item[data-ws]").forEach((btn) => {
      btn.onclick = () => chooseWorkspace(target, btn.dataset.ws);
    });
    const add = menu.querySelector(".m-add");
    if (add) add.onclick = () => addWorkspace(target);
  }
}

function renderWsChips() {
  const pickName = $("ws-pick-name");
  const chipName = $("ws-chip-name");
  const showing = wsState.current || wsState.pending || wsState.defaultPath;
  if (pickName) pickName.textContent = wsLabel(showing);
  if (chipName) chipName.textContent = wsLabel(showing);
}

function chooseWorkspace(target, path) {
  if (target === "pick") {
    // 欢迎页：只是选定，创建会话时带上
    wsState.pending = path;
    $("ws-pick-menu").hidden = true;
    renderWsChips();
    renderWsMenus();
    return;
  }
  // 会话内：热切换（等本轮结束）
  switchSessionWorkspace(path);
  $("ws-menu").hidden = true;
}

async function addWorkspace(target) {
  const path = prompt("输入工作区文件夹的完整路径（必须是已存在的目录）：", "");
  if (!path || !path.trim()) return;
  try {
    const res = await fetch("/api/workspaces", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ path: path.trim() }),
    });
    if (!res.ok) {
      const detail = (await res.json().catch(() => ({}))).detail || `HTTP ${res.status}`;
      alert("添加失败：" + detail);
      return;
    }
    await initWorkspaces();
    // 添加后直接选中
    const data = await res.json();
    chooseWorkspace(target, data.path);
  } catch { alert("添加失败，请重试"); }
}

async function switchSessionWorkspace(path) {
  if (!state.sessionId) { wsState.pending = path; renderWsChips(); return; }
  if (state.streaming) { setStatus("本轮结束后再切换工作区"); return; }
  try {
    const res = await fetch(`/api/sessions/${state.sessionId}/workspace`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ workspace: path }),
    });
    if (!res.ok) {
      const detail = (await res.json().catch(() => ({}))).detail || `HTTP ${res.status}`;
      setStatus("切换失败：" + detail);
      return;
    }
    const data = await res.json();
    wsState.current = data.workspace;
    wsState.pending = data.workspace;
    renderWsChips();
    setStatus(`工作区已切换：${wsLabel(data.workspace)}`);
  } catch { setStatus("切换失败，请重试"); }
}

// chip 点击开合菜单
for (const [chipId, menuId] of [["ws-pick", "ws-pick-menu"], ["ws-chip", "ws-menu"]]) {
  const chip = $(chipId);
  const menu = $(menuId);
  if (!chip || !menu) continue;
  chip.onclick = (e) => {
    e.stopPropagation();
    menu.hidden = !menu.hidden;
    if (!menu.hidden) renderWsMenus();
  };
  menu.addEventListener("click", (e) => e.stopPropagation());
}
document.addEventListener("click", () => {
  for (const id of ["ws-pick-menu", "ws-menu"]) {
    const m = $(id);
    if (m) m.hidden = true;
  }
});

/* ================= 启动 ================= */

fetch("/api/health").then((r) => r.json()).then((info) => {
  $("model-info").textContent = info.mock ? `离线演示模型 · ${info.model}` : `模型：${info.model}`;
}).catch(() => {
  $("model-info").textContent = "服务未连接";
});

showWelcome();
refreshSessions();
loadSettingsCard();
initModelSwitcher();
