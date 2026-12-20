"""TaskPal 服务端：自研引擎装配 + FastAPI 路由 + SSE + 持久化。

架构：harness.engine（自研 OpenAI 循环）+ runtime.Session（SSE）+ persistence（落盘）。
事件协议与 mini-workbuddy 时代对齐，前端零改动。

启动请用 backend/app/main.py（uv run taskpal）。
"""

import asyncio
import json
import os
import pathlib
import time
import uuid
from contextlib import asynccontextmanager
from typing import Any, AsyncGenerator

from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from .fake_model import ScriptedModel
from .harness.engine import ConfirmResult, HarnessEngine
from .harness.model_client import OpenAICompatClient
from .harness.tools import Toolset
from .persistence import JsonStateStore
from .runtime import Registry, Session
from .settings import load_settings
from .telemetry import PRICE_IN, PRICE_OUT, Recorder, UsageLog

load_dotenv(override=True)

API_KEY = os.getenv("OPENAI_API_KEY", "")
BASE_URL = os.getenv("OPENAI_BASE_URL", "")
MODEL_NAME = os.getenv("OPENAI_MODEL", "gpt-4o-mini")
HEARTBEAT = float(os.getenv("SSE_HEARTBEAT", "15"))

# 应用配置（config.yaml + .env 合并，模块加载时读一次）
APP_CFG: dict[str, Any] = load_settings()

# 项目根目录：backend/app/server.py 向上三级
PROJECT_ROOT = pathlib.Path(__file__).resolve().parents[2]

# 默认工作目录（工具的读写边界）；每个会话可指定自己的工作区
DEFAULT_SANDBOX = str(PROJECT_ROOT / "workspace")
os.makedirs(DEFAULT_SANDBOX, exist_ok=True)
SANDBOX = DEFAULT_SANDBOX   # 兼容旧引用（系统提示词模板等）

# 工作区最近列表：记录在 data/workspaces.json（DSH 的"工作区"侧栏对应物）
WORKSPACES_FILE = PROJECT_ROOT / "data" / "workspaces.json"


def _load_workspace_recents() -> list[str]:
    try:
        with open(WORKSPACES_FILE, encoding="utf-8") as f:
            recents = json.load(f)
        return [r for r in recents if isinstance(r, str)]
    except (OSError, json.JSONDecodeError):
        return [DEFAULT_SANDBOX]


def _save_workspace_recents(recents: list[str]) -> None:
    try:
        WORKSPACES_FILE.parent.mkdir(parents=True, exist_ok=True)
        with open(WORKSPACES_FILE, "w", encoding="utf-8") as f:
            json.dump(recents, f, ensure_ascii=False, indent=2)
    except OSError:
        pass


def _register_workspace(path: str) -> str:
    """登记一个工作区路径（去重置顶），返回规范化后的绝对路径。"""
    p = str(pathlib.Path(path).resolve())
    recents = _load_workspace_recents()
    recents = [p] + [r for r in recents if r != p]
    _save_workspace_recents(recents[:10])
    return p


def _valid_workspace(path: str) -> str | None:
    """校验工作区路径：必须存在且是目录。"""
    try:
        p = pathlib.Path(path).resolve()
    except OSError:
        return None
    if not p.is_dir():
        return None
    return str(p)


def _workspace_dir(session_id: str) -> str:
    """一个会话的私有数据目录（持久化按工作区分桶，互不串）。"""
    return str(STORE_ROOT / "by-workspace" / session_id)

# 会话持久化目录
STORE_ROOT = PROJECT_ROOT / "data" / "sessions"
state_store = JsonStateStore(STORE_ROOT)

# 记账：SSE 帧里本来就带着 token 用量，醒一次记一笔
usage_log = UsageLog(PROJECT_ROOT / "data" / "logs" / "usage.jsonl")
recorder = Recorder(usage_log)

AGENT_CFG = APP_CFG.get("agent", {})
PERMISSION_MODE = (APP_CFG.get("permission", {}).get("mode") or "default").lower()
TOOL_CFG = APP_CFG.get("tools", {})


def is_mock() -> bool:
    """未配置密钥时自动落入离线演示模式。"""
    return os.getenv("MOCK") == "1" or not API_KEY


def build_model(model_override: str | None = None) -> Any:
    """模型客户端：没 Key 用演示模型，有 Key 用 OpenAI 兼容端点。

    model_override: 会话级切换的模型名（None = 跟随 .env 的 OPENAI_MODEL）。
    """
    if is_mock():
        return ScriptedModel()
    return OpenAICompatClient(
        api_key=API_KEY,
        base_url=BASE_URL,
        model=model_override or MODEL_NAME,
        temperature=float(AGENT_CFG.get("temperature", 0.7)),
        max_tokens=int(AGENT_CFG.get("max_tokens", 4096)),
    )


def build_system_prompt(workspace: str | None = None) -> str:
    agent_name = AGENT_CFG.get("name") or "TaskPal"
    custom = (AGENT_CFG.get("system_prompt") or "").strip()
    if custom:
        return custom
    ws = workspace or SANDBOX
    return (
        f"你是 {agent_name}，一个本地 AI 工作助手，帮用户处理日常工作：写文件、整理信息、"
        "拆解并完成任务清单、执行终端命令。短答即可，动手做比说得多更重要。\n"
        f"工作约定：\n"
        f"- 所有文件一律在工作区 {ws} 内读写（工具自动限定，越界会被拒绝）\n"
        f"- 两步以上的任务先用 run_tasks 建任务清单，做完一项更新一项\n"
        f"- 文件修改遵守读改门禁：edit_file 前必须 read_file，覆盖已有文件要先完整读过并传 overwrite=true\n"
        f"- 信息不足或需要用户在几个方案里挑一个时，调用 ask_user 提问，不要自己猜\n"
        f"- run_command / ask_user / run_subagent 需要用户确认，被拒绝时不要原样重试\n"
        f"- 可分离的子任务用 run_subagent 分派（explore_agent 只读探查 / coding_agent 写码 / planning_agent 出方案）"
    )


def build_engine(
    session_id: str,
    messages: list[dict[str, Any]] | None = None,
    permission_mode: str | None = None,
    workspace: str | None = None,
) -> HarnessEngine:
    """装配一个引擎：模型客户端 + 工具集 + 系统提示词。

    permission_mode: None = 跟随 config.yaml / 环境变量的全局默认。
    workspace: 会话工作目录；None = 项目根的 workspace/。
    """
    ws = _valid_workspace(workspace) if workspace else None
    sandbox = ws or DEFAULT_SANDBOX
    os.makedirs(sandbox, exist_ok=True)
    toolset = Toolset(
        pathlib.Path(sandbox),
        max_read_size=int(TOOL_CFG.get("max_read_size", 512_000)),
        read_limit=int(TOOL_CFG.get("read_limit", 60_000)),
        bash_limit=int(TOOL_CFG.get("bash_limit", 30_000)),
        max_hits=int(TOOL_CFG.get("max_hits", 200)),
        clip_limit=int(TOOL_CFG.get("clip_limit", 40_000)),
        diff_echo_lines=int(TOOL_CFG.get("diff_echo_lines", 40)),
        shell_timeout=int(APP_CFG.get("shell", {}).get("timeout", 60)),
        track_files=bool(TOOL_CFG.get("track_files", True)),
        subagent_factory=make_subagent_factory(session_id, sandbox),
    )
    engine = HarnessEngine(
        client=build_model(),
        toolset=toolset,
        system_prompt=build_system_prompt(sandbox),
        max_turns=int(AGENT_CFG.get("max_turns", 50)),
        compact_limit=int(AGENT_CFG.get("compact_limit", 60_000)),
        recent_keep=int(AGENT_CFG.get("recent_keep", 16)),
        retry_max=int(APP_CFG.get("retry", {}).get("max", 4)),
        retry_base=float(APP_CFG.get("retry", {}).get("base", 2.0)),
        history_dir=PROJECT_ROOT / "data" / "compact-history",
        session_id=session_id,
        permission_mode=permission_mode or PERMISSION_MODE,
    )
    if messages:
        engine.set_messages(messages)
    return engine


def make_subagent_factory(parent_session_id: str, workspace: str | None = None):
    """子代理工厂：一个裁剪过的引擎（只读或读写工具子集，不向人确认，继承父会话工作区）。"""
    SUBAGENT_TABLE = {
        "explore_agent": {"tools": {"glob_file", "grep_file", "read_file"}, "prompt": "只读不写，给出简明的探查结论。"},
        "coding_agent": {"tools": {"glob_file", "grep_file", "read_file", "write_file", "edit_file"}, "prompt": "先摸清现状再落实改动，汇报改了哪些文件。"},
        "planning_agent": {"tools": {"glob_file", "grep_file", "read_file", "write_file", "edit_file"}, "prompt": "读现状后把方案写成 markdown 保存到工作区，回报路径与要点。"},
    }

    async def factory(agent_type: str, task_description: str, prompt: str) -> str:
        cfg = SUBAGENT_TABLE.get(agent_type)
        if cfg is None:
            raise ValueError(f"未知子代理类型: {agent_type}")
        parent_toolset = Toolset(pathlib.Path(workspace or DEFAULT_SANDBOX), track_files=False, shell_timeout=60)
        allowed = {t.name: t for t in parent_toolset.tools if t.name in cfg["tools"]}
        parent_toolset.tools = list(allowed.values())
        sub_engine = HarnessEngine(
            client=build_model(),
            toolset=parent_toolset,
            system_prompt=(
                f"你是 TaskPal 的子代理-{agent_type}，职责：{cfg['prompt']} "
                "最后用一段话汇报结果。"
            ),
            max_turns=20,
            session_id=f"{parent_session_id}-sub",
        )
        sub_engine.append_user(f"任务：{task_description}\n\n指令：{prompt}")
        parts: list[str] = []
        async for event in sub_engine.reply_stream(None, resumed=True):
            if event.type == "TEXT_BLOCK_DELTA":
                parts.append(str(event.data.get("delta") or ""))
        return "".join(parts).strip() or "（子代理未产生文本报告）"

    return factory


def _persist_state(session: Session) -> None:
    """每轮结束（含确认挂起）把会话状态落盘，重启后可回放。"""
    try:
        state_store.save(
            session.session_id,
            session.engine.messages,
            tasks=session.engine.toolset.tasks,
            title=session.title,
            workspace=str(getattr(session, "workspace", "") or ""),
        )
    except Exception as error:  # noqa: BLE001
        print(f"[persistence] 落盘失败: {error}")


def _observe(session_id: str, event_type: str, data: dict[str, Any]) -> None:
    try:
        recorder.observe(event_type, data, session_id)
    except Exception as error:  # noqa: BLE001
        print(f"[telemetry] 记账失败 {event_type}: {error}")


class UsageSession(Session):
    """记账版会话：每发出一帧，顺手记一笔（记的信息本来就在事件里）。"""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.workspace: pathlib.Path = pathlib.Path(DEFAULT_SANDBOX)   # 创建/恢复时被覆盖

    def _emit(self, event_type: str, data: dict[str, Any]) -> None:
        super()._emit(event_type, data)
        if event_type in ("MODEL_CALL_START", "MODEL_CALL_END", "TOOL_CALL_START", "TOOL_RESULT_START", "TOOL_RESULT_END"):
            _observe(self.session_id, event_type, data)


class UsageRegistry(Registry):
    """会话注册表：创建/恢复都装配完整引擎，每轮结束自动落盘。"""

    async def create(self, workspace: str | None = None) -> UsageSession:
        session_id = uuid.uuid4().hex[:12]
        engine = build_engine(session_id, workspace=workspace)
        session = UsageSession(session_id, engine, on_finish=_persist_state)
        session.workspace = engine.toolset.guard.workspace
        if workspace:
            _register_workspace(str(session.workspace))
        self.sessions[session_id] = session
        return session

    async def restore(self, session_id: str) -> UsageSession | None:
        """从磁盘恢复一个历史会话；状态文件缺失或损坏按不存在处理。"""
        payload = state_store.load(session_id)
        if payload is None:
            return None
        try:
            engine = build_engine(session_id, payload.get("messages") or [], workspace=payload.get("workspace"))
            engine.toolset.tasks = payload.get("tasks") or []
        except Exception:
            return None
        session = UsageSession(session_id, engine, on_finish=_persist_state)
        session.title = state_store._guess_title(payload.get("messages") or [])
        session.workspace = engine.toolset.guard.workspace
        self.sessions[session_id] = session
        return session


registry = UsageRegistry()


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncGenerator[None, None]:
    yield


app = FastAPI(title="TaskPal", description="轻量化本地 AI 工作助手", version="0.3.0", lifespan=lifespan)


# ---------------------------------------------------------------------------
# 请求体
# ---------------------------------------------------------------------------
class ChatRequest(BaseModel):
    session_id: str
    text: str


class ConfirmRequest(BaseModel):
    session_id: str
    tool_call_id: str
    decision: str = "allow"            # allow / deny
    input: dict[str, Any] | None = None  # 用户改过的参数；ask_user 的答案放这里


async def _get(session_id: str) -> UsageSession:
    """取会话；内存中没有时尝试从磁盘恢复（重启后回放历史会话）。"""
    session = registry.get(session_id)
    if session is None:
        session = await registry.restore(session_id)
    if session is None:
        raise HTTPException(status_code=404, detail="会话不存在")
    return session


# ---------------------------------------------------------------------------
# 路由
# ---------------------------------------------------------------------------
@app.get("/api/health")
async def health() -> dict[str, Any]:
    """健康检查：同时暴露模型与演示模式信息，便于前端展示。"""
    return {
        "status": "ok",
        "app": "TaskPal",
        "mock": is_mock(),
        "model": "taskpal-scripted" if is_mock() else MODEL_NAME,
    }


@app.get("/api/config")
async def config_view() -> dict[str, Any]:
    """配置摘要（不回显密钥明文）。"""
    return {
        "model": MODEL_NAME,
        "base_url": BASE_URL,
        "has_key": bool(API_KEY),
        "mock": is_mock(),
        "price": {"in": PRICE_IN, "out": PRICE_OUT},
        "workspace": SANDBOX,
        "permission": {"mode": PERMISSION_MODE},
        "agent_name": AGENT_CFG.get("name", "TaskPal"),
    }


@app.get("/api/models")
async def list_models() -> dict[str, Any]:
    """模型目录（前端切换器用）。env_model = .env 的默认模型。"""
    catalog = [
        {"id": m.get("id") or "", "name": m.get("name") or m.get("id") or MODEL_NAME, "desc": m.get("desc", "")}
        for m in APP_CFG.get("models", {}).get("catalog", [])
        if m.get("id") or m.get("name")
    ]
    return {"env_model": MODEL_NAME, "mock": is_mock(), "items": catalog}


# 权限模式目录（会话级切换，语义对齐 DSH）：
#   readonly   只读：只放行读类工具，写/执行/子代理直接拒绝
#   workspace  仅工作区修改：文件读写放行，命令/子代理仍要确认
#   default    危险先确认：高危工具逐个弹窗（默认，对齐 config.yaml 的 permission.mode）
#   full       完全权限：一切放行，不再弹确认
PERMISSION_MODES = [
    {"id": "readonly", "name": "只读", "desc": "只允许查看与搜索，任何写入/执行都被拒绝"},
    {"id": "workspace", "name": "仅工作区修改", "desc": "文件读写自由，命令与子代理仍需确认"},
    {"id": "default", "name": "危险先确认", "desc": "高危操作逐个弹窗确认（推荐）"},
    {"id": "full", "name": "完全权限", "desc": "一切放行，不再询问（慎用）"},
]


@app.get("/api/permissions")
async def list_permissions() -> dict[str, Any]:
    """权限模式目录 + 当前全局默认。"""
    return {"env_mode": PERMISSION_MODE, "items": PERMISSION_MODES}


class SwitchPermissionRequest(BaseModel):
    mode: str  # readonly / workspace / default / full


@app.post("/api/sessions/{session_id}/permission")
async def switch_permission(session_id: str, body: SwitchPermissionRequest) -> dict[str, Any]:
    """会话级切换权限模式：立即生效，影响本轮之后的工具调用。"""
    session = await _get(session_id)
    if session.running:
        raise HTTPException(status_code=409, detail="会话正在执行中，等本轮结束再切换")
    mode = body.mode.strip()
    if mode not in ("readonly", "workspace", "default", "full"):
        raise HTTPException(status_code=422, detail=f"未知权限模式: {mode}")
    session.engine.set_permission_mode(mode)
    return {"ok": True, "mode": mode}


class SwitchModelRequest(BaseModel):
    model: str  # 目录里的模型 id；空串 = 回到 .env 默认


@app.post("/api/sessions/{session_id}/model")
async def switch_model(session_id: str, body: SwitchModelRequest) -> dict[str, Any]:
    """会话级切换模型：热替换引擎的模型客户端，消息历史保留。

    演示模式下不可用（没有真实端点可切）。
    """
    session = await _get(session_id)
    if session.running:
        raise HTTPException(status_code=409, detail="会话正在执行中，等本轮结束再切换")
    if is_mock():
        raise HTTPException(status_code=409, detail="离线演示模式没有可切换的真实模型")
    model_name = body.model.strip() or MODEL_NAME
    session.engine.client = build_model(model_name)
    return {"ok": True, "model": model_name}


class CreateSessionRequest(BaseModel):
    workspace: str | None = None   # 工作区绝对路径；None = 默认 workspace/


@app.post("/api/sessions")
async def create_session(body: CreateSessionRequest | None = None) -> dict[str, Any]:
    ws = body.workspace if body else None
    if ws:
        valid = _valid_workspace(ws)
        if valid is None:
            raise HTTPException(status_code=422, detail=f"工作区不存在或不是目录: {ws}")
        ws = valid
    session = await registry.create(workspace=ws)
    return {"session_id": session.session_id, "workspace": str(session.workspace)}


# ---------------------------------------------------------------------------
# 工作区（DSH 的"工作区"侧栏对应物）
# ---------------------------------------------------------------------------
@app.get("/api/workspaces")
async def list_workspaces() -> dict[str, Any]:
    """最近工作区列表 + 默认工作区。"""
    recents = _load_workspace_recents()
    if DEFAULT_SANDBOX not in recents:
        recents = [DEFAULT_SANDBOX] + recents
    return {
        "default": DEFAULT_SANDBOX,
        "items": [{"path": p, "name": pathlib.Path(p).name or p} for p in recents[:10]],
    }


class AddWorkspaceRequest(BaseModel):
    path: str


@app.post("/api/workspaces")
async def add_workspace(body: AddWorkspaceRequest) -> dict[str, Any]:
    """登记一个工作区（必须已存在的目录），返回规范化路径。"""
    valid = _valid_workspace(body.path)
    if valid is None:
        raise HTTPException(status_code=422, detail=f"工作区不存在或不是目录: {body.path}")
    _register_workspace(valid)
    return {"ok": True, "path": valid, "name": pathlib.Path(valid).name or valid}


class SwitchWorkspaceRequest(BaseModel):
    workspace: str


@app.post("/api/sessions/{session_id}/workspace")
async def switch_workspace(session_id: str, body: SwitchWorkspaceRequest) -> dict[str, Any]:
    """会话内切换工作区：重建引擎的工具集（读改门禁状态清零，消息保留）。"""
    session = await _get(session_id)
    if session.running:
        raise HTTPException(status_code=409, detail="会话正在执行中，等本轮结束再切换")
    valid = _valid_workspace(body.workspace)
    if valid is None:
        raise HTTPException(status_code=422, detail=f"工作区不存在或不是目录: {body.workspace}")
    new_engine = build_engine(session_id, session.engine.messages,
                              permission_mode=session.engine.permission_mode, workspace=valid)
    new_engine.toolset.tasks = session.engine.toolset.tasks
    session.engine = new_engine
    session.workspace = pathlib.Path(valid)
    _register_workspace(valid)
    return {"ok": True, "workspace": valid}


@app.get("/api/sessions")
async def list_sessions() -> dict[str, Any]:
    """内存中的活跃会话 + 磁盘上的历史会话，合并去重后返回。"""
    items: dict[str, dict[str, Any]] = {}
    for meta in state_store.list_sessions():
        items[meta["session_id"]] = {
            "session_id": meta["session_id"],
            "title": meta.get("title") or meta["session_id"],
            "messages": meta.get("message_count", 0),
            "running": False,
            "created_at": meta.get("updated_at", ""),
            "workspace": meta.get("workspace", ""),
        }
    for s in registry.sessions.values():
        items[s.session_id] = {
            "session_id": s.session_id,
            "title": s.title or s.session_id,
            "messages": len(s.engine.messages),
            "running": s.running,
            "created_at": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(s.created_at)),
            "live": True,      # 在内存里，SSE 缓冲区可整体回放
            "frames": s.seq,
            "workspace": str(getattr(s, "workspace", "") or ""),
        }
    for it in items.values():
        it.setdefault("live", False)
        it.setdefault("frames", 0)
    return {"items": sorted(items.values(), key=lambda x: str(x["created_at"]), reverse=True)}


@app.get("/api/sessions/{session_id}/messages")
async def session_messages(session_id: str) -> dict[str, Any]:
    """回放历史会话：把 OpenAI 消息历史转成前端消息块（重启后走这条路径）。"""
    session = await _get(session_id)
    items = state_store.to_blocks(session.engine.messages)
    return {
        "session_id": session_id,
        "title": session.title,
        "items": items,
        "workspace": str(getattr(session, "workspace", "") or ""),
        # live=True：SSE 缓冲区里有完整历史（本进程内跑过），前端重连即可整体回放，
        # 不必再叠加这份落盘回放，否则两份来源会造成消息重复。
        "live": session.seq > 0,
    }


@app.delete("/api/sessions/{session_id}")
async def delete_session(session_id: str) -> dict[str, Any]:
    """删除会话：同时清掉内存中的活跃会话与磁盘上的状态/元信息文件。"""
    session = registry.get(session_id)
    if session is not None:
        if session.running:
            raise HTTPException(status_code=409, detail="会话正在执行中，先中断再删除")
        registry.sessions.pop(session_id, None)
    removed = state_store.delete(session_id)
    if not removed and session is None:
        raise HTTPException(status_code=404, detail="会话不存在")
    return {"ok": True, "removed": removed}


class RenameRequest(BaseModel):
    title: str


@app.post("/api/sessions/{session_id}/rename")
async def rename_session(session_id: str, body: RenameRequest) -> dict[str, Any]:
    """重命名会话：更新会话标题（内存 + 磁盘 meta）。"""
    title = body.title.strip()[:60]
    if not title:
        raise HTTPException(status_code=422, detail="标题不能为空")
    session = await _get(session_id)
    session.title = title
    try:
        state_store.save(session.session_id, session.engine.messages, tasks=session.engine.toolset.tasks, title=title,
                         workspace=str(getattr(session, "workspace", "") or ""))
    except Exception as error:  # noqa: BLE001
        raise HTTPException(status_code=500, detail=f"落盘失败: {error}") from error
    return {"ok": True, "title": title}


@app.get("/api/sessions/{session_id}/export")
async def export_session(session_id: str) -> dict[str, Any]:
    """导出会话为 Markdown 对话稿（含工具调用记录）。"""
    data = await session_messages(session_id)
    lines = [f"# {data.get('title') or session_id}", ""]
    for m in data["items"]:
        who = "🧑 你" if m["role"] == "user" else "🤖 TaskPal"
        lines.append(f"## {who}")
        lines.append("")
        for b in m["blocks"]:
            if b["kind"] == "text":
                lines.append(b["text"])
            elif b["kind"] == "thinking":
                lines.append(f"> 💭 {b['text']}")
            elif b["kind"] == "tool_call":
                lines.append(f"**🔧 工具调用 `{b['name']}`**")
                lines.append("")
                lines.append("```json")
                lines.append(b["input"] or "{}")
                lines.append("```")
                if b.get("result"):
                    lines.append(f"**工具结果 `{b['name']}`**")
                    lines.append("")
                    lines.append("```")
                    lines.append(str(b["result"]))
                    lines.append("```")
            lines.append("")
    return {"filename": f"taskpal-{session_id[:8]}.md", "markdown": "\n".join(lines)}


@app.post("/api/chat")
async def chat(body: ChatRequest) -> dict[str, Any]:
    session = await _get(body.session_id)
    if session.running:
        raise HTTPException(status_code=409, detail="上一条回复还在进行中")
    await session.start_reply(body.text)
    return {"ok": True, "session_id": session.session_id}


@app.get("/api/stream/{session_id}")
async def stream(session_id: str, last_event_id: int = 0) -> StreamingResponse:
    session = await _get(session_id)

    async def gen() -> AsyncGenerator[str, None]:
        yield ": connected\n\n"
        agen = session.subscribe(from_seq=last_event_id)
        while True:
            try:
                frame = await asyncio.wait_for(agen.__anext__(), timeout=HEARTBEAT)
            except asyncio.TimeoutError:
                yield ": ping\n\n"
                continue
            except StopAsyncIteration:
                return
            yield frame

    return StreamingResponse(
        gen(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.post("/api/confirm")
async def confirm(body: ConfirmRequest) -> dict[str, Any]:
    """把用户在界面上的决定送回引擎。

    allow → 带原参数（或用户改过的参数）真正执行；deny → 给模型一条拒绝结果。
    input 是 ask_user 把答案带回去的通道（覆盖 tool_call.input 里的 answer 字段）。
    """
    session = await _get(body.session_id)
    pending = session.confirm_pending
    if pending is None:
        raise HTTPException(status_code=409, detail="当前没有待确认的调用")

    calls = pending.get("tool_calls", [])
    target = next((c for c in calls if c.get("id") == body.tool_call_id), None)
    if target is None:
        raise HTTPException(status_code=404, detail="这个调用不在待确认列表里")

    # 参数合并（ask_user 的答案从 body.input 带回）
    merged_input: dict[str, Any] | None = None
    if body.input:
        try:
            original = json.loads(str(target.get("input") or "{}"))
        except json.JSONDecodeError:
            original = {}
        original.update(body.input)
        merged_input = original

    await session.start_resume([
        ConfirmResult(
            tool_call_id=body.tool_call_id,
            confirmed=body.decision != "deny",
            input=merged_input,
        )
    ])
    return {"ok": True, "decision": body.decision}


@app.post("/api/interrupt")
async def interrupt(body: dict[str, Any]) -> dict[str, Any]:
    session = await _get(body.get("session_id", ""))
    return {"ok": True, "note": await session.interrupt()}


@app.get("/api/tasks/{session_id}")
async def get_tasks(session_id: str) -> dict[str, Any]:
    """读取某会话的任务清单（模型用 run_tasks 维护）。"""
    session = await _get(session_id)
    return {"items": list(session.engine.toolset.tasks)}


@app.get("/api/usage")
async def usage(session_id: str | None = None) -> dict[str, Any]:
    """一次会话（或全局）的账。"""
    return {
        "summary": usage_log.summary(session_id),
        "price": {"in": PRICE_IN, "out": PRICE_OUT},
    }


@app.get("/api/usage/log")
async def usage_detail(session_id: str | None = None, limit: int = 30) -> dict[str, Any]:
    """最近若干条调用明细，新的在前。"""
    rows = [
        r for r in usage_log.read(200)
        if session_id is None or r.get("session_id") == session_id
    ]
    return {"items": rows[::-1][:limit]}


# 前端目录挂到根路径（路由顺序：先注册的优先，所以上面那些 API 不受影响）
FRONTEND_DIR = PROJECT_ROOT / "frontend"
if FRONTEND_DIR.is_dir():
    app.mount("/", StaticFiles(directory=str(FRONTEND_DIR), html=True), name="ui")
