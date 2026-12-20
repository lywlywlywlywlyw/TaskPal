"""TaskPal 自研引擎：OpenAI 兼容 ReAct 循环（移植自 mini-harness/agent.py，异步 + 事件化）。

设计：
  - 引擎产出统一事件流（Event），runtime 层把它编成 SSE 帧推给前端
  - 事件名与 mini-workbuddy 时代的协议对齐（REPLY_START / TEXT_BLOCK_DELTA /
    TOOL_CALL_* / REQUIRE_USER_CONFIRM / REPLY_END ...），前端零改动
  - 危险工具（risky=True）借确认通道：引擎停在对该调用的 REQUIRE_USER_CONFIRM，
    人决定后带 ConfirmResult 续跑；拒绝时给模型回一条 denied 结果
  - 中断：任务被 cancel 后，本轮已发起未执行的调用会补"被打断"的 tool 消息（断点填洞），
    下轮对话不会因为 tool_calls 没有配对结果而报错
  - token 超限时自动压缩上下文（compact.Compact）
"""

from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass, field
from typing import Any, AsyncGenerator, Literal

from .compact import Compact
from .model_client import ChatClient, Chunk, ToolCallSpec
from .retry import retry_agen
from .tools import ToolResult, Toolset


# ---------------------------------------------------------------------------
# 事件与确认结果
# ---------------------------------------------------------------------------
@dataclass
class Event:
    """推给前端的一个事件。type 与旧协议对齐。"""

    type: str
    data: dict[str, Any] = field(default_factory=dict)


@dataclass
class ConfirmResult:
    """人对一次工具调用的决定。"""

    tool_call_id: str
    confirmed: bool
    input: dict[str, Any] | None = None      # 用户可修改参数（ask_user 的答案从这里带回去）


class Interrupted(Exception):
    """本轮被用户中断（engine 内部用它控制流程，不外抛）。"""


# ---------------------------------------------------------------------------
# 引擎
# ---------------------------------------------------------------------------
class HarnessEngine:
    """一次会话的推理引擎：消息历史 + 工具注册表 + 模型客户端。"""

    # 权限模式（会话级，前端可切换）：
    #   readonly   只读：只放行读类工具，写/执行/子代理一律拒绝
    #   workspace  仅工作区修改：文件读写放行，命令/子代理仍要确认
    #   default    危险先确认：risky 工具逐个弹窗（write_file 走门禁不弹）
    #   full       完全权限：一切放行，不再弹确认
    READONLY_TOOLS = frozenset({"glob_file", "grep_file", "read_file", "ask_user", "run_tasks"})

    def __init__(
        self,
        client: ChatClient,
        toolset: Toolset,
        system_prompt: str,
        *,
        max_turns: int = 50,
        compact_limit: int = 60_000,
        recent_keep: int = 16,
        retry_max: int = 4,
        retry_base: float = 2.0,
        history_dir: Any = None,
        session_id: str = "default",
        permission_mode: str = "default",
    ) -> None:
        self.client = client
        self.toolset = toolset
        self.system_prompt = system_prompt
        self.max_turns = max_turns
        self.compact_limit = compact_limit
        self.recent_keep = recent_keep
        self.retry_max = retry_max
        self.retry_base = retry_base
        self.compactor = Compact(history_dir)
        self.session_id = session_id
        self.permission_mode = permission_mode if permission_mode in ("readonly", "workspace", "default", "full") else "default"
        self.messages: list[dict[str, Any]] = [{"role": "system", "content": system_prompt}]
        self.last_prompt_tokens = 0
        # 逐轮确认模式：pending 非空时引擎停住等人
        self._confirm_pending: dict[str, Any] | None = None
        self._confirm_waiter: asyncio.Future[bool] | None = None

    def set_permission_mode(self, mode: str) -> None:
        if mode in ("readonly", "workspace", "default", "full"):
            self.permission_mode = mode

    def _permission_gate(self, tool_name: str) -> tuple[bool, str | None]:
        """会话级权限模式拦截。返回 (放行, 拒绝消息)。"""
        mode = self.permission_mode
        if mode == "full":
            return True, None
        if mode == "readonly":
            if tool_name in self.READONLY_TOOLS:
                return True, None
            return False, f"[权限模式-只读]: 当前会话为只读模式，工具 {tool_name} 被拒绝。请告知用户需要切换权限模式（输入框左下的权限选择器）"
        if mode == "workspace":
            if tool_name in ("run_command", "run_subagent"):
                return True, None   # 不直接拒：交给下方 risky 确认通道弹窗
            return True, None
        return True, None   # default：一切照旧（risky 弹窗）

    # ---------- 历史管理 ----------

    def append_user(self, text: str) -> None:
        self.messages.append({"role": "user", "content": text})

    def set_messages(self, messages: list[dict[str, Any]]) -> None:
        """从落盘恢复历史（含系统提示词）。"""
        self.messages = messages or [{"role": "system", "content": self.system_prompt}]

    # ---------- 确认通道 ----------

    def resolve_confirm(self, results: list[ConfirmResult]) -> bool:
        """把人的决定交给等待中的引擎；返回是否成功唤醒。"""
        if self._confirm_waiter is None or self._confirm_waiter.done():
            return False
        self._confirm_pending = {"results": results}
        self._confirm_waiter.set_result(True)
        return True

    # ---------- 主循环 ----------

    async def reply_stream(
        self,
        user_text: str | None = None,
        resumed: bool = False,
    ) -> AsyncGenerator[Event, None]:
        """跑一轮回复（可能多轮工具循环），逐事件产出。

        user_text: 新的用户消息（新轮次）；resumed=True 时表示从确认点续跑。
        """
        if user_text is not None:
            self.append_user(user_text)

        reply_id = f"r{int(time.time() * 1000)}"
        yield Event("REPLY_START", {"reply_id": reply_id})

        interrupted = False
        try:
            for turn in range(self.max_turns):
                # ① 上下文压缩检查
                if self.last_prompt_tokens >= self.compact_limit:
                    yield Event("HINT_BLOCK", {"hint": "上下文过长，正在压缩历史…"})
                    self.messages = await self.compactor.compact(
                        self._summarizer(), self.messages, self.session_id, self.recent_keep,
                    )
                    self.last_prompt_tokens = 0

                # ② 模型调用（流式）
                yield Event("MODEL_CALL_START", {"model_name": self.client.model_name})
                text_parts: list[str] = []
                reasoning_parts: list[str] = []
                tool_calls: list[ToolCallSpec] = []
                usage = None
                t0 = time.time()

                async for chunk in retry_agen(
                    lambda: self.client.stream(self.messages, self.toolset.api_schema()),
                    max_retry=self.retry_max,
                    base=self.retry_base,
                ):
                    if chunk.text:
                        text_parts.append(chunk.text)
                        yield Event("TEXT_BLOCK_DELTA", {"reply_id": reply_id, "block_id": f"{reply_id}-t", "delta": chunk.text})
                    if chunk.reasoning:
                        reasoning_parts.append(chunk.reasoning)
                        yield Event("THINKING_BLOCK_DELTA", {"reply_id": reply_id, "block_id": f"{reply_id}-k", "delta": chunk.reasoning})
                    if chunk.tool_calls:
                        tool_calls.extend(chunk.tool_calls)
                    if chunk.usage:
                        usage = chunk.usage

                in_tok = usage.prompt_tokens if usage else 0
                out_tok = usage.completion_tokens if usage else 0
                self.last_prompt_tokens = in_tok or self.last_prompt_tokens
                yield Event("MODEL_CALL_END", {
                    "reply_id": reply_id,
                    "model_name": self.client.model_name,
                    "elapsed_ms": round((time.time() - t0) * 1000),
                    "input_tokens": in_tok,
                    "output_tokens": out_tok,
                    "cache_input_tokens": usage.cached_tokens if usage else 0,
                })

                assistant_msg: dict[str, Any] = {
                    "role": "assistant",
                    "content": "".join(text_parts) or None,
                }
                if reasoning_parts:
                    assistant_msg["reasoning_content"] = "".join(reasoning_parts)
                if tool_calls:
                    assistant_msg["tool_calls"] = [
                        {"id": tc.id, "type": "function", "function": {"name": tc.name, "arguments": tc.arguments}}
                        for tc in tool_calls
                    ]
                # OpenAI 规范：assistant.content 为 None 时保留 null
                if assistant_msg["content"] is None and not tool_calls:
                    assistant_msg["content"] = ""
                self.messages.append(assistant_msg)

                # ③ 无工具调用 → 本轮结束
                if not tool_calls:
                    yield Event("REPLY_END", {"reply_id": reply_id, "finished_reason": "completed"})
                    return

                # ④ 有工具调用 → 逐个执行（可能停在确认）
                for tc in tool_calls:
                    yield Event("TOOL_CALL_START", {
                        "reply_id": reply_id,
                        "tool_call_id": tc.id,
                        "tool_call_name": tc.name,
                    })
                    # 参数帧：整段 JSON 一帧给出（OpenAI 流已聚合完）
                    yield Event("TOOL_CALL_DELTA", {
                        "reply_id": reply_id,
                        "tool_call_id": tc.id,
                        "tool_call_name": tc.name,
                        "delta": tc.arguments,
                    })
                    yield Event("TOOL_CALL_END", {"reply_id": reply_id, "tool_call_id": tc.id})

                    tool_def = self.toolset.registry().get(tc.name)
                    # 会话级权限模式拦截（readonly 直接拒；full 跳过确认）
                    allowed, deny_msg = self._permission_gate(tc.name)
                    if not allowed:
                        result = ToolResult(deny_msg, False, "permission")
                    elif tool_def is not None and tool_def.risky and self.permission_mode != "full":
                        # 停下等人：发确认事件，等 resolve_confirm
                        yield Event("REQUIRE_USER_CONFIRM", {
                            "reply_id": reply_id,
                            "tool_calls": [
                                {"id": tc.id, "name": tc.name, "input": tc.arguments},
                            ],
                        })
                        await self._wait_for_confirm()
                        result = await self._consume_confirm(tc.id, tc.name, tc.arguments)
                    else:
                        result = await self.toolset.execute(tc.name, tc.arguments)

                    # 已被取消时让 CancelledError 自然抛出
                    yield Event("TOOL_RESULT_START", {
                        "reply_id": reply_id,
                        "tool_call_id": tc.id,
                        "tool_call_name": tc.name,
                        "state": "success" if result.ok else "error",
                    })
                    yield Event("TOOL_RESULT_TEXT_DELTA", {
                        "reply_id": reply_id,
                        "tool_call_id": tc.id,
                        "delta": result.content,
                    })
                    yield Event("TOOL_RESULT_END", {
                        "reply_id": reply_id,
                        "tool_call_id": tc.id,
                        "tool_call_name": tc.name,
                        "state": "success" if result.ok else "error",
                    })
                    # 任务清单实时推送：run_tasks 一执行就把最新清单发给前端，
                    # 右栏即时逐项点亮（不等整轮 done）
                    if tc.name == "run_tasks" and result.ok:
                        yield Event("TASKS_UPDATED", {"items": list(self.toolset.tasks)})
                    self.messages.append({
                        "role": "tool",
                        "tool_call_id": tc.id,
                        "content": result.content,
                    })

            # for 循环耗尽
            yield Event("REPLY_END", {"reply_id": reply_id, "finished_reason": "exhausted"})
        except asyncio.CancelledError:
            interrupted = True
            self._fill_interrupted()
            yield Event("REPLY_END", {"reply_id": reply_id, "finished_reason": "interrupted"})
            raise
        except Exception as error:  # noqa: BLE001
            yield Event("REPLY_END", {"reply_id": reply_id, "finished_reason": "error"})
            yield Event("error", {"message": f"{type(error).__name__}: {error}"})

    # ---------- 确认内部 ----------

    async def resume_stream(self) -> AsyncGenerator[Event, None]:
        """确认续跑：不新增用户消息，从确认点继续跑完本轮。

        直接以 async generator 形式复用 reply_stream 主循环。
        """
        async for event in self.reply_stream(None, resumed=True):
            yield event

    async def _wait_for_confirm(self) -> bool:
        """停住等人的决定。唤醒后从 self._confirm_pending 取决定。"""
        loop = asyncio.get_running_loop()
        self._confirm_pending = None
        self._confirm_waiter = loop.create_future()
        try:
            return await asyncio.shield(self._confirm_waiter)
        except asyncio.CancelledError:
            # 中断：把 waiter 置空，告诉 resolve_confirm 之后再调用会失败
            self._confirm_waiter = None
            raise

    async def _consume_confirm(self, tool_call_id: str, tool_name: str, arguments: str) -> ToolResult:
        """从 _confirm_pending 里取决定并处理，返回交给模型的工具结果。

        tool_call_id 用于匹配人的决定；tool_name 用于真正执行工具。
        允许 → 执行（参数可能被用户修改）；拒绝 → 给模型一条 denied 结果。
        """
        pending = self._confirm_pending
        self._confirm_pending = None
        if not pending:
            return ToolResult("[拒绝]: 用户拒绝了本次调用", False, "denied")
        results: list[ConfirmResult] = pending["results"]
        mine = next((r for r in results if r.tool_call_id == tool_call_id), None)
        if mine is None:
            return ToolResult("[拒绝]: 用户拒绝了本次调用", False, "denied")
        if not mine.confirmed:
            return ToolResult("[拒绝]: 用户拒绝了本次调用，请告知用户并考虑替代方案", False, "denied")
        # 参数覆盖（ask_user 的答案、用户修改过的参数）
        if mine.input:
            try:
                merged = json.loads(arguments) if arguments else {}
                merged.update(mine.input)
                arguments = json.dumps(merged, ensure_ascii=False)
            except json.JSONDecodeError:
                pass
        # 确认后真正执行工具
        return await self.toolset.execute(tool_name, arguments)

    def _summarizer(self) -> Any:
        """给 compactor 用的文本补全适配器。"""
        client = self.client

        class _S:
            model_name = client.model_name

            @staticmethod
            async def complete_text(system: str, user: str) -> str:
                parts: list[str] = []
                async for chunk in client.stream(
                    [{"role": "system", "content": system}, {"role": "user", "content": user}],
                    tools=None,
                ):
                    if chunk.text:
                        parts.append(chunk.text)
                return "".join(parts)

        return _S()

    def _fill_interrupted(self) -> None:
        """断点填洞：本轮 assistant.tool_calls 里还没有配对 tool 结果的调用，补一条被打断消息。"""
        done: set[str] = set()
        for m in self.messages:
            if m.get("role") == "tool":
                done.add(str(m.get("tool_call_id")))
        last_assistant = next(
            (m for m in reversed(self.messages) if m.get("role") == "assistant" and m.get("tool_calls")),
            None,
        )
        if last_assistant is None:
            return
        for tc in last_assistant["tool_calls"]:
            if tc["id"] not in done:
                self.messages.append({
                    "role": "tool",
                    "tool_call_id": tc["id"],
                    "content": f"[被打断]: 工具 {tc['function']['name']} 因用户中断未执行",
                })
