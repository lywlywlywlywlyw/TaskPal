"""TaskPal 离线演示模型（无需 API Key 与网络）。

实现与 harness.model_client.OpenAICompatClient 相同的 ChatClient 协议
（async stream() 逐片产出 Chunk），未配 Key 时 server.py 用它替换真实客户端，
其余装配代码一行不改。

剧本（按用户这句话里的关键词决定下一步）：

    「写文件」   → 发起 write_file 调用（触发权限确认）
    「运行命令」 → 发起 run_command 调用（触发权限确认）
    「选」/「哪个」→ 调用 ask_user（触发提问）
    「子代理」   → 发起 run_subagent 调用（触发权限确认）
    其它        → 流式回一段预设文本

拿到工具结果后回一句收尾文本，让确认闭环走完。
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from typing import Any, AsyncGenerator

from .harness.model_client import Chunk, ToolCallSpec, Usage


class ScriptedModel:
    """离线演示客户端：与真实客户端可互换。"""

    def __init__(self, delay: float | None = None) -> None:
        self.model_name = "taskpal-scripted"
        self.delay = delay if delay is not None else float(os.getenv("MOCK_DELAY", "0.03"))
        self.calls = 0
        self.did_write = False
        self.did_ask = False
        self.did_command = False
        self.did_subagent = False

    # ---- 内部：把剧本动作变成 chunk 流 ----

    async def _stream_text(self, body: str, call_id: str) -> AsyncGenerator[Chunk, None]:
        pieces = [body[i:i + 12] for i in range(0, len(body), 12)]
        for i, piece in enumerate(pieces):
            await asyncio.sleep(self.delay)
            last = i == len(pieces) - 1
            yield Chunk(
                text=piece,
                usage=Usage(prompt_tokens=180, completion_tokens=len(piece)) if last else None,
                finish_reason="stop" if last else None,
            )

    def _tool_chunk(self, call_id: str, name: str, args: dict[str, Any]) -> Chunk:
        return Chunk(
            tool_calls=[ToolCallSpec(id=call_id, name=name, arguments=json.dumps(args, ensure_ascii=False))],
            usage=Usage(prompt_tokens=180, completion_tokens=24),
            finish_reason="tool_calls",
        )

    async def stream(
        self,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]] | None = None,
    ) -> AsyncGenerator[Chunk, None]:
        self.calls += 1
        call_id = f"scripted_{self.calls}"

        # 最后一条用户消息（跳过 tool 消息）
        text = ""
        has_tool_result = False
        for msg in reversed(messages):
            role = msg.get("role")
            if role == "tool":
                has_tool_result = True
                continue
            if role == "user" and not text:
                content = msg.get("content")
                text = content if isinstance(content, str) else json.dumps(content, ensure_ascii=False)
        # 只有在"最后一条"是 tool 时才算工具后续轮
        has_tool_result = messages and messages[-1].get("role") == "tool"

        # ① 写文件（走权限确认）
        if "写文件" in text and not self.did_write:
            self.did_write = True
            import pathlib
            target = str(pathlib.Path(__file__).resolve().parents[2] / "workspace" / "演示笔记.md")
            yield self._tool_chunk(f"write_{self.calls}", "write_file", {
                "file_path": target,
                "content": "# TaskPal 演示\n\n- 权限确认通道 OK\n- SSE 事件流 OK\n",
                "overwrite": False,
            })
            return

        # ② 运行命令（走权限确认）
        if "运行命令" in text and not self.did_command:
            self.did_command = True
            yield self._tool_chunk(f"cmd_{self.calls}", "run_command", {"command": "dir"})
            return

        # ③ 提问（走权限确认）
        if ("选" in text or "哪个" in text) and not self.did_ask:
            self.did_ask = True
            yield self._tool_chunk(f"ask_{self.calls}", "ask_user", {
                "question": "接下来想先体验哪个能力？",
                "options": ["高危操作确认弹窗", "选择题回答弹窗", "中断执行"],
            })
            return

        # ④ 子代理（走权限确认）
        if "子代理" in text and not self.did_subagent:
            self.did_subagent = True
            yield self._tool_chunk(f"sub_{self.calls}", "run_subagent", {
                "task_description": "探查工作区文件结构",
                "prompt": "用 glob_file 列出工作区里的文件，给出简明清单。",
                "agent_type": "explore_agent",
            })
            return

        # ⑤ 拿到工具结果之后，说一句收尾的话
        if has_tool_result:
            body = (
                "收到。刚才那次工具调用已经回到我这里了，我把它当作事实继续往下走。\n\n"
                "这一轮结束。接真实模型后（.env 里配置 key 与 base_url），"
                "这里会是真实的推理回复。"
            )
        else:
            body = (
                f"收到你的输入「{text[:30]}」。\n\n"
                "这条回复来自 TaskPal 离线演示模型：不用配 Key 就能完整体验"
                "事件流、工具卡片、权限确认与中断通道。可以试试：帮我写文件、"
                "运行命令看看工作区、这几个方案选哪个、派个子代理探查工作区。"
            )

        async for chunk in self._stream_text(body, call_id):
            yield chunk
