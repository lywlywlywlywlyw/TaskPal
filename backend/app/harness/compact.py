"""上下文压缩（移植 mini-harness/compact.py，改为异步 + TaskPal 配置）。

触发条件由 engine 控制：上一轮的 prompt_tokens 超过 compact_limit 时，
把旧消息压成一份工作摘要，保留系统提示词 + 最近 recent_keep 条。
被压掉的历史先落盘 JSONL（data/compact-history/），可查不可回。
"""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any, Protocol


class _Summarizer(Protocol):
    """压缩用的摘要模型：复用主客户端（便宜、无需单独配置）。"""

    model_name: str

    async def complete_text(self, system: str, user: str) -> str: ...


class Compact:
    """把旧消息折叠成摘要。"""

    def __init__(self, history_dir: Path | None = None) -> None:
        self.history_dir = history_dir

    def _cut(self, messages: list[dict[str, Any]], recent_keep: int) -> int:
        """切分点：保留最近 recent_keep 条，并向前跳过孤立的 tool 消息（不能没有配对的 assistant.tool_calls）。"""
        cut = len(messages) - recent_keep
        while cut > 1 and messages[cut].get("role") == "tool":
            cut -= 1
        return cut

    def _digest(self, old: list[dict[str, Any]]) -> str:
        hits: list[str] = []
        for item in old:
            role = item.get("role")
            if role == "user":
                hits.append(f"[user]: {item.get('content')}")
            elif role == "assistant":
                if item.get("content"):
                    hits.append(f"[assistant]: {item.get('content')}")
                for tc in item.get("tool_calls") or []:
                    fn = tc.get("function", {})
                    hits.append(f"[tool call]: {fn.get('name')}: {str(fn.get('arguments'))[:200]}")
            elif role == "tool":
                hits.append(f"[tool result]: {str(item.get('content'))[:200]}")
        return "\n".join(hits)

    def _dump_history(self, old: list[dict[str, Any]], session_id: str) -> None:
        """被压掉的历史落盘：出问题能找回来。"""
        if self.history_dir is None:
            return
        try:
            self.history_dir.mkdir(parents=True, exist_ok=True)
            path = self.history_dir / f"{session_id}.jsonl"
            with path.open("a", encoding="utf-8") as f:
                f.write(json.dumps({"ts": time.time(), "removed": old}, ensure_ascii=False) + "\n")
        except OSError:
            pass

    async def compact(
        self,
        summarizer: _Summarizer,
        messages: list[dict[str, Any]],
        session_id: str = "default",
        recent_keep: int = 16,
    ) -> list[dict[str, Any]]:
        """返回压缩后的消息列表；失败时原样返回（压缩不能把对话搞挂）。"""
        cut = self._cut(messages, recent_keep)
        if cut <= 1:
            return messages
        old = messages[1:cut]
        prompt = (
            "请把下面的对话历史总结成一份工作摘要报告，包含：\n"
            "1. 用户的总目标；2. 已完成的事项；3. 已做出的决定；"
            "4. 涉及的文件；5. 当前进度与下一步。\n\n"
            + self._digest(old)
        )
        try:
            summary = await summarizer.complete_text(
                "你是一个总结代理，负责把对话历史总结成工作摘要报告。",
                prompt,
            )
        except Exception:  # noqa: BLE001
            return messages
        self._dump_history(old, session_id)
        return [
            messages[0],
            {"role": "assistant", "content": f"以下是此前对话的工作摘要：{summary}", "reasoning_content": ""},
            *messages[cut:],
        ]
