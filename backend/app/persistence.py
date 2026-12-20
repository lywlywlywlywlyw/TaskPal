"""会话状态持久化：文件系统 + JSON，不依赖 Redis 或数据库。

自研引擎版：直接存引擎的消息历史（OpenAI 消息格式）。
目录结构：
    data/sessions/<session_id>.json       消息历史 + 任务清单
    data/sessions/<session_id>.meta.json  会话列表用的元信息
"""

import json
import os
import time
from pathlib import Path
from typing import Any


class JsonStateStore:
    """把会话状态（消息历史 + 任务清单 + 摘要游标）存成 JSON 文件。"""

    def __init__(self, root: str | Path) -> None:
        self.root = str(root)

    # ---------- 路径 ----------

    def _path(self, session_id: str, meta: bool = False) -> str:
        suffix = ".meta.json" if meta else ".json"
        return os.path.join(self.root, f"{session_id}{suffix}")

    # ---------- 存 ----------

    def save(
        self,
        session_id: str,
        messages: list[dict[str, Any]],
        tasks: list[dict[str, str]] | None = None,
        title: str = "",
        workspace: str = "",
    ) -> None:
        os.makedirs(self.root, exist_ok=True)
        payload = {
            "session_id": session_id,
            "messages": messages,
            "tasks": tasks or [],
            "workspace": workspace,
        }
        with open(self._path(session_id), "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)

        meta = {
            "session_id": session_id,
            "title": title or self._guess_title(messages),
            "updated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "message_count": len(messages),
            "task_count": len(tasks or []),
            "workspace": workspace,
        }
        with open(self._path(session_id, meta=True), "w", encoding="utf-8") as f:
            json.dump(meta, f, ensure_ascii=False, indent=2)

    # ---------- 取 ----------

    def load(self, session_id: str) -> dict[str, Any] | None:
        path = self._path(session_id)
        if not os.path.exists(path):
            return None
        try:
            with open(path, encoding="utf-8") as f:
                return json.load(f)
        except (json.JSONDecodeError, OSError):
            return None

    def list_sessions(self) -> list[dict[str, Any]]:
        if not os.path.isdir(self.root):
            return []
        sessions = []
        for name in os.listdir(self.root):
            if not name.endswith(".meta.json"):
                continue
            try:
                with open(os.path.join(self.root, name), encoding="utf-8") as f:
                    sessions.append(json.load(f))
            except (json.JSONDecodeError, OSError):
                continue
        sessions.sort(key=lambda m: m.get("updated_at", ""), reverse=True)
        return sessions

    def delete(self, session_id: str) -> bool:
        removed = False
        for meta in (False, True):
            path = self._path(session_id, meta=meta)
            if os.path.exists(path):
                os.remove(path)
                removed = True
        return removed

    # ---------- 辅助 ----------

    @staticmethod
    def _guess_title(messages: list[dict[str, Any]], limit: int = 24) -> str:
        """拿第一条用户消息当标题。"""
        for msg in messages:
            if msg.get("role") == "user":
                content = msg.get("content")
                text = (content if isinstance(content, str) else "").strip().replace("\n", " ")
                if text:
                    return text[:limit]
        return "新会话"

    @staticmethod
    def to_blocks(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """把 OpenAI 消息历史转成前端回放的消息块序列（与旧 /messages 协议一致）。"""
        items: list[dict[str, Any]] = []
        for m in messages:
            role = m.get("role", "user")
            if role in ("system", "tool"):
                # tool 结果合并进前一条 assistant 的 tool_call 块
                if role == "tool" and items:
                    call_id = str(m.get("tool_call_id") or "")
                    for prev in reversed(items):
                        if prev["role"] == "assistant":
                            for b in prev["blocks"]:
                                if b["kind"] == "tool_call" and b.get("id") == call_id:
                                    b["result"] = str(m.get("content") or "")
                                    break
                            break
                continue
            blocks: list[dict[str, Any]] = []
            content = m.get("content")
            if isinstance(content, str) and content.strip():
                blocks.append({"kind": "text", "text": content})
            if m.get("reasoning_content"):
                blocks.insert(0, {"kind": "thinking", "text": str(m["reasoning_content"])})
            for tc in m.get("tool_calls") or []:
                fn = tc.get("function", {})
                blocks.append({
                    "kind": "tool_call",
                    "id": tc.get("id", ""),
                    "name": fn.get("name", ""),
                    "input": fn.get("arguments", "{}"),
                })
            if blocks:
                items.append({"role": role, "blocks": blocks})
        return items
