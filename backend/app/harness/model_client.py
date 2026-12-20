"""模型客户端层：OpenAI 兼容流式聊天 + 统一 chunk 协议。

引擎（engine.py）不直接 import openai，只认这里的协议：

    Chunk(text=...)                     文本增量
    Chunk(reasoning=...)                思考增量
    Chunk(tool_calls=[ToolCallSpec])    工具调用（完整参数，流结束时给）
    Chunk(usage=Usage)                  token 用量（流结束时给）
    Chunk(finish_reason=...)            结束原因（流结束时给）

这样 fake_model（离线演示）与真实 OpenAI 客户端可以无缝互换。
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from typing import Any, AsyncGenerator, Protocol


@dataclass
class ToolCallSpec:
    """模型发起的一次工具调用（OpenAI 格式）。"""

    id: str
    name: str
    arguments: str          # JSON 字符串（OpenAI 原生格式，可能是流式拼出来的）


@dataclass
class Usage:
    prompt_tokens: int = 0
    completion_tokens: int = 0
    cached_tokens: int = 0


@dataclass
class Chunk:
    """流式响应的一个分片。"""

    text: str | None = None
    reasoning: str | None = None
    tool_calls: list[ToolCallSpec] | None = None
    usage: Usage | None = None
    finish_reason: str | None = None


class ChatClient(Protocol):
    """模型客户端协议：async 且逐片产出 Chunk。"""

    model_name: str

    async def stream(
        self,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]] | None = None,
    ) -> AsyncGenerator[Chunk, None]: ...


# ---------- OpenAI 兼容实现 ----------

# 思考字段按供应商习惯归一化（GLM/DeepSeek 的 reasoning_content）
_REASONS = ("reasoning_content", "reasoning")


def _pick_reasoning(delta: dict[str, Any]) -> str | None:
    for key in _REASONS:
        value = delta.get(key)
        if isinstance(value, str) and value:
            return value
    return None


class OpenAICompatClient:
    """OpenAI 兼容端点的流式客户端（DeepSeek / GLM / Ollama 都可用）。

    重试交给 harness.retry.retry_call 在 engine 侧包裹；
    这里专注把一次流式响应翻译成 Chunk 序列。
    """

    def __init__(
        self,
        api_key: str,
        base_url: str = "",
        model: str = "gpt-4o-mini",
        temperature: float = 0.7,
        max_tokens: int = 4096,
        timeout: float = 120.0,
    ) -> None:
        from openai import AsyncOpenAI

        self.model_name = model
        self.temperature = temperature
        self.max_tokens = max_tokens
        self.client = AsyncOpenAI(
            api_key=api_key or "EMPTY",
            base_url=base_url or None,
            timeout=timeout,
            max_retries=0,          # 重试在 engine 侧统一做（指数退避）
        )

    async def stream(
        self,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]] | None = None,
    ) -> AsyncGenerator[Chunk, None]:
        kwargs: dict[str, Any] = {
            "model": self.model_name,
            "messages": messages,
            "temperature": self.temperature,
            "max_tokens": self.max_tokens,
            "stream": True,
            "stream_options": {"include_usage": True},
        }
        if tools:
            kwargs["tools"] = tools

        # 工具调用参数是分片吐的：按 index 聚合
        pending: dict[int, dict[str, Any]] = {}
        usage: Usage | None = None
        finish: str | None = None

        stream = await self.client.chat.completions.create(**kwargs)
        async for event in stream:
            if getattr(event, "usage", None) is not None:
                raw = event.usage
                cached = 0
                details = getattr(raw, "prompt_tokens_details", None)
                if details is not None:
                    cached = int(getattr(details, "cached_tokens", 0) or 0)
                usage = Usage(
                    prompt_tokens=int(getattr(raw, "prompt_tokens", 0) or 0),
                    completion_tokens=int(getattr(raw, "completion_tokens", 0) or 0),
                    cached_tokens=cached,
                )
            choices = getattr(event, "choices", None)
            if not choices:
                continue
            choice = choices[0]
            if getattr(choice, "finish_reason", None):
                finish = choice.finish_reason
            delta = getattr(choice, "delta", None)
            if delta is None:
                continue

            # 文本增量
            content = getattr(delta, "content", None)
            if content:
                yield Chunk(text=content)
            # 思考增量
            reasoning = _pick_reasoning(delta.model_dump(exclude_none=True) if hasattr(delta, "model_dump") else {})
            if reasoning:
                yield Chunk(reasoning=reasoning)
            # 工具调用增量：只聚合，流结束再整体交出
            for tc in getattr(delta, "tool_calls", None) or []:
                idx = tc.index if tc.index is not None else 0
                slot = pending.setdefault(idx, {"id": "", "name": "", "arguments": ""})
                if tc.id:
                    slot["id"] = tc.id
                fn = getattr(tc, "function", None)
                if fn is not None:
                    if fn.name:
                        slot["name"] = fn.name
                    if fn.arguments:
                        slot["arguments"] += fn.arguments

        if pending:
            yield Chunk(
                tool_calls=[
                    ToolCallSpec(
                        id=slot["id"] or f"call_{idx}",
                        name=slot["name"],
                        arguments=slot["arguments"] or "{}",
                    )
                    for idx, slot in sorted(pending.items())
                ]
            )
        if usage is not None:
            yield Chunk(usage=usage)
        if finish is not None:
            yield Chunk(finish_reason=finish)
