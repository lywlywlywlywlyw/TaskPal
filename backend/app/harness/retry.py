"""指数退避重试（移植 mini-harness/retry_request.py，改为异步）。

只吞"可能自愈"的错误（连接失败、超时、HTTP 5xx/429）；
其余错误（如 4xx 参数错）直接抛出——重试没有意义。
"""

from __future__ import annotations

import asyncio
import random
from typing import Any, Awaitable, Callable, TypeVar

import httpx

try:  # openai 是可选依赖层级，但本项目的模型层必装
    import openai
except Exception:  # pragma: no cover - 环境异常时退化为只认 httpx 错误
    openai = None  # type: ignore[assignment]

T = TypeVar("T")


def _retryable(exc: Exception) -> bool:
    """判断一个异常是否值得重试。"""
    if isinstance(exc, (httpx.TransportError, httpx.RemoteProtocolError)):
        return True
    if openai is not None:
        if isinstance(exc, (openai.APIConnectionError, openai.APITimeoutError)):
            return True
        if isinstance(exc, openai.APIStatusError):
            # 5xx 与 429（限流）可能自愈；其余 4xx 重试没有意义
            return exc.status_code >= 500 or exc.status_code == 429
    return False


async def retry_call(
    fn: Callable[[], Awaitable[T]],
    max_retry: int = 4,
    base: float = 2.0,
    **kwargs: Any,
) -> T:
    """对网络/限流错误做指数退避重试：base*2^n + jitter，最多 max_retry 次。"""
    last: Exception | None = None
    for attempt in range(max_retry):
        try:
            return await fn()
        except Exception as exc:  # noqa: BLE001
            if not _retryable(exc):
                raise
            last = exc
        if attempt >= max_retry - 1:
            break
        wait = base * (2 ** attempt) + random.uniform(0, 1)
        await asyncio.sleep(wait)
    raise last if last else RuntimeError("retry exhausted")


async def retry_agen(
    factory: Callable[[], AsyncGenerator[T, None]],
    max_retry: int = 4,
    base: float = 2.0,
) -> AsyncGenerator[T, None]:
    """async generator 版重试。

    流式响应的麻烦在于：连接可能在流到一半时断掉，而前面的分片已经消费了。
    对聊天流来说安全的做法是——只在"还没产出任何分片"时重试
    （首分片前失败 = 请求根本没成功）；已经开始产出后再失败，直接抛给上层。
    """
    started = False
    attempt = 0
    while True:
        started = False
        try:
            agen = factory()
            async for item in agen:
                started = True
                yield item
            return
        except Exception as exc:  # noqa: BLE001
            if started or not _retryable(exc):
                raise
            attempt += 1
            if attempt >= max_retry:
                raise
            await asyncio.sleep(base * (2 ** (attempt - 1)) + random.uniform(0, 1))
