"""TaskPal 运行时：把引擎的事件流变成浏览器能读的 SSE。

自研引擎版：不再依赖 AgentScope，直接消费 harness.engine.HarnessEngine 的 Event。
三个关键设计不变：
  1. 一个会话一个后台任务，客户端断开不取消任务
  2. 事件先进环形缓冲区，再推给当前订阅者；重连可以从 Last-Event-ID 续传
  3. 每个事件编成一帧 SSE：event 是类型，data 是完整 JSON
"""

import asyncio
import json
import time
import uuid
from typing import Any, AsyncGenerator, Callable, Optional

from .harness.engine import ConfirmResult, Event, HarnessEngine


def sse_frame(seq: int, event_type: str, data: dict[str, Any]) -> str:
    """一帧 SSE。id 用递增序号；前端用查询参数续传。"""
    payload = json.dumps(data, ensure_ascii=False, default=str)
    return f"id: {seq}\nevent: {event_type}\ndata: {payload}\n\n"


class Session:
    """一条会话的运行时状态。"""

    def __init__(
        self,
        session_id: str,
        engine: HarnessEngine,
        on_finish: Optional[Callable[["Session"], None]] = None,
    ) -> None:
        self.session_id = session_id
        self.engine = engine
        self.seq = 0
        self.buffer: list[str] = []          # 已经编码好的帧，用于重连续传
        # 每个订阅者一个独立队列。共用一个队列会让两个标签页互相抢帧。
        self.subscribers: list[asyncio.Queue[str | None]] = []
        self.task: asyncio.Task | None = None
        self.running = False
        self.confirm_pending: dict[str, Any] | None = None   # 待确认的调用 {reply_id, tool_calls}
        self.created_at = time.time()
        self.title = ""                      # 取第一条用户消息做标题
        self.on_finish = on_finish           # 每轮结束（含确认挂起）后的钩子，用于落盘

    # ---------- 事件广播 ----------

    def _emit(self, event_type: str, data: dict[str, Any]) -> None:
        self.seq += 1
        frame = sse_frame(self.seq, event_type, data)
        self.buffer.append(frame)
        if len(self.buffer) > 2000:
            self.buffer = self.buffer[-2000:]
        for queue in list(self.subscribers):
            queue.put_nowait(frame)

    # ---------- 跑一轮回复 ----------

    async def start_reply(self, text: str) -> None:
        if self.running:
            raise RuntimeError("上一条回复还没结束")
        if not self.title:
            self.title = text.strip().replace("\n", " ")[:24]
        self.running = True
        self._emit("USER_MESSAGE", {"session_id": self.session_id, "text": text})
        self.task = asyncio.create_task(self._run({"text": text}))

    async def start_resume(self, results: list[ConfirmResult]) -> None:
        """用确认结果续跑。

        确认挂起轮的旧任务还挂在引擎的 _wait_for_confirm 上——续跑就是
        先唤醒它，等它自然退出（它醒来后会继续消费完事件但不对外广播），
        然后用新的引擎生成器接着跑。事件不丢、任务不重叠。
        """
        if self.confirm_pending is None and self.running:
            raise RuntimeError("上一条回复还没结束")
        self.confirm_pending = None
        old_task = self.task
        self.running = True
        self.task = asyncio.create_task(self._resume_wrapper(old_task, results))

    async def _resume_wrapper(self, old_task: asyncio.Task | None, results: list[ConfirmResult]) -> None:
        # ① 唤醒旧生成器：它从 _wait_for_confirm 处醒来，消费决定、
        #    执行工具、跑完本轮——但这些事件不再广播（新轮次会重新走模型）。
        #    等旧任务退出，避免两个任务同时消费一个引擎。
        if old_task is not None and not old_task.done():
            self.engine.resolve_confirm(results)
            try:
                await old_task
            except asyncio.CancelledError:
                pass
        # ② 正式续轮：引擎消息历史已包含工具结果，从模型调用继续
        await self._run({"confirm": results})

    async def interrupt(self) -> str:
        """中断本轮：确认挂起 → 放弃确认；正在跑 → 取消后台任务。"""
        if self.confirm_pending is not None:
            pending = self.confirm_pending
            self.confirm_pending = None
            results = [
                ConfirmResult(tool_call_id=c["id"], confirmed=False)
                for c in pending.get("tool_calls", [])
            ]
            await self.start_resume(results)
            return "已放弃本次确认"
        if self.task is not None and not self.task.done():
            self.task.cancel()
            return "已取消本次回复"
        return "当前没有进行中的任务"

    async def _run(self, inputs: dict[str, Any]) -> None:
        try:
            if "confirm" in inputs:
                # 续跑：旧生成器已被唤醒并退出，直接从模型调用继续
                agen = self.engine.reply_stream(None, resumed=True)
            else:
                agen = self.engine.reply_stream(inputs["text"])
            async for event in agen:
                if event.type == "REQUIRE_USER_CONFIRM":
                    self.confirm_pending = event.data
                self._emit(event.type, event.data)
        except asyncio.CancelledError:
            self._emit("error", {"message": "任务被取消"})
            raise
        except Exception as error:  # noqa: BLE001
            self._emit("error", {"message": f"{type(error).__name__}: {error}"})
        finally:
            self.running = False
            if self.on_finish is not None:
                try:
                    self.on_finish(self)
                except Exception as error:  # noqa: BLE001
                    print(f"[runtime] 状态落盘失败: {error}")
            if self.confirm_pending is not None:
                # 这一轮没有结束，只是停在等人确认。
                # 不能发 done，也不能关订阅者，否则前端会以为可以重新发问了。
                self._emit("confirm_required", {
                    "session_id": self.session_id,
                    "reply_id": self.confirm_pending.get("reply_id"),
                })
            else:
                self.confirm_pending = None
                self._emit("done", {"session_id": self.session_id})
                for queue in list(self.subscribers):
                    queue.put_nowait(None)             # 通知所有订阅者收尾

    # ---------- 订阅 ----------

    async def subscribe(self, from_seq: int = 0) -> AsyncGenerator[str, None]:
        """先补发缓冲区里的历史帧，再实时跟随。"""
        queue: asyncio.Queue[str | None] = asyncio.Queue()
        self.subscribers.append(queue)
        try:
            for frame in self.buffer:
                seq = int(frame.split("\n", 1)[0].removeprefix("id: "))
                if seq > from_seq:
                    yield frame
            while True:
                frame = await queue.get()
                if frame is None:
                    return
                yield frame
        finally:
            if queue in self.subscribers:
                self.subscribers.remove(queue)


class Registry:
    """会话注册表。生产环境这里该换成 Redis，接口形状不变。"""

    def __init__(self) -> None:
        self.sessions: dict[str, Session] = {}

    def get(self, session_id: str) -> Session | None:
        return self.sessions.get(session_id)

    def list(self) -> list[dict[str, Any]]:
        return [
            {
                "session_id": s.session_id,
                "running": s.running,
                "messages": len(s.engine.messages),
                "created_at": s.created_at,
            }
            for s in self.sessions.values()
        ]
