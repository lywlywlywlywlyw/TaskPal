# /// script
# requires-python = ">=3.11"
# dependencies = ["httpx"]
# ///
"""TaskPal 端到端冒烟（离线演示模式）。

覆盖：建会话 → SSE 订阅 → 发需求 → 工具调用 → 权限确认 → 续跑 → 落盘 → 任务清单 → 删除。
用法：uv run python tests/smoke_e2e.py
"""

import asyncio
import json

import httpx

BASE = "http://127.0.0.1:8000"


async def drain_sse(client: httpx.AsyncClient, session_id: str, frames: list, stop: asyncio.Event) -> None:
    async with client.stream("GET", f"{BASE}/api/stream/{session_id}") as resp:
        async for line in resp.aiter_lines():
            if stop.is_set():
                break
            if line.startswith("event: "):
                frames.append({"event": line[7:].strip(), "data": None})
            elif line.startswith("data: ") and frames and frames[-1]["data"] is None:
                try:
                    frames[-1]["data"] = json.loads(line[6:])
                except json.JSONDecodeError:
                    pass


async def main() -> None:
    async with httpx.AsyncClient(timeout=30) as client:
        health = (await client.get(f"{BASE}/api/health")).json()
        print(f"[1] health: mock={health['mock']} model={health['model']}")

        session_id = (await client.post(f"{BASE}/api/sessions")).json()["session_id"]
        print(f"[2] session: {session_id}")

        frames: list = []
        stop = asyncio.Event()
        sse_task = asyncio.create_task(drain_sse(client, session_id, frames, stop))

        await asyncio.sleep(0.3)
        await client.post(f"{BASE}/api/chat", json={"session_id": session_id, "text": "运行命令看看工作区"})

        # 等确认事件
        for _ in range(100):
            await asyncio.sleep(0.1)
            if any(f["event"] == "REQUIRE_USER_CONFIRM" for f in frames):
                break
        confirms = [f["data"] for f in frames if f["event"] == "REQUIRE_USER_CONFIRM"]
        assert confirms, "应停在权限确认"
        call = confirms[0]["tool_calls"][0]
        print(f"[3] confirm pending: {call['name']}")

        resp = await client.post(f"{BASE}/api/confirm", json={
            "session_id": session_id, "tool_call_id": call["id"], "decision": "allow",
        })
        assert resp.status_code == 200, resp.text
        print("[4] confirmed -> allow")

        # 等本轮完成（done 帧）
        for _ in range(150):
            await asyncio.sleep(0.1)
            if any(f["event"] == "done" for f in frames):
                break
        types = [f["event"] for f in frames]
        assert "TOOL_RESULT_END" in types, f"应有工具结果: {types}"
        print("[5] tool result received; events:", len(types))

        # 会话落盘检查
        msgs = (await client.get(f"{BASE}/api/sessions/{session_id}/messages")).json()
        assert msgs["items"], "应有历史消息"
        print(f"[6] persisted messages: {len(msgs['items'])}")

        # 会话列表 + 删除
        items = (await client.get(f"{BASE}/api/sessions")).json()["items"]
        assert any(s["session_id"] == session_id for s in items)
        resp = await client.delete(f"{BASE}/api/sessions/{session_id}")
        assert resp.status_code == 200
        print("[7] list + delete OK")

        stop.set()
        sse_task.cancel()
        try:
            await sse_task
        except asyncio.CancelledError:
            pass

    print("SMOKE PASS")


if __name__ == "__main__":
    asyncio.run(main())
