# 验证多会话并行：会话 A 流式期间，会话 B 发消息应正常启动（不 409）
import asyncio
import httpx

BASE = "http://127.0.0.1:8000"


async def sse_collect(client: httpx.AsyncClient, sid: str, seconds: float) -> list[str]:
    """读某会话的 SSE 若干秒，返回收到的事件类型列表。"""
    kinds: list[str] = []
    try:
        async with client.stream("GET", f"{BASE}/api/stream/{sid}", timeout=httpx.Timeout(3.0, read=seconds)) as res:
            async for line in res.aiter_lines():
                if line.startswith("event: "):
                    kinds.append(line[7:].strip())
    except (httpx.ReadTimeout, httpx.ReadError):
        pass  # 到时即止
    return kinds


async def main() -> None:
    async with httpx.AsyncClient(timeout=30) as client:
        # 两个独立会话
        a = (await client.post(f"{BASE}/api/sessions", json={})).json()["session_id"]
        b = (await client.post(f"{BASE}/api/sessions", json={})).json()["session_id"]
        print(f"会话 A = {a}\n会话 B = {b}")

        # A 先发一条长回复任务
        r1 = await client.post(f"{BASE}/api/chat", json={"session_id": a, "text": "用三百字介绍一下量化交易的基本概念"})
        print(f"A 发消息: {r1.status_code}")
        assert r1.status_code == 200, r1.text

        await asyncio.sleep(2)  # 让 A 进入流式输出

        # A 流式期间 B 也发——这正是之前被全局 streaming 挡住的场景（后端视角）
        r2 = await client.post(f"{BASE}/api/chat", json={"session_id": b, "text": "用一百字介绍一下什么是 Agent"})
        print(f"B 发消息（A 仍在回答）: {r2.status_code}")
        if r2.status_code != 200:
            print(f"  B 被拒: {r2.json()}")
        # 同时给 A 再发一条，确认 A 自身的占用语义还在（应 409）
        r3 = await client.post(f"{BASE}/api/chat", json={"session_id": a, "text": "再来一条"})
        print(f"A 自身重复发送: {r3.status_code}（预期 409）")

        # 各自订阅自己的 SSE，确认两条流都出帧
        kinds_a, kinds_b = await asyncio.gather(
            sse_collect(client, a, 8), sse_collect(client, b, 8)
        )
        print(f"A 流事件数: {len(kinds_a)}  类型: {sorted(set(kinds_a))}")
        print(f"B 流事件数: {len(kinds_b)}  类型: {sorted(set(kinds_b))}")

        # /messages 的 live 标志
        m = (await client.get(f"{BASE}/api/sessions/{a}/messages")).json()
        print(f"A /messages live={m.get('live')} items={len(m.get('items', []))}")

        ok = (
            r2.status_code == 200
            and r3.status_code == 409
            and "TEXT_BLOCK_DELTA" in kinds_a
            and "TEXT_BLOCK_DELTA" in kinds_b
        )
        print("PARALLEL PASS" if ok else "PARALLEL FAIL")


asyncio.run(main())
