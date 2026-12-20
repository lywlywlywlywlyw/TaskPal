# /// script
# requires-python = ">=3.11"
# dependencies = ["httpx"]
# ///
"""真实模型端到端验证：GLM-5.3-Flash @ AMD Radeon Cloud。"""

import asyncio
import json

import httpx

BASE = "http://127.0.0.1:8000"


async def main() -> None:
    async with httpx.AsyncClient(timeout=90) as client:
        h = (await client.get(f"{BASE}/api/health")).json()
        print("mode:", "REAL" if not h["mock"] else "mock", "| model:", h["model"])

        sid = (await client.post(f"{BASE}/api/sessions")).json()["session_id"]
        frames: list[str] = []

        async def drain() -> None:
            async with client.stream("GET", f"{BASE}/api/stream/{sid}") as resp:
                async for line in resp.aiter_lines():
                    frames.append(line)

        task = asyncio.create_task(drain())
        await asyncio.sleep(0.3)
        await client.post(f"{BASE}/api/chat", json={
            "session_id": sid,
            "text": "用 glob_file 看看工作区里有什么文件，然后给我一份简短清单",
        })

        done = False
        for _ in range(300):
            await asyncio.sleep(0.2)
            if any(line.startswith("event: done") for line in frames):
                done = True
                break
        print("done:", done)

        types: list[str] = []
        for line in frames:
            if line.startswith("event: "):
                t = line[7:].strip()
                if t not in types:
                    types.append(t)
        print("events:", types)

        usage = (await client.get(f"{BASE}/api/usage?session_id={sid}")).json()["summary"]
        print("model_calls:", usage["model_calls"], "| tool_calls:", usage["tool_calls"])
        print("tokens in/out:", usage["input_tokens"], "/", usage["output_tokens"], "| cost:", usage["cost"])

        # 助手最后的文本回复
        text = ""
        for line in frames:
            if line.startswith("data: "):
                try:
                    d = json.loads(line[6:])
                except json.JSONDecodeError:
                    continue
                if d.get("delta"):
                    text += d["delta"]
        print("assistant text head:", text[:200].replace("\n", " "))

        # 清理测试会话
        await client.delete(f"{BASE}/api/sessions/{sid}")
        task.cancel()


if __name__ == "__main__":
    asyncio.run(main())
