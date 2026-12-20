"""TaskPal 自研引擎层（能力设计移植自 mini-harness，代码许可允许自由使用）。

- model_client.py  OpenAI 兼容流式客户端 + 统一 Chunk 协议
- guard.py         文件路径校验 + 读改门禁（读过才能改、改动后需重读）
- tools.py         内置工具集（glob/grep/read/write/edit/run_command/ask_user/run_tasks/run_subagent）
- compact.py       上下文压缩（旧消息摘要续接，被压历史落盘）
- engine.py        自研 ReAct 循环：流式事件、确认挂起/续跑、中断填洞、自动压缩
- retry.py         指数退避重试（网络/限流错误）
"""

from .engine import ConfirmResult, Event, HarnessEngine
from .model_client import ChatClient, Chunk, OpenAICompatClient, ToolCallSpec, Usage
from .tools import ToolDef, ToolResult, Toolset

__all__ = [
    "ConfirmResult", "Event", "HarnessEngine",
    "ChatClient", "Chunk", "OpenAICompatClient", "ToolCallSpec", "Usage",
    "ToolDef", "ToolResult", "Toolset",
]
