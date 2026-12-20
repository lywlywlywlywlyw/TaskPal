"""TaskPal 启动脚本。

    uv run taskpal            # 配好 .env 用真实模型
    MOCK=1 uv run taskpal     # 离线演示模型（无 Key 全流程体验）
"""

import os

from .server import app


def main() -> None:
    import uvicorn

    uvicorn.run(
        app,
        host=os.getenv("TASKPAL_HOST", "127.0.0.1"),
        port=int(os.getenv("TASKPAL_PORT", "8000")),
    )


if __name__ == "__main__":
    main()
