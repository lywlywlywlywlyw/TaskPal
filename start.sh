#!/usr/bin/env bash
# TaskPal 一键启动脚本（macOS / Linux）
cd "$(dirname "$0")"
echo "[TaskPal] 同步依赖..."
uv sync --quiet
echo "[TaskPal] 启动服务 http://127.0.0.1:8000  （未配置 .env 时自动进入离线演示模式）"
uv run taskpal
