"""TaskPal 配置中心：config.yaml + .env 合并，供 server.py 装配使用。

优先级（低 -> 高）：代码默认值 -> backend/app/config.yaml -> .env / 环境变量。
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import yaml
from dotenv import load_dotenv

# backend/app/settings.py -> 项目根
PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONFIG_FILE = Path(__file__).resolve().parent / "config.yaml"

# 内置默认
DEFAULTS: dict[str, Any] = {
    "agent": {"name": "TaskPal", "system_prompt": "", "temperature": 0.7, "max_tokens": 4096},
    "permission": {"mode": "default"},  # default | bypass
    "price": {"in": 2.0, "out": 8.0},
    "shell": {"timeout": 60},
    # 模型目录（前端切换器用）：None = 跟随 .env 的 OPENAI_MODEL
    # 完整目录来自 AMD Token Factory 官方页面（16 个里 1 个是 embedding，不列）。
    # 可在 config.yaml 的 models.catalog 里增删。
    "models": {
        "catalog": [
            {"id": None, "name": None, "desc": "跟随 .env 配置"},
            {"id": "GLM-5.3-Flash", "name": "GLM-5.3-Flash", "desc": "智谱 · 视觉 · 0.14/0.28 积分每百万"},
            {"id": "DeepSeek-V4-Flash", "name": "DeepSeek-V4-Flash", "desc": "DeepSeek · 0.28/0.56 积分"},
            {"id": "DeepSeek-V4.1-Flash", "name": "DeepSeek-V4.1-Flash-1214", "desc": "DeepSeek · 视觉 · 1214 构建"},
            {"id": "Qwen3.8-Flash-Next", "name": "Qwen3.8-Flash-Next", "desc": "通义 · 快速档"},
            {"id": "Qwen3.8-27B", "name": "Qwen3.8-27B", "desc": "通义 · 27B"},
            {"id": "Qwen4-35B-A3B", "name": "Qwen4-35B-A3B", "desc": "通义 · 35B MoEF"},
            {"id": "MiMo-V2.6-Flash", "name": "MiMo-V2.6-Flash", "desc": "小米 · 快速档"},
            {"id": "Gemma-4-31B-IT", "name": "Gemma-4-31B-IT", "desc": "Google · 31B 指令版"},
            {"id": "MiniCPM5-2B", "name": "MiniCPM5-2B", "desc": "面壁 · 2B 轻量"},
            {"id": "MiniCPM-V-4.7-1B", "name": "MiniCPM-V-4.7-1B", "desc": "面壁 · 1B 视觉"},
            {"id": "MiniCPM-V-4.7-35B-A3B", "name": "MiniCPM-V-4.7-35B-A3B", "desc": "面壁 · 35B 视觉 MoE"},
            {"id": "Clef", "name": "Clef", "desc": "AMD 云端模型"},
            {"id": "d3", "name": "d3", "desc": "AMD 云端模型"},
            {"id": "d3-flash", "name": "d3-flash", "desc": "AMD 云端模型 · 快速档"},
            {"id": "Hy4-flash", "name": "Hy4-flash", "desc": "AMD 云端模型 · 快速档"},
        ],
    },
}


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    """递归合并：override 覆盖 base，嵌套 dict 深合并。"""
    out = dict(base)
    for k, v in (override or {}).items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = _deep_merge(out[k], v)
        else:
            out[k] = v
    return out


def load_settings() -> dict[str, Any]:
    """完整加载一次配置：.env -> config.yaml -> 默认值兜底。"""
    load_dotenv(PROJECT_ROOT / ".env", override=True)
    file_cfg: dict[str, Any] = {}
    if CONFIG_FILE.exists():
        with open(CONFIG_FILE, "r", encoding="utf-8") as f:
            file_cfg = yaml.safe_load(f) or {}
    cfg = _deep_merge(DEFAULTS, file_cfg)

    # 环境变量覆盖（.env 优先于 config.yaml，与上游教程约定一致）
    if os.getenv("PRICE_IN"):
        cfg["price"]["in"] = float(os.getenv("PRICE_IN"))
    if os.getenv("PRICE_OUT"):
        cfg["price"]["out"] = float(os.getenv("PRICE_OUT"))
    if os.getenv("TASKPAL_PERMISSION"):
        cfg["permission"]["mode"] = os.getenv("TASKPAL_PERMISSION")

    # 运行期使用的模型接入信息（与 server.py 的读取约定一致）
    cfg["runtime"] = {
        "api_key": os.getenv("OPENAI_API_KEY", ""),
        "base_url": os.getenv("OPENAI_BASE_URL", ""),
        "model": os.getenv("OPENAI_MODEL", "gpt-4o-mini"),
        "heartbeat": float(os.getenv("SSE_HEARTBEAT", "15")),
        "mock": os.getenv("MOCK") == "1" or not os.getenv("OPENAI_API_KEY"),
    }
    return cfg
