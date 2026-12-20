# TaskPal

轻量化本地 AI 工作助手：输入自然语言需求，Agent 自动维护任务清单、调用工具（文件读写、终端命令、子代理）、多步推进工作；全程 SSE 实时流式呈现，高危操作先问你一句，会话历史本地持久化。

> 引擎为**自研 OpenAI 兼容 ReAct 循环**（能力设计移植自 [mini-harness](https://github.com/FuRuiD/mini-harness) 的成熟模块：读改门禁、指数退避、上下文压缩、多 Agent 子代理，依其许可自由使用）；服务端外壳与事件协议移植自 Datawhale [mini-workbuddy](https://github.com/datawhalechina/mini-workbuddy)（`code/` 目录允许自由使用）。无框架锁定，不依赖 AgentScope。

## 核心能力

| 能力 | 说明 |
|---|---|
| Agent 任务执行 | 自然语言需求 → 任务清单（run_tasks）→ 逐步调用工具完成；最大轮次/自动上下文压缩可配 |
| 内置 9 工具 | `glob_file` / `grep_file` / `read_file` / `write_file` / `edit_file`（带读改门禁：读过才能改、覆盖须先完整读过）、`run_command`（固定工作区+超时+黑名单+确认）、`ask_user`（反向提问）、`run_tasks`（任务清单）、`run_subagent`（explore/coding/planning 三类子代理） |
| 配置化管理 | `backend/app/config.yaml`（助手名/系统提示词/推理参数/权限模式/压缩阈值/单价）+ `.env`（密钥/端点/模型），无需改代码 |
| 人在环确认 | 高危操作（跑命令、提问、子代理）先弹窗确认：允许 / 拒绝；`ask_user` 的答案与修改后参数经同一通道带回 |
| 实时事件流 | SSE 全链路推送：模型流式输出、思考过程、工具卡片、任务进度、调用账目；断线自动重连并按 `Last-Event-ID` 续传 |
| 多轮对话 | 同一会话上下文连续追问、中途打断（断点填洞，工具调用不悬空）、确认后续跑 |
| 会话管理 | 列表 / 点击回放（重启后仍可）/ 重命名 / 导出 Markdown 对话稿 / 删除（执行中拒绝删除） |
| 多会话并行 | 每个会话独立运行互不阻塞：会话 A 在回答时切到会话 B 照常发消息；切回时凭事件位点续传，不丢帧不重复 |
| 会话级模型切换 | 输入框左下角 chip 热切换模型（15 个内置模型目录），历史保留，新会话回默认模型 |
| 会话级权限模式 | 四档权限随时切：只读（拒绝一切写入）/ 仅工作区修改 / 危险先确认（默认）/ 完全放行 |
| 工作区机制 | 欢迎页选择本次会话的工作目录，顶栏 chip 随时热切换；工具访问自动限定在所选目录内 |
| Markdown 渲染 | 助手回复按 markdown 排版（表格/代码块/列表），本地 marked.js + 白名单清洗防 XSS，代码块一键复制 |
| 本地持久化 | 会话消息历史落盘 `data/sessions/`；被压缩的历史落盘 `data/compact-history/`；用量账本落盘 `data/logs/usage.jsonl` |
| 成本可观测 | 右栏实时统计模型/工具调用次数、token 用量、缓存命中与估算费用 |

## 目录结构

```
TaskPal/
├── backend/
│   └── app/
│       ├── server.py          # FastAPI 应用：引擎装配、路由、确认/中断/续跑
│       ├── runtime.py         # 会话运行时：SSE 环形缓冲、订阅、断线续传
│       ├── persistence.py     # 会话消息历史 JSON 落盘 + 回放块转换
│       ├── telemetry.py       # 用量记账：JSONL 账本 + 成本汇总
│       ├── settings.py        # 配置中心：config.yaml + .env 合并
│       ├── fake_model.py      # 离线演示模型（与真实客户端同协议，无 Key 全流程体验）
│       ├── main.py            # 启动入口
│       └── harness/           # 自研引擎层
│           ├── engine.py      #   ReAct 循环：流式事件、确认挂起/续跑、中断填洞、自动压缩
│           ├── model_client.py#   OpenAI 兼容流式客户端 + 统一 Chunk 协议
│           ├── tools.py       #   9 个内置工具（Pydantic 参数校验 + 门禁 + 截断）
│           ├── guard.py       #   文件路径校验 + 读改门禁（读过才能改、改动后需重读）
│           ├── compact.py     #   上下文压缩（旧消息摘要续接，被压历史落盘）
│           └── retry.py       #   指数退避重试（网络/限流错误）
├── frontend/                  # 原生 HTML/CSS/JS 三栏界面（无前端框架）
│   ├── index.html
│   ├── css/style.css
│   └── js/app.js              # SSE 客户端 + 事件 reducer + 局部渲染
├── data/                      # 运行时生成：会话状态、压缩历史、用量账本（gitignore）
├── workspace/                 # Agent 工具的工作目录（gitignore）
├── tests/                     # 冒烟测试（tests/smoke_e2e.py 端到端）
├── pyproject.toml             # uv 依赖配置
├── .env.example               # 环境变量示例
├── start.bat / start.sh       # 一键启动脚本
├── Dockerfile / docker-compose.yml
└── README.md
```

## 环境搭建

### 1. 前置要求

- Python 3.11+ 与 [uv](https://docs.astral.sh/uv/)（依赖管理）
- Windows / macOS / Linux 均可

### 2. 安装依赖

```bash
uv sync
```

### 3. 配置模型（可选）

不配置也能跑：自动进入**离线演示模式**（脚本模型，可完整体验事件流、工具卡片、权限确认、追问与中断通道）。

接真实模型时，复制 `.env.example` 为 `.env`，**只需要填 Key**（端点与模型名按需改）：

```ini
OPENAI_API_KEY=sk-...
OPENAI_BASE_URL=https://api.deepseek.com/v1     # DeepSeek
# OPENAI_BASE_URL=https://open.bigmodel.cn/api/paas/v4   # 智谱 GLM
OPENAI_MODEL=deepseek-chat                       # 智谱填 glm-5.3-flash 等实际可用名
```

**AMD Radeon Cloud（Token Factory）**：`.env` 模板已预置该端点，把 Key 粘进 `OPENAI_API_KEY` 即用——

```ini
OPENAI_BASE_URL=https://developer.amd.com.cn/radeon/api/v1
OPENAI_MODEL=GLM-5.3-Flash      # 免费档；也可换 DeepSeek-V4-Flash、Qwen3.8-Flash-Next 等
```

任意 OpenAI 兼容端点均可：百炼、月之暗面、硅基流动，以及 **AMD 本地推理**（llama.cpp Vulkan/HIP、vLLM ROCm、Ollama），把 `OPENAI_BASE_URL` 指到本地服务地址即可，见 `.env.example` 注释。

## 启动

```bash
# Windows
start.bat
# macOS / Linux
./start.sh
# 或直接
uv run taskpal
# 强制离线演示模式
MOCK=1 uv run taskpal
```

浏览器打开 **http://127.0.0.1:8000** 即可使用；Docker 部署用 `docker compose up -d`。

## 使用示例

1. **发个需求**：输入「帮我写文件，内容是今天的待办」→ Agent 发起 `write_file` 调用 → 文件写入 `workspace/`（新文件直接执行；覆盖已有文件会触发读改门禁，模型会先读再改）；
2. **跑个命令**：输入「运行命令看看工作区」→ `run_command` 确认弹窗 → 允许后在固定工作区目录执行并回显输出（`config.yaml` 的 `shell.timeout` 控制超时）；
3. **多步任务**：输入「把需求拆成三件小事，建个任务清单」→ 右栏「任务清单」实时显示每项的进行/完成状态；
4. **被追问**：输入「这几个方案选哪个」→ Agent 调用 `ask_user` 暂停等你作答（点选项或自由输入），答案回到模型后继续推进；
5. **子代理**：输入「派个子代理探查工作区」→ `run_subagent` 确认后分派独立子代理执行并回收报告；
6. **管理会话**：左栏点会话即回放历史（重启后也行）；悬浮出现 ✎ 重命名 / ⇩ 导出 Markdown / ✕ 删除（执行中拒绝删除）；
7. **打断**：生成过程中点「停止」，正在跑的任务被取消，已发起未执行的工具调用会被标记为「被打断」，下轮对话不悬空；
8. **切模型/权限/工作区**：输入框左下 chip 切模型；右栏设置卡四宫格切权限模式（会话级热切换）；欢迎页或顶栏 chip 选工作目录；
9. **调配置**：复制 `backend/app/config.example.yaml` 为 `config.yaml`，可改助手名、系统提示词、权限模式（`bypass` 全放行）、压缩阈值、命令超时、计费单价。

## API 一览

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/health` | 健康检查（含当前模型与演示模式） |
| GET | `/api/config` | 配置摘要（含权限模式，不回显密钥） |
| POST | `/api/sessions` | 新建会话 |
| GET | `/api/sessions` | 会话列表（活跃 + 历史） |
| POST | `/api/sessions/{id}/rename` | 重命名会话 |
| GET | `/api/sessions/{id}/messages` | 历史会话消息回放 |
| GET | `/api/sessions/{id}/export` | 导出 Markdown 对话稿 |
| DELETE | `/api/sessions/{id}` | 删除会话（执行中返回 409） |
| POST | `/api/chat` | 发送一条需求（后台执行） |
| GET | `/api/stream/{session_id}?last_event_id=N` | SSE 事件流（断线续传） |
| POST | `/api/confirm` | 确认/回答（allow / deny，可带修改后参数） |
| POST | `/api/interrupt` | 中断当前轮 |
| GET | `/api/tasks/{session_id}` | 会话任务清单 |
| GET | `/api/usage` · `/api/usage/log` | 用量汇总 / 调用明细 |

交互式文档：http://127.0.0.1:8000/docs

## 二次开发指引

- **换模型/改参数**：只动 `.env`；费用估算走 `PRICE_IN`/`PRICE_OUT` 或 `config.yaml` 的 `price`。
- **加工具**：在 `backend/app/harness/tools.py` 里加一个 Pydantic 参数模型 + 异步函数，再往 `Toolset.tools` 注册一行；危险工具传 `risky=True` 自动走确认弹窗。
- **换引擎行为**：`harness/engine.py` 的 `reply_stream` 是主循环（轮次上限、压缩触发、确认通道都在这里）；`harness/model_client.py` 换新供应商只需实现 `stream()` 产出 `Chunk`。
- **改人格与指令**：`config.yaml` 的 `agent.name` / `agent.system_prompt`，不用碰代码。
- **存储升级**：`persistence.py` 换 SQLite/Redis 只需保持 `save/load/list_sessions/delete` 方法形状。

## 测试

```bash
# 端到端冒烟（需先启动服务，离线演示模式即可）
MOCK=1 uv run taskpal &        # 或 start.bat
uv run python tests/smoke_e2e.py
```

覆盖：建会话 → SSE 订阅 → 发需求 → 工具调用 → 权限确认 → 续跑 → 工具真实执行 → 落盘回放 → 删除。

## 致谢与许可

- 引擎能力设计移植自 [mini-harness](https://github.com/FuRuiD/mini-harness)（读改门禁、重试、压缩、子代理；其声明代码可自由使用）。
- 服务端外壳与事件协议移植自 [datawhalechina/mini-workbuddy](https://github.com/datawhalechina/mini-workbuddy)（`code/` 目录允许自由用于学习与商业项目）。
- 上游教程正文（CC BY-NC-SA 4.0）未被复制到本仓库；TaskPal 的全部实现代码为针对本项目的原创编写与适配。
