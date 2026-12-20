"""TaskPal 内置工具集（自研实现，能力设计对标 mini-harness 的 9 工具）。

每个工具 = 名字 + 描述 + Pydantic 参数模型 + 异步执行函数。
文件类工具统一走 harness.guard.FileGuard（路径校验 + 读改门禁）；
危险工具（run_command / run_subagent）标记 risky=True，由引擎借确认通道询问用户。
"""

from __future__ import annotations

import asyncio
import fnmatch
import json
import os
import re
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from .guard import FileGuard, PermissionDenied

# ---------- 结果与定义 ----------

@dataclass
class ToolResult:
    """一次工具执行的产物：交给模型的内容 + 成败标记。"""

    content: str
    ok: bool
    tag: str = "ok"


@dataclass
class ToolDef:
    name: str
    description: str
    parameters: type[BaseModel]
    function: Callable[..., Awaitable[str]]
    risky: bool = False


# ---------- 渲染辅助（对齐 mini-harness 的行为）----------

LINE_NO = re.compile(r"^\s*\d+\t")
MORE = "[下一段"
HIT = re.compile(r"^\[(.+?)\]: (\d+): ")


def _split_lines(content: str) -> list[str]:
    if not content:
        return []
    lines = content.replace("\r\n", "\n").split("\n")
    if lines and not lines[-1]:
        lines.pop()
    return lines


def _render_lines(path: Path, offset: int | None, limit: int | None, read_limit: int) -> tuple[str, bool]:
    """cat -n 风格渲染；返回 (内容, 是否读到了文件末尾)。"""
    try:
        content = path.read_text(encoding="utf-8")
    except UnicodeDecodeError:
        size = path.stat().st_size
        return f"[二进制或非 UTF-8 文件，{size} 字节，不显示内容]", True
    lines = _split_lines(content)
    total = len(lines)
    if total == 0:
        return "[文件为空（0 行）]", True

    start = (offset if offset else 1) - 1
    end = start + limit if limit else total
    window = lines[start:end]
    if not window:
        raise ValueError(f"offset {offset} 超出文件长度（共 {total} 行），取 1 到 {total} 之间")

    out: list[str] = []
    used = 0
    for lineno, line in enumerate(window, start + 1):
        render = f"{lineno:>6}\t{line}"
        out.append(render)
        used += len(render)
        if used >= read_limit:
            break
    last = start + len(out)
    body = "\n".join(out)
    reach_end = last >= total
    if not reach_end:
        body += f"\n\n{MORE} {start + 1}-{last} / 共 {total} 行，用 offset={last + 1} 继续]"
    return body, reach_end


def _atomic_write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(path.name + ".tmp")
    try:
        temp.write_text(content, errors="replace", encoding="utf-8")
        os.replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)


def _strip_line_no(content: str) -> str:
    lines = _split_lines(content)
    if not lines:
        return content
    if all(LINE_NO.match(line) for line in lines if line.strip()):
        return "\n".join(LINE_NO.sub("", line) for line in lines)
    return content


# ---------- 工具参数模型 ----------


class GlobFileInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    pattern: str = Field(min_length=1, description="文件名模式，不带 / 时在所有子目录里找（如 *.py）；带 / 时限定目录（如 src/*.py）")
    path: str = Field(".", description="起点目录，相对工作区")


class GrepFileInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    pattern: str = Field(min_length=1, description="正则表达式")
    path: str = Field(".", description="起点目录或文件")
    glob: str | None = Field(None, description="只搜匹配该文件名模式的文件（如 *.py）")

    @field_validator("pattern")
    @classmethod
    def _valid_regex(cls, v: str) -> str:
        try:
            re.compile(v)
        except re.error as e:
            raise ValueError(f"非法正则: {e}") from e
        return v


class ReadFileInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    file_path: str = Field(min_length=1, description="要读的文件路径")
    offset: int | None = Field(None, ge=1, description="从第几行开始读（1 起）")
    limit: int | None = Field(None, ge=1, description="要读多少行")


class WriteFileInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    file_path: str = Field(min_length=1, description="要创建/写入的文件路径")
    content: str = Field(description="要写入的完整内容")
    overwrite: bool = Field(False, description="整体覆盖已有文件时才设 true，且必须先完整读过")


class EditFileInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    file_path: str = Field(min_length=1, description="要编辑的文件路径")
    old_string: str = Field(min_length=1, description="要替换的原文（精确匹配，不带行号前缀）")
    new_string: str = Field(description="替换后的内容（不带行号前缀）")
    replace_all: bool = Field(False, description="原文出现多次时是否全部替换")

    @model_validator(mode="after")
    def _not_same(self) -> "EditFileInput":
        if self.old_string == self.new_string:
            raise ValueError("old_string 与 new_string 相同")
        return self


class RunCommandInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    command: str = Field(min_length=1, description="要执行的命令")
    timeout: int = Field(0, ge=0, description="超时秒数；0 用全局默认")


class AskUserInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    question: str = Field(min_length=1, description="要向用户提出的问题，一句话说清")
    options: list[str] = Field(default_factory=list, description="候选项；给了就点按钮选，留空自由作答")
    answer: str = Field("", description="用户交回的答案（前端填，模型不填）")


class TaskItem(BaseModel):
    model_config = ConfigDict(extra="forbid")
    subject: str = Field(min_length=1, description="任务内容")
    state: str = Field("pending", description="pending | in_progress | completed")


class TaskListInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    items: list[TaskItem] = Field(min_length=1, max_length=50, description="完整任务清单（每次全量提交）")

    @model_validator(mode="after")
    def _one_in_progress(self) -> "TaskListInput":
        if sum(1 for t in self.items if t.state == "in_progress") > 1:
            raise ValueError("同时只能有一项 in_progress")
        return self


# ---------- 工具集装配 ----------

class Toolset:
    """一个会话的全部工具 + 共享的门禁/任务状态。

    状态挂在 Toolset 上（每会话一个实例），同一会话里的多轮共享；
    门禁的"读过才能改"因此跨轮生效。
    """

    def __init__(
        self,
        workspace: Path,
        *,
        max_read_size: int = 512_000,
        read_limit: int = 60_000,
        bash_limit: int = 30_000,
        max_hits: int = 200,
        clip_limit: int = 40_000,
        diff_echo_lines: int = 40,
        shell_timeout: int = 60,
        track_files: bool = True,
        subagent_factory: Callable[[str, str, str], Awaitable[str]] | None = None,
    ) -> None:
        self.guard = FileGuard(workspace)
        self.max_read_size = max_read_size
        self.read_limit = read_limit
        self.bash_limit = bash_limit
        self.max_hits = max_hits
        self.clip_limit = clip_limit
        self.diff_echo_lines = diff_echo_lines
        self.shell_timeout = shell_timeout
        self.track_files = track_files
        self.subagent_factory = subagent_factory
        self.tasks: list[dict[str, str]] = []       # 任务清单（run_tasks 维护）
        self.tools: list[ToolDef] = [
            ToolDef("glob_file", "按文件名模式找文件（递归），返回按修改时间排序的路径列表", GlobFileInput, self._glob_file),
            ToolDef("grep_file", "在文件内容里搜正则，返回 [路径]: 行号: 内容 列表", GrepFileInput, self._grep_file),
            ToolDef(
                "read_file",
                "读文件，输出带 cat -n 风格行号（仅供查看，绝不能复制进 edit_file）。"
                "不带 offset/limit 时整读；超大文件会被截断并提示续读位置。",
                ReadFileInput, self._read_file,
            ),
            ToolDef(
                "write_file",
                "创建新文件并写入内容。要整体覆盖已有文件，必须先完整读过并传 overwrite=true；局部修改用 edit_file。",
                WriteFileInput, self._write_file,
            ),
            ToolDef(
                "edit_file",
                "把文件里一段原文精确替换为新内容。必须先读过该文件且读后未被改动。"
                "成功后回显改动位置的行号与内容。",
                EditFileInput, self._edit_file,
            ),
            ToolDef(
                "run_command",
                "在工作区目录执行一条终端命令并返回 stdout/stderr 与退出码。每次调用都是新进程，工作目录不保留。"
                "需要用户确认。",
                RunCommandInput, self._run_command, risky=True,
            ),
            ToolDef(
                "ask_user",
                "信息不足或需要在几个方案里选一个时，向用户提问并等待回答。能自己判断时不要调用。",
                AskUserInput, self._ask_user, risky=True,
            ),
            ToolDef(
                "run_tasks",
                "建立/更新任务清单（全量提交）。两步以上的任务先用它建清单，做完一项更新一项。",
                TaskListInput, self._run_tasks,
            ),
        ]
        if self.subagent_factory is not None:
            self.tools.append(ToolDef(
                "run_subagent",
                "把一个可分离的子任务分派给子代理并等它的报告。子代理有独立轮次，只返回摘要。"
                "子任务无法真正分离时不要用——子代理不免费。需要用户确认。",
                SubAgentInput, self._run_subagent, risky=True,
            ))

    # ---- 名册 ----

    def api_schema(self) -> list[dict[str, Any]]:
        """OpenAI tools 参数格式。"""
        return [
            {
                "type": "function",
                "function": {
                    "name": t.name,
                    "description": t.description,
                    "parameters": t.parameters.model_json_schema(),
                },
            }
            for t in self.tools
        ]

    def registry(self) -> dict[str, ToolDef]:
        return {t.name: t for t in self.tools}

    def clip(self, text: str) -> str:
        if len(text) <= self.clip_limit:
            return text
        return text[: self.clip_limit] + f"\n.....已截断（原 {len(text)} 字符）"

    # ---- 门禁与记录（委托 FileGuard）----

    def _gate(self, name: str, args: Any) -> ToolResult | None:
        if not self.track_files:
            return None
        file_path = getattr(args, "file_path", None)
        if file_path is None:
            return None
        try:
            msg = self.guard.gate(name, file_path, overwrite=bool(getattr(args, "overwrite", False)))
        except PermissionDenied as e:
            return ToolResult(f"[访问拒绝]: {e}", False, "denied")
        if msg is None:
            return None
        return self._deny_with_content(str(args.file_path), msg)

    def _deny_with_content(self, file_path: str, msg: str) -> ToolResult:
        """拒绝时把文件当前内容附上，模型读完即可自纠。"""
        try:
            real = self.guard.validate_read(file_path)
            body, _ = _render_lines(real, None, None, self.read_limit)
            self.guard.record_read(file_path, body)
            return ToolResult(f"{msg}\n\n{file_path} 当前内容:\n{body}", False, "gate")
        except Exception:  # noqa: BLE001
            return ToolResult(f"{msg}\n\n[无法显示文件内容，先用 read_file 读取再重试]", False, "gate")

    def _record(self, name: str, args: Any, content: str) -> str:
        if not self.track_files:
            return content
        if name == "read_file":
            self.guard.record_read(str(args.file_path), content)
        elif name == "grep_file":
            for m in set(HIT.findall(content)):
                path = m[0] if isinstance(m, tuple) else m
                self.guard.record_read(path, "")   # 片段级：标已读（partial 级别由 record_read 推断）
        elif name in ("write_file", "edit_file"):
            self.guard.record_edit(name, str(args.file_path))
        return content

    # ---- 执行入口 ----

    async def execute(self, name: str, arguments: str) -> ToolResult:
        """模型的一次工具调用 → ToolResult。任何失败都变成结果文本，不抛异常。"""
        tool = self.registry().get(name)
        if tool is None:
            return ToolResult(f"[未知工具]: {name} 不在工具清单里", False, "unknown_tool")
        try:
            args = tool.parameters.model_validate_json(arguments)
        except ValidationError as e:
            return ToolResult(f"[参数错误]: 无法解析 JSON 参数: {e}", False, "invalid_args")
        gate = self._gate(name, args)
        if gate is not None:
            return gate
        try:
            raw = await tool.function(args)
        except PermissionDenied as e:
            return ToolResult(f"[访问拒绝]: {e}", False, "denied")
        except Exception as e:  # noqa: BLE001
            return ToolResult(f"[执行失败]: {type(e).__name__}: {e}", False, "execute_failed")
        raw = self._record(name, args, raw)
        return ToolResult(self.clip(raw), True, "ok")

    # ---- 文件工具 ----

    async def _glob_file(self, args: GlobFileInput) -> str:
        base = self.guard.validate_read(args.path)
        pattern = args.pattern
        if "/" not in pattern:
            pattern = "**/" + pattern
        matches: list[Path] = []
        try:
            for rel in base.glob(pattern):
                real = rel.resolve()
                if real.is_file():
                    matches.append(real)
        except (OSError, ValueError) as e:
            return f"[glob 失败]: {e}"
        matches = sorted(set(matches), key=lambda p: p.stat().st_mtime if p.exists() else 0, reverse=True)
        return "\n".join(str(m) for m in matches[:500]) if matches else "no matches"

    async def _grep_file(self, args: GrepFileInput) -> str:
        base = self.guard.validate_read(args.path)
        regex = re.compile(args.pattern)
        targets: list[Path]
        if base.is_file():
            targets = [base]
        else:
            targets = []
            for root, dirs, files in os.walk(base):
                dirs[:] = [d for d in dirs if not d.startswith(".")]
                for name in files:
                    full = Path(root) / name
                    try:
                        real = full.resolve()
                    except OSError:
                        continue
                    if self.guard._is_denied(real):
                        continue
                    if args.glob and not fnmatch.fnmatch(name, args.glob):
                        continue
                    targets.append(real)
        hits: list[str] = []
        truncated = False
        for fp in targets:
            if truncated:
                break
            try:
                with open(fp, "r", errors="replace", encoding="utf-8") as f:
                    for lineno, line in enumerate(f, 1):
                        if regex.search(line):
                            hits.append(f"[{fp}]: {lineno}: {line.rstrip()}")
                            if len(hits) >= self.max_hits:
                                truncated = True
                                break
            except OSError:
                continue
        if truncated:
            hits.append(f"\n..... 已达 {self.max_hits} 条上限，收窄 pattern 或 glob")
        return "\n".join(hits) if hits else "no matches"

    async def _read_file(self, args: ReadFileInput) -> str:
        real = self.guard.validate_read(args.file_path)
        if not real.is_file():
            raise FileNotFoundError(f"文件不存在: {real}")
        blind = args.offset is None and args.limit is None
        if blind and real.stat().st_size >= self.max_read_size:
            raise ValueError(f"文件 {real.stat().st_size} 字节超过盲读上限 {self.max_read_size}，请用 offset/limit 分页读")
        body, _ = _render_lines(real, args.offset, args.limit, self.read_limit)
        return body

    async def _write_file(self, args: WriteFileInput) -> str:
        real = self.guard.validate_write(args.file_path)
        existed = real.is_file()
        _atomic_write(real, args.content)
        n = len(_split_lines(args.content))
        verb = "覆盖写入" if existed else "创建"
        return f"{verb} {real}（{n} 行，{len(args.content)} 字符）"

    async def _edit_file(self, args: EditFileInput) -> str:
        real = self.guard.validate_write(args.file_path)
        if not real.is_file():
            raise FileNotFoundError(f"文件不存在: {real}")
        try:
            content = real.read_text(encoding="utf-8")
        except UnicodeDecodeError as e:
            raise ValueError(f"文件不是合法 UTF-8（字节 {e.start}），edit_file 会损坏它") from e

        old = args.old_string
        if old not in content:
            stripped = _strip_line_no(old)
            if stripped != old and stripped in content:
                old = stripped
            else:
                raise ValueError(f"old_string 在 {real} 里找不到（注意要精确原文，不含行号前缀）")
        if not args.replace_all and content.count(old) > 1:
            raise ValueError(f"old_string 出现了 {content.count(old)} 次；要全改请传 replace_all=true")
        idx = content.index(old)
        start_line = content[:idx].count("\n") + 1
        new_content = content.replace(old, args.new_string) if args.replace_all else content.replace(old, args.new_string, 1)
        _atomic_write(real, new_content)
        old_n, new_n = len(_split_lines(old)), len(_split_lines(args.new_string))
        head = f"替换 {content.count(old) if args.replace_all else 1} 处，文件现在 {len(_split_lines(new_content))} 行（{old_n} -> {new_n} 行）"
        shown = _split_lines(args.new_string)[: self.diff_echo_lines]
        body = "\n".join(f"{start_line + i:>6}\t{line}" for i, line in enumerate(shown))
        if new_n > self.diff_echo_lines:
            body += f"\n[只显示前 {self.diff_echo_lines} 行改动]"
        return head + "\n" + body

    # ---- 命令 ----

    @staticmethod
    def _decode(raw: bytes) -> str:
        for enc in ("utf-8", "gbk"):
            try:
                return raw.decode(enc)
            except UnicodeDecodeError:
                continue
        return raw.decode("utf-8", "replace")

    async def _run_command(self, args: RunCommandInput) -> str:
        command = args.command.strip()
        timeout = args.timeout if args.timeout > 0 else self.shell_timeout
        FORBIDDEN = ("format ", "rm -rf /", "shutdown", "mkfs", "del /f /s /q c:", "diskpart")
        if any(m in command.lower() for m in FORBIDDEN):
            return f"[安全拦截]: 明显破坏性的命令被拒绝: {command}"
        try:
            proc = await asyncio.create_subprocess_shell(
                command,
                cwd=str(self.guard.workspace),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            out, err = await asyncio.wait_for(proc.communicate(), timeout=timeout)
        except asyncio.TimeoutError:
            raise TimeoutError(f"命令超时（>{timeout}s），已终止")
        stdout, stderr = self._decode(out), self._decode(err)
        parts = [f"$ {command}", f"[exit code: {proc.returncode}]"]
        if stdout.strip():
            parts.append(stdout.strip()[: self.bash_limit])
        if stderr.strip():
            parts.append(f"[stderr] {stderr.strip()[:2000]}")
        return "\n".join(parts)[: self.bash_limit + 3000]

    # ---- 问答与任务清单 ----

    async def _ask_user(self, args: AskUserInput) -> str:
        answer = (args.answer or "").strip()
        if not answer:
            return "用户没有作答。换一种方式继续，或直接给出建议。"
        return f"用户对「{args.question}」的回答：{answer}"

    async def _run_tasks(self, args: TaskListInput) -> str:
        self.tasks = [t.model_dump() for t in args.items]
        lines = [f"[{'x' if t.state == 'completed' else ('>' if t.state == 'in_progress' else ' ')}] {t.subject} ({t.state})" for t in args.items]
        return "任务清单已更新：\n" + "\n".join(lines)

    # ---- 子代理 ----

    async def _run_subagent(self, args: "SubAgentInput") -> str:
        if self.subagent_factory is None:
            return "[子代理不可用]: 服务端未装配 subagent_factory"
        report = await self.subagent_factory(args.agent_type, args.task_description, args.prompt)
        if len(report) > self.clip_limit:
            report = report[: self.clip_limit] + f"\n.....已截断（原 {len(report)} 字符）"
        return report


class SubAgentInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    task_description: str = Field(min_length=1, max_length=200, description="子任务目标，一句话说清")
    prompt: str = Field(min_length=1, max_length=4000, description="交给子代理的完整指令与上下文")
    agent_type: str = Field(description="子代理类型：explore_agent（只读探查）/ coding_agent（写码改文件）/ planning_agent（出方案文档）")
