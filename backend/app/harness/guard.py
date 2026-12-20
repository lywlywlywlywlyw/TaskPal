"""文件访问守卫：移植自 mini-harness 的 path.py + box.py 门禁逻辑。

三道防线：
  1. validate_read  读取限定工作区，敏感文件（.env/*.key/.ssh 等）直接拒绝
  2. validate_write 写入限定工作区
  3. gate           改前门禁：edit 需先读且文件未变；write 覆盖需完整读过

门禁状态（哪些文件读过、内容指纹）挂在 FileGuard 实例上，
每个会话一个实例 —— 会话内 Agent 看到的文件状态彼此可见，跨会话隔离。
"""

from __future__ import annotations

import fnmatch
import hashlib
from dataclasses import dataclass
from pathlib import Path

# 敏感文件：绝不让模型读到（工作区内也挡）
DENY_NAME = (
    ".env", ".env.*", "*.pem", "*.key", "id_rsa*", "id_ed25519*",
    "id_ecdsa*", ".netrc", ".npmrc", ".pypirc", "*credential*", "*secret*",
)
DENY_DIRS = (".ssh", ".aws", ".gnupg")

LEVEL_FULL = "full"      # 完整读过（覆盖写允许）
LEVEL_PARTIAL = "partial"  # 只看过片段（只允许 edit）


@dataclass
class FileRecord:
    """一个被读过的文件的快照：修改时间 + 内容指纹 + 阅读深度。"""

    mtime: float
    digest: str
    level: str
    edits: int = 0


class PermissionDenied(PermissionError):
    """门禁拒绝：消息要写清原因和下一步（模型收到后会自纠）。"""


def _digest(p: Path) -> str:
    h = hashlib.md5()
    with p.open("rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


class FileGuard:
    """会话级文件守卫：路径校验 + 读改追踪。"""

    def __init__(self, workspace: Path) -> None:
        self.workspace = Path(workspace).resolve()
        self.reads: dict[str, FileRecord] = {}

    # ---------- 路径校验（移植 path.py）----------

    def _resolve(self, path: str | Path) -> Path:
        p = Path(path)
        if not p.is_absolute():
            p = self.workspace / p
        return p.resolve()

    def _is_denied(self, real: Path) -> bool:
        if any(part in real.parts[:-1] for part in DENY_DIRS):
            return True
        return any(fnmatch.fnmatch(real.name, pat) for pat in DENY_NAME)

    def validate_read(self, path: str | Path) -> Path:
        real = self._resolve(path)
        if self.workspace not in real.parents and real != self.workspace:
            raise PermissionDenied(f"[访问拒绝] 读取限定在工作区 {self.workspace} 内，实际: {real}")
        if self._is_denied(real):
            raise PermissionDenied(f"[访问拒绝] 敏感文件禁止读取: {real.name}")
        return real

    def validate_write(self, path: str | Path) -> Path:
        real = self._resolve(path)
        if self.workspace not in real.parents and real != self.workspace:
            raise PermissionDenied(f"[访问拒绝] 写入限定在工作区 {self.workspace} 内，实际: {real}")
        if self._is_denied(real):
            raise PermissionDenied(f"[访问拒绝] 禁止写入敏感文件: {real.name}")
        return real

    # ---------- 阅读追踪（移植 box.py 的 _mark/_fresh）----------

    def _mark(self, key: str, level: str) -> None:
        p = Path(key)
        try:
            mtime, digest = p.stat().st_mtime, _digest(p)
        except OSError:
            return
        old = self.reads.get(key)
        if level == LEVEL_FULL or (old and old.level == LEVEL_FULL):
            level = LEVEL_FULL
        self.reads[key] = FileRecord(mtime, digest, level, old.edits if old else 0)

    def _fresh(self, key: str) -> bool:
        """文件自上次读取后是否没有变化（指纹比对）。"""
        rec = self.reads.get(key)
        if rec is None:
            return False
        p = Path(key)
        try:
            if p.stat().st_mtime == rec.mtime:
                return True
            return _digest(p) == rec.digest
        except OSError:
            return False

    # ---------- 改前门禁（移植 box.py 的 _gate）----------

    def gate(self, tool: str, file_path: str, overwrite: bool = False) -> str | None:
        """返回 None 放行；返回拒绝消息（附当前文件内容提示）。"""
        key = str(self._resolve(file_path))
        exists = Path(key).is_file()
        if not exists:
            return None

        if tool == "edit_file":
            if key not in self.reads:
                return f"[需先读取] 本会话还没读过 {file_path}，先用 read_file 读取再重试"
            if not self._fresh(key):
                return f"[内容已变] {file_path} 在你上次读取后被修改过，重新读取当前内容再重试"

        elif tool == "write_file":
            if not overwrite:
                return (
                    f"[文件已存在] {file_path} 已存在。要整体覆盖请先完整读取该文件"
                    f"再传 overwrite=true；只改局部请用 edit_file"
                )
            rec = self.reads.get(key)
            if rec is None or rec.level != LEVEL_FULL:
                return f"[需完整读取] 覆盖会销毁整个文件，先用 read_file 完整读过 {file_path} 再重试"
            if not self._fresh(key):
                return f"[内容已变] {file_path} 在你上次读取后被修改过，重新读取当前内容再重试"
        return None

    def record_read(self, file_path: str, output: str) -> None:
        """记录一次读取（带分页提示的视为部分阅读）。"""
        key = str(self._resolve(file_path))
        level = LEVEL_PARTIAL if "[下一段" in output or "offset" in output else LEVEL_FULL
        self._mark(key, level)

    def record_edit(self, tool: str, file_path: str) -> None:
        """记录一次写入：写文件=完整状态；编辑后保持原状态+计数。"""
        key = str(self._resolve(file_path))
        old = self.reads.get(key)
        edits = (old.edits if old else 0) + 1
        level = LEVEL_FULL if tool == "write_file" else (old.level if old else LEVEL_FULL)
        self._mark(key, level)
        if key in self.reads:
            self.reads[key].edits = edits
