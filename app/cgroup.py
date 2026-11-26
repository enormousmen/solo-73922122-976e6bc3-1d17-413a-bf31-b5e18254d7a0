"""cgroup v2 读取层。

关键设计：**cgroup 身份用“组目录 inode 号”标识，而不是路径字符串**。
同一路径的组被删除重建后，路径相同但 inode 变了，属于另一个组；
只凭路径会把新组的 memory.events.local 读数算到旧构建头上。
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from .config import Settings


class CgroupNotFoundError(FileNotFoundError):
    """目标 cgroup 组已不存在（被删组）。"""


class CgroupEventsUnreadableError(OSError):
    """组存在但 memory.events.local 不可读。"""


# 本地模拟组的“代际标识”文件名。
# 真实 cgroup kernfs 上组身份就是目录 inode（cgroup ID）且运行期不复用；
# 普通文件系统（overlay/tmpfs）删目录后会立刻复用 inode，
# 因此模拟样例组在创建时写入该文件保存唯一 ID，读取层优先采用。
SIM_ID_FILE = ".cgroup_id"


@dataclass(frozen=True)
class CgroupInspection:
    cgroup_path: str       # 相对根的规范化路径，如 ci/build-123
    absolute_path: str     # 组目录绝对路径
    cgroup_id: int         # 组目录 inode 号（内核 cgroup ID 与该 inode 同号）
    oom_kill: int          # memory.events.local 中的 oom_kill
    raw_content: str       # memory.events.local 原始文本，作为证据保留


class CgroupReader:
    def __init__(self, settings: Settings):
        self._root = Path(settings.cgroup_root).resolve()

    @property
    def root(self) -> Path:
        return self._root

    def resolve_group_dir(self, rel_path: str) -> Path:
        """把相对路径解析到 cgroup 根之下，禁止路径穿越。"""
        rel = PurePosixPath(rel_path)
        if rel.is_absolute():
            rel = PurePosixPath(*rel.parts[1:])
        parts = [p for p in rel.parts if p not in ("", ".")]
        if not parts or ".." in parts:
            raise ValueError(f"非法 cgroup 路径: {rel_path!r}")
        group_dir = (self._root.joinpath(*parts)).resolve()
        # 解析后必须仍在 cgroup 根目录内
        if group_dir != self._root and self._root not in group_dir.parents:
            raise ValueError(f"cgroup 路径越界: {rel_path!r}")
        return group_dir

    # 向后兼容的内部别名
    _resolve_group_dir = resolve_group_dir

    @staticmethod
    def parse_events_local(raw: str) -> dict[str, int]:
        """解析 memory.events.local（逐行 ``key value``）。

        典型内容：
            low 0
            high 0
            max 0
            oom 0
            oom_kill 0
            oom_group_kill 0
        """
        result: dict[str, int] = {}
        for lineno, line in enumerate(raw.splitlines(), start=1):
            line = line.strip()
            if not line:
                continue
            pieces = line.split()
            if len(pieces) != 2:
                raise ValueError(f"无法解析第 {lineno} 行: {line!r}")
            key, value = pieces
            try:
                result[key] = int(value)
            except ValueError as exc:
                raise ValueError(f"第 {lineno} 行计数不是整数: {line!r}") from exc
        if "oom_kill" not in result:
            raise ValueError("memory.events.local 中缺少 oom_kill 字段")
        return result

    def inspect(self, rel_path: str) -> CgroupInspection:
        """读取一个 cgroup 组的当前状态；组不存在时抛 CgroupNotFoundError。"""
        group_dir = self._resolve_group_dir(rel_path)
        try:
            st = group_dir.stat()
        except FileNotFoundError as exc:
            raise CgroupNotFoundError(str(group_dir)) from exc

        # 身份识别：模拟组读代际标识文件；真实环境回退到目录 inode（cgroup ID）
        sim_id_file = group_dir / SIM_ID_FILE
        if sim_id_file.is_file():
            try:
                cgroup_id = int(sim_id_file.read_text(encoding="utf-8").strip())
            except (ValueError, OSError) as exc:
                raise CgroupEventsUnreadableError(
                    f"{sim_id_file} 内容非法: {exc}"
                ) from exc
        else:
            cgroup_id = st.st_ino

        events_file = group_dir / "memory.events.local"
        try:
            raw = events_file.read_text(encoding="utf-8")
        except FileNotFoundError as exc:
            # 组目录还在但控制文件缺失，通常是尚未完成初始化或已被删
            raise CgroupNotFoundError(str(events_file)) from exc
        except OSError as exc:
            raise CgroupEventsUnreadableError(str(events_file)) from exc

        counters = self.parse_events_local(raw)
        normalized = os.path.relpath(group_dir, self._root)
        return CgroupInspection(
            cgroup_path=normalized,
            absolute_path=str(group_dir),
            cgroup_id=cgroup_id,
            oom_kill=counters["oom_kill"],
            raw_content=raw,
        )
