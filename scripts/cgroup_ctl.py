"""本地样例 cgroup v2 组管理工具。

真实环境里每个构建独占一个 cgroup v2 组，内核维护 memory.events.local；
本地无 root、/sys/fs/cgroup 只读，因此用普通目录 + 同名控制文件模拟。
组身份依旧取目录 inode 号——删除后重建目录 inode 会变，
与真实“删组后同路径新建组”的语义一致，可直接用于演示换组隔离。

用法：
    python -m scripts.cgroup_ctl create <root> <rel-path> [oom_kill]
    python -m scripts.cgroup_ctl set    <root> <rel-path> <oom_kill>
    python -m scripts.cgroup_ctl recreate <root> <rel-path> [oom_kill]
    python -m scripts.cgroup_ctl remove <root> <rel-path>
    python -m scripts.cgroup_ctl stat   <root> <rel-path>
"""

from __future__ import annotations

import os
import secrets
import sys
from pathlib import Path

# 与 memory.events.local 典型字段保持一致
DEFAULT_COUNTERS = {
    "low": 0,
    "high": 0,
    "max": 0,
    "oom": 0,
    "oom_kill": 0,
    "oom_group_kill": 0,
}


def _new_cgroup_id() -> int:
    """跨进程唯一的模拟 cgroup ID。

    cgroup_ctl 每次以独立进程运行，进程内自增计数器会在换组时重复；
    取 63 位随机正整数，落在 SQLite INTEGER 安全范围内，碰撞概率可忽略。
    真实 cgroup ID 由内核分配，同样为正整数。
    """
    return secrets.randbits(63)


def _events_path(root: str, rel_path: str) -> Path:
    group_dir = Path(root) / rel_path
    return group_dir / "memory.events.local"


def _write_events(group_dir: Path, oom_kill: int) -> None:
    counters = dict(DEFAULT_COUNTERS)
    counters["oom_kill"] = int(oom_kill)
    content = "".join(f"{k} {v}\n" for k, v in counters.items())
    (group_dir / "memory.events.local").write_text(content, encoding="utf-8")


def create_group(root: str, rel_path: str, oom_kill: int = 0) -> int:
    group_dir = Path(root) / rel_path
    group_dir.mkdir(parents=True, exist_ok=False)
    cid = _new_cgroup_id()
    (group_dir / ".cgroup_id").write_text(str(cid), encoding="utf-8")
    _write_events(group_dir, oom_kill)
    return cid


def set_oom_kill(root: str, rel_path: str, oom_kill: int) -> None:
    group_dir = Path(root) / rel_path
    if not group_dir.is_dir():
        raise FileNotFoundError(f"组不存在: {group_dir}")
    _write_events(group_dir, oom_kill)


def recreate_group(root: str, rel_path: str, oom_kill: int = 0) -> int:
    """删除并在同路径重建组（模拟换组），返回新组 inode。"""
    group_dir = Path(root) / rel_path
    if group_dir.exists():
        remove_group(root, rel_path)
    return create_group(root, rel_path, oom_kill)


def remove_group(root: str, rel_path: str) -> None:
    group_dir = Path(root) / rel_path
    events = group_dir / "memory.events.local"
    if events.exists():
        events.unlink()
    marker = group_dir / ".cgroup_id"
    if marker.exists():
        marker.unlink()
    if group_dir.exists():
        group_dir.rmdir()
    # 清理可能残留的空父目录（仅清理 root 之内的）
    root = Path(root).resolve()
    parent = group_dir.parent
    while parent != root and root in parent.parents:
        try:
            parent.rmdir()
        except OSError:
            break
        parent = parent.parent


def stat_group(root: str, rel_path: str) -> None:
    group_dir = Path(root) / rel_path
    if not group_dir.is_dir():
        print(f"MISSING {rel_path}")
        return
    marker = group_dir / ".cgroup_id"
    ino = int(marker.read_text()) if marker.exists() else group_dir.stat().st_ino
    raw = (group_dir / "memory.events.local").read_text(encoding="utf-8")
    oom_kill = next(
        line.split()[1]
        for line in raw.splitlines()
        if line.startswith("oom_kill ")
    )
    print(f"path={rel_path} cgroup_id={ino} oom_kill={oom_kill}")


def main(argv: list[str]) -> int:
    if len(argv) < 4:
        print(__doc__)
        return 2
    cmd, root, rel_path = argv[1], argv[2], argv[3]
    if cmd == "create":
        oom = int(argv[4]) if len(argv) > 4 else 0
        ino = create_group(root, rel_path, oom)
        print(f"created {rel_path} cgroup_id={ino} oom_kill={oom}")
    elif cmd == "set":
        oom = int(argv[4])
        set_oom_kill(root, rel_path, oom)
        print(f"updated {rel_path} oom_kill={oom}")
    elif cmd == "recreate":
        oom = int(argv[4]) if len(argv) > 4 else 0
        old_inode = None
        group_dir = Path(root) / rel_path
        marker = group_dir / ".cgroup_id"
        if group_dir.exists():
            old_inode = int(marker.read_text()) if marker.exists() else group_dir.stat().st_ino
        ino = recreate_group(root, rel_path, oom)
        print(f"recreated {rel_path} old_cgroup_id={old_inode} new_cgroup_id={ino}")
    elif cmd == "remove":
        remove_group(root, rel_path)
        print(f"removed {rel_path}")
    elif cmd == "stat":
        stat_group(root, rel_path)
    else:
        print(f"未知命令: {cmd}")
        print(__doc__)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
