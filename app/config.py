"""运行配置，全部来自环境变量，便于 Docker Compose 覆盖。"""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    # cgroup v2 根目录。真实环境为 /sys/fs/cgroup；本地演示指向样例临时目录。
    cgroup_root: str = "/sys/fs/cgroup"
    # SQLite 数据库文件（持久化，重启后结论仍可查）。
    db_path: str = "/data/oom.db"
    # 证据快照落盘目录（oom_kill 增长时保存原始 memory.events.local 文本）。
    evidence_dir: str = "/data/evidence"
    # 后台采样间隔（秒）。
    sample_interval: float = 5.0
    # 是否启动后台采样循环。
    sampler_enabled: bool = True
    # 采样时是否对已经结束的构建补采（通常不需要，默认关闭）。
    sample_finished: bool = False


def _as_bool(value: str | None, default: bool) -> bool:
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def get_settings() -> Settings:
    """每次调用从环境变量重新读取，方便测试中 monkeypatch。"""
    return Settings(
        cgroup_root=os.environ.get("CGROUP_ROOT", "/sys/fs/cgroup"),
        db_path=os.environ.get("DB_PATH", "/data/oom.db"),
        evidence_dir=os.environ.get("EVIDENCE_DIR", "/data/evidence"),
        sample_interval=float(os.environ.get("SAMPLE_INTERVAL", "5")),
        sampler_enabled=_as_bool(os.environ.get("SAMPLER_ENABLED"), True),
        sample_finished=_as_bool(os.environ.get("SAMPLE_FINISHED"), False),
    )
