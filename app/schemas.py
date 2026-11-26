"""Pydantic 请求/响应模型。"""

from __future__ import annotations

from typing import Literal, Optional

from pydantic import BaseModel, Field

# 结论取值
STATUS_OOM = "oom_occurred"          # 同组 oom_kill 计数增长，OOM 确有发生
STATUS_NO_OOM = "no_oom"             # 退出读数同组且与开工读数相同
STATUS_UNKNOWN = "unknown"           # 读数不足，无法判断

# 结论原因码
REASON_OOM_GROWTH = "oom_kill_increased"
REASON_NO_BASELINE = "missing_start_reading"
REASON_NO_EXIT_READING = "missing_same_group_exit_reading"
REASON_BASELINE_ONLY = "only_start_reading_available"

Lifecycle = Literal["start", "finish"]
ReadingKind = Literal["start", "sample", "finish"]


class NotificationIn(BaseModel):
    """运行器在进程启动前 / 退出后发来的通知。"""

    build_id: str = Field(..., min_length=1, max_length=200, description="构建 ID（全局唯一）")
    lifecycle: Lifecycle = Field(..., description="start=进程启动前，finish=进程退出后")
    cgroup_path: str = Field(
        ...,
        min_length=1,
        max_length=4096,
        description="相对 cgroup v2 根的组路径，例如 ci/build-123",
    )
    cgroup_id: Optional[int] = Field(
        default=None,
        description="运行器侧记录的组标识（cgroup 目录 inode 号），可选；"
        "与服务端实测不一致时拒绝并记录事件，防止错认组。",
    )


class ReadingOut(BaseModel):
    id: int
    kind: ReadingKind
    source: str
    cgroup_path: str
    cgroup_id: int
    oom_kill: int
    raw_content: str
    created_at: str


class EventOut(BaseModel):
    id: int
    event_type: str
    cgroup_path: Optional[str]
    cgroup_id: Optional[int]
    detail: str
    created_at: str


class BuildStatusOut(BaseModel):
    build_id: str
    status: Literal["oom_occurred", "no_oom", "unknown", "in_progress"]
    reason_code: Optional[str]
    reason: str
    baseline_oom_kill: Optional[int]
    max_oom_kill: Optional[int]
    cgroup_path: Optional[str]
    cgroup_id: Optional[int]
    started_at: Optional[str]
    finished_at: Optional[str]
    evidence_files: list[str]
    same_group_reading_count: int
    readings: list[ReadingOut]
    events: list[EventOut]


class NotificationAck(BaseModel):
    build_id: str
    accepted: bool
    duplicate: bool
    cgroup_id: Optional[int]
    oom_kill: Optional[int]
    reading_id: Optional[int]
    message: str
