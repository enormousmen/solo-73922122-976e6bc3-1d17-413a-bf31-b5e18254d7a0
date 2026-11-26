"""Pydantic 请求/响应模型。"""

from __future__ import annotations

from typing import Literal, Optional

from pydantic import AliasChoices, BaseModel, ConfigDict, Field

# 结论取值
STATUS_OOM = "oom_occurred"          # 同组 oom_kill 计数增长，OOM 确有发生
STATUS_NO_OOM = "no_oom"             # 退出读数同组且与开工读数相同
STATUS_UNKNOWN = "unknown"           # 读数不足，无法判断

# 结论原因码
REASON_OOM_GROWTH = "oom_kill_increased"
REASON_NO_BASELINE = "missing_start_reading"
REASON_NO_EXIT_READING = "missing_same_group_exit_reading"
REASON_BASELINE_ONLY = "only_start_reading_available"

# ---------------------------------------------------------------------------
# 内存回收（memory.reclaim）请求状态机
#
#   accepted -> writing -> completed            （内核接受写入，未报 EAGAIN）
#                     \-> target_not_reached    （内核返回 EAGAIN，可能已部分回收）
#                     \-> failed                （其他写入错误）
#   accepted -> cancelled          （写入前已登记构建退出）
#            -> group_replaced     （同路径已换成另一个 cgroup 组）
#            -> group_not_found    （写入前原组已不存在）
#            -> identity_missing   （构建从未登记 cgroup 组身份）
#   accepted/writing --重启恢复--> unknown（写入可能已发生但结果未保存）
#
# 除 accepted/writing 外均为终态；同一 request_id 绝不会发生第二次写入。
# ---------------------------------------------------------------------------
RECLAIM_ACCEPTED = "accepted"
RECLAIM_WRITING = "writing"
RECLAIM_COMPLETED = "completed"
RECLAIM_TARGET_NOT_REACHED = "target_not_reached"
RECLAIM_CANCELLED = "cancelled"
RECLAIM_GROUP_REPLACED = "group_replaced"
RECLAIM_GROUP_NOT_FOUND = "group_not_found"
RECLAIM_IDENTITY_MISSING = "identity_missing"
RECLAIM_FAILED = "failed"
RECLAIM_UNKNOWN = "unknown"

# 非终态：正常进程内表示“正在处理/写入”；重启后一律恢复为 unknown。
RECLAIM_INFLIGHT_STATUSES = (RECLAIM_ACCEPTED, RECLAIM_WRITING)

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


class ReclaimRequestIn(BaseModel):
    """值班员发起内存回收的请求体。

    request_id 也允许通过 ``Idempotency-Key`` / ``X-Request-Id`` 请求头携带，
    因此这里允许为空，由路由层合并校验。
    目标字节数字段同时接受常见别名 ``bytes`` / ``size_bytes``。
    """

    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    request_id: Optional[str] = Field(
        default=None,
        min_length=1,
        max_length=200,
        validation_alias=AliasChoices("request_id", "req_id", "idempotency_key"),
        description="请求号（幂等键）；同一请求号至多触发一次 memory.reclaim 写入",
    )
    build_id: str = Field(..., min_length=1, max_length=200, description="仍在运行的构建 ID")
    target_bytes: int = Field(
        ...,
        ge=1,
        le=2**63 - 1,
        validation_alias=AliasChoices("target_bytes", "bytes", "size_bytes", "target"),
        description="期望内核回收的目标字节数（写入 memory.reclaim 的值）",
    )


class ReclaimForBuildIn(BaseModel):
    """``POST /builds/{build_id}/reclaim`` 使用：构建号来自路径。"""

    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    request_id: Optional[str] = Field(
        default=None,
        min_length=1,
        max_length=200,
        validation_alias=AliasChoices("request_id", "req_id", "idempotency_key"),
    )
    target_bytes: int = Field(
        ...,
        ge=1,
        le=2**63 - 1,
        validation_alias=AliasChoices("target_bytes", "bytes", "size_bytes", "target"),
    )


class ReclaimOut(BaseModel):
    """回收请求的持久化结果（按请求号查询）。"""

    request_id: str
    build_id: str
    target_bytes: int
    status: str
    outcome: Optional[str] = None
    ok: bool = False
    reached_target: bool = False
    message: str
    cgroup_path: Optional[str] = None
    cgroup_id: Optional[int] = None
    errno: Optional[int] = None
    error_code: Optional[str] = None
    written_bytes: Optional[int] = None
    created_at: Optional[str] = None
    started_write_at: Optional[str] = None
    updated_at: Optional[str] = None
    completed_at: Optional[str] = None
