"""内存回收（memory.reclaim + 请求号幂等）服务层测试。"""

from __future__ import annotations

import asyncio
import errno
import os
import threading
import time

import pytest

from app.cgroup import CgroupReader
from app.config import Settings
from app.database import Database
from app.reclaim import (
    CgroupGenerationMismatchError,
    CgroupReclaimer,
    ReclaimWriteResult,
)
from app.service import (
    OomService,
    ReclaimRequestConflictError,
)
from scripts.cgroup_ctl import create_group, set_eagain

REL_A = "ci/build-a"
REL_B = "ci/build-b"


# ---------------------------------------------------------------------------
# 测试替身
# ---------------------------------------------------------------------------


class FakeReclaimer:
    """可计数、可阻塞、可注入 EAGAIN 的回收写入替身。"""

    def __init__(self, *, blocking: bool = False, eagain: bool = False, work_seconds: float = 0.0):
        self.blocking = blocking
        self.eagain = eagain
        self.work_seconds = work_seconds
        self.calls: list[dict] = []
        self._calls_lock = threading.Lock()
        self.entered = threading.Event()
        self.release = threading.Event()
        if not blocking:
            self.release.set()

    def reclaim(self, rel_path, target_bytes, expected_cgroup_id=None):
        with self._calls_lock:
            self.calls.append(
                {
                    "rel_path": rel_path,
                    "target_bytes": target_bytes,
                    "expected_cgroup_id": expected_cgroup_id,
                }
            )
        self.entered.set()
        if not self.release.wait(timeout=5):
            raise RuntimeError("FakeReclaimer 等待 release 超时（测试自身问题）")
        if self.work_seconds:
            time.sleep(self.work_seconds)
        if self.eagain:
            raise BlockingIOError(
                errno.EAGAIN, os.strerror(errno.EAGAIN), "memory.reclaim"
            )
        return ReclaimWriteResult(
            written_bytes=len(str(target_bytes)) + 1,
            cgroup_id=expected_cgroup_id or 0,
        )


def _settings(paths) -> Settings:
    return Settings(
        cgroup_root=paths["root"],
        db_path=paths["db"],
        evidence_dir=paths["evidence"],
        sample_interval=1.0,
        sampler_enabled=False,
    )


async def _start_service(paths, reclaimer=None):
    settings = _settings(paths)
    db = Database(settings.db_path)
    reader = CgroupReader(settings)
    svc = OomService(settings, db, reader, reclaimer=reclaimer)
    await svc.start()
    return svc


def _run_scenario(coro_fn):
    return asyncio.run(coro_fn())


# ---------------------------------------------------------------------------
# 正常写入 / 幂等 / 冲突
# ---------------------------------------------------------------------------


def test_reclaim_writes_exact_bytes_to_original_group(paths):
    async def scenario():
        svc = await _start_service(paths)
        try:
            gid = create_group(paths["root"], REL_A, 0)
            ack = await svc.handle_notification("b1", "start", REL_A, gid)
            assert ack["accepted"]

            out = await svc.submit_reclaim(
                request_id="req-1", build_id="b1", target_bytes=536870912
            )
            assert out["status"] == "completed"
            assert out["ok"] is True and out["reached_target"] is True
            assert out["cgroup_id"] == gid

            # 模拟 memory.reclaim 是普通文件：内容必须恰好是目标字节数
            content = open(
                os.path.join(paths["root"], REL_A, "memory.reclaim"),
                encoding="utf-8",
            ).read()
            assert content == "536870912"
            assert int(content.strip()) == 536870912

            got = await svc.get_reclaim("req-1")
            assert got["status"] == "completed" and got["target_bytes"] == 536870912
        finally:
            await svc.stop()

    _run_scenario(scenario)


def test_same_request_id_only_one_write_and_replays(paths):
    fake = FakeReclaimer()

    async def scenario():
        svc = await _start_service(paths, fake)
        try:
            gid = create_group(paths["root"], REL_A, 0)
            await svc.handle_notification("b2", "start", REL_A, gid)
            for _ in range(3):
                out = await svc.submit_reclaim(
                    request_id="req-dup", build_id="b2", target_bytes=4096
                )
                assert out["status"] == "completed"
            assert len(fake.calls) == 1
            assert fake.calls[0]["target_bytes"] == 4096
            assert fake.calls[0]["expected_cgroup_id"] == gid
        finally:
            await svc.stop()

    _run_scenario(scenario)


def test_same_request_id_changed_params_conflict(paths):
    fake = FakeReclaimer()

    async def scenario():
        svc = await _start_service(paths, fake)
        try:
            gid = create_group(paths["root"], REL_A, 0)
            await svc.handle_notification("b3", "start", REL_A, gid)
            await svc.submit_reclaim(
                request_id="req-c", build_id="b3", target_bytes=4096
            )
            with pytest.raises(ReclaimRequestConflictError) as excinfo:
                await svc.submit_reclaim(
                    request_id="req-c", build_id="b3", target_bytes=8192
                )
            assert excinfo.value.record["request_id"] == "req-c"
            # 改 build_id 同样冲突
            with pytest.raises(ReclaimRequestConflictError):
                await svc.submit_reclaim(
                    request_id="req-c", build_id="other", target_bytes=4096
                )
            assert len(fake.calls) == 1
        finally:
            await svc.stop()

    _run_scenario(scenario)


def test_concurrent_same_request_id_triggers_single_write(paths):
    fake = FakeReclaimer(work_seconds=0.05)

    async def scenario():
        svc = await _start_service(paths, fake)
        try:
            gid = create_group(paths["root"], REL_A, 0)
            await svc.handle_notification("b4", "start", REL_A, gid)
            results = await asyncio.gather(
                *[
                    svc.submit_reclaim(
                        request_id="req-g", build_id="b4", target_bytes=1024
                    )
                    for _ in range(12)
                ]
            )
            assert len(fake.calls) == 1
            assert all(r["status"] == "completed" for r in results)
        finally:
            await svc.stop()

    _run_scenario(scenario)


# ---------------------------------------------------------------------------
# 退出取消 / 换组隔离
# ---------------------------------------------------------------------------


def test_finish_registered_before_write_cancels(paths):
    fake = FakeReclaimer()

    async def scenario():
        svc = await _start_service(paths, fake)
        try:
            gid = create_group(paths["root"], REL_A, 0)
            await svc.handle_notification("b5", "start", REL_A, gid)
            await svc.handle_notification("b5", "finish", REL_A, gid)

            out = await svc.submit_reclaim(
                request_id="req-fin", build_id="b5", target_bytes=4096
            )
            assert out["status"] == "cancelled"
            assert out["error_code"] == "build_already_finished"
            assert fake.calls == []
            # 同号重送（同参数）依旧是取消，不会补写
            out2 = await svc.submit_reclaim(
                request_id="req-fin", build_id="b5", target_bytes=4096
            )
            assert out2["status"] == "cancelled"
            assert fake.calls == []
        finally:
            await svc.stop()

    _run_scenario(scenario)


def test_group_replaced_means_old_request_never_writes_new_group(paths):
    fake = FakeReclaimer()

    async def scenario():
        svc = await _start_service(paths, fake)
        try:
            old_gid = create_group(paths["root"], REL_A, 0)
            await svc.handle_notification("b6", "start", REL_A, old_gid)
            # 同路径删组重建（新代际）
            from scripts.cgroup_ctl import recreate_group

            new_gid = recreate_group(paths["root"], REL_A, 0)
            assert new_gid != old_gid

            out = await svc.submit_reclaim(
                request_id="req-swap", build_id="b6", target_bytes=4096
            )
            assert out["status"] == "group_replaced"
            assert fake.calls == []

            # 新组的 memory.reclaim 必须保持为空
            content = open(
                os.path.join(paths["root"], REL_A, "memory.reclaim"),
                encoding="utf-8",
            ).read()
            assert content == ""
        finally:
            await svc.stop()

    _run_scenario(scenario)


def test_swap_then_sample_sets_finished_at_still_reports_group_replaced(paths):
    """现有 OOM 换组流程会先 sample（置 finished_at 但不置 finish_notified）。

    此后发起回收，仍应精确识别为 group_replaced，而不是笼统的 cancelled。
    """
    fake = FakeReclaimer()

    async def scenario():
        from scripts.cgroup_ctl import recreate_group

        svc = await _start_service(paths, fake)
        try:
            old_gid = create_group(paths["root"], REL_A, 0)
            await svc.handle_notification("b6b", "start", REL_A, old_gid)
            recreate_group(paths["root"], REL_A, 3)
            assert await svc.sample_build("b6b") == "group_replaced"

            build = await svc.db.get_build("b6b")
            assert build["finish_notified"] == 0
            assert build["finished_at"] is not None

            out = await svc.submit_reclaim(
                request_id="req-swap-sampled", build_id="b6b", target_bytes=4096
            )
            assert out["status"] == "group_replaced"
            assert fake.calls == []
        finally:
            await svc.stop()

    _run_scenario(scenario)


def test_finish_notification_after_swap_still_cancels(paths):
    """运行器显式 finish（finish_notified=1）后，按需求直接取消。"""
    fake = FakeReclaimer()

    async def scenario():
        from scripts.cgroup_ctl import recreate_group

        svc = await _start_service(paths, fake)
        try:
            old_gid = create_group(paths["root"], REL_A, 0)
            new_gid = None
            await svc.handle_notification("b6c", "start", REL_A, old_gid)
            new_gid = recreate_group(paths["root"], REL_A, 0)
            await svc.handle_notification("b6c", "finish", REL_A, new_gid)

            out = await svc.submit_reclaim(
                request_id="req-fin-swap", build_id="b6c", target_bytes=4096
            )
            assert out["status"] == "cancelled"
            assert fake.calls == []
        finally:
            await svc.stop()

    _run_scenario(scenario)


def test_reclaimer_generation_check_blocks_direct_write(paths):
    gid = create_group(paths["root"], REL_A, 0)
    settings = _settings(paths)
    reclaimer = CgroupReclaimer(settings)
    with pytest.raises(CgroupGenerationMismatchError):
        reclaimer.reclaim(REL_A, 4096, expected_cgroup_id=gid + 1)
    content = open(
        os.path.join(paths["root"], REL_A, "memory.reclaim"), encoding="utf-8"
    ).read()
    assert content == ""
    # 身份正确时可以写
    result = reclaimer.reclaim(REL_A, 4096, expected_cgroup_id=gid)
    assert result.cgroup_id == gid and result.written_bytes > 0
    assert int(
        open(os.path.join(paths["root"], REL_A, "memory.reclaim")).read().strip()
    ) == 4096


def test_reclaimer_rejects_path_traversal(paths):
    settings = _settings(paths)
    reclaimer = CgroupReclaimer(settings)
    with pytest.raises(ValueError):
        reclaimer.reclaim("../etc/passwd", 1, None)


# ---------------------------------------------------------------------------
# EAGAIN
# ---------------------------------------------------------------------------


def test_eagain_from_kernel_maps_to_target_not_reached(paths):
    fake = FakeReclaimer(eagain=True)

    async def scenario():
        svc = await _start_service(paths, fake)
        try:
            gid = create_group(paths["root"], REL_A, 0)
            await svc.handle_notification("b7", "start", REL_A, gid)
            out = await svc.submit_reclaim(
                request_id="req-eagain", build_id="b7", target_bytes=999
            )
            assert out["status"] == "target_not_reached"
            assert out["outcome"] == "eagain"
            assert out["error_code"] == "EAGAIN"
            assert out["errno"] == errno.EAGAIN
            assert "回收未达目标" in out["message"]
            assert "可能已释放部分内存" in out["message"]
            assert out["ok"] is False and out["reached_target"] is False

            # 同号重送固化结果，不会有第二次写入
            again = await svc.submit_reclaim(
                request_id="req-eagain", build_id="b7", target_bytes=999
            )
            assert again["status"] == "target_not_reached"
            assert len(fake.calls) == 1
        finally:
            await svc.stop()

    _run_scenario(scenario)


def test_simulated_eagain_marker_end_to_end(paths):
    """真实 CgroupReclaimer + .reclaim_eagain 模拟钩子也必须映射 EAGAIN。"""

    async def scenario():
        svc = await _start_service(paths)  # 默认真实 reclaimer
        try:
            gid = create_group(paths["root"], REL_A, 0)
            set_eagain(paths["root"], REL_A, True)
            await svc.handle_notification("b8", "start", REL_A, gid)
            out = await svc.submit_reclaim(
                request_id="req-sim-eagain", build_id="b8", target_bytes=12345
            )
            assert out["status"] == "target_not_reached"
            assert out["error_code"] == "EAGAIN"
        finally:
            await svc.stop()

    _run_scenario(scenario)


# ---------------------------------------------------------------------------
# 慢写入不阻塞退出通知与 OOM 采样
# ---------------------------------------------------------------------------


def test_slow_reclaim_write_does_not_block_finish_or_sampling(paths):
    fake = FakeReclaimer(blocking=True)

    async def scenario():
        svc = await _start_service(paths, fake)
        try:
            gid_a = create_group(paths["root"], REL_A, 0)
            gid_b = create_group(paths["root"], REL_B, 0)
            await svc.handle_notification("slow-a", "start", REL_A, gid_a)
            await svc.handle_notification("slow-b", "start", REL_B, gid_b)

            reclaim_task = asyncio.create_task(
                svc.submit_reclaim(
                    request_id="req-slow", build_id="slow-a", target_bytes=2048
                )
            )
            # 等写入线程真正进入（不阻塞事件循环地等）
            entered = await asyncio.to_thread(fake.entered.wait, 5)
            assert entered, "回收写入未在限定时间内开始"

            # 在途查询应显示 writing
            inflight = await asyncio.wait_for(svc.get_reclaim("req-slow"), timeout=2)
            assert inflight["status"] == "writing"

            # 写入再慢，退出通知必须及时处理
            t0 = time.monotonic()
            ack = await asyncio.wait_for(
                svc.handle_notification("slow-a", "finish", REL_A, gid_a), timeout=2
            )
            finish_elapsed = time.monotonic() - t0
            assert ack["accepted"] is True
            assert finish_elapsed < 1.0

            # OOM 采样（对另一个仍活跃构建）也必须及时照常完成
            t0 = time.monotonic()
            sampled = await asyncio.wait_for(svc.sample_once(), timeout=2)
            sample_elapsed = time.monotonic() - t0
            assert sampled.get("slow-b") == "sampled"
            assert sample_elapsed < 1.0

            fake.release.set()
            out = await asyncio.wait_for(reclaim_task, timeout=3)
            assert out["status"] == "completed"
            assert len(fake.calls) == 1
        finally:
            fake.release.set()  # 兜底，避免线程泄漏
            await svc.stop()

    _run_scenario(scenario)


# ---------------------------------------------------------------------------
# 重启恢复：在途 -> unknown，同号不再写入
# ---------------------------------------------------------------------------


def test_restart_marks_inflight_unknown_and_never_rewrites(paths):
    fake_after_restart = FakeReclaimer()

    async def scenario():
        # 第一代进程：建构建并登记 start
        svc1 = await _start_service(paths)
        gid = create_group(paths["root"], REL_A, 0)
        await svc1.handle_notification("crash-b", "start", REL_A, gid)
        db_path = paths["db"]
        await svc1.stop()

        # 模拟进程被 kill：请求行停留在 writing / accepted（结果未保存）
        db = Database(db_path)
        await db.connect()
        await db.conn.execute(
            """
            INSERT INTO reclaim_requests
                (request_id, build_id, target_bytes, status, cgroup_path, cgroup_id,
                 started_write_at, message)
            VALUES ('req-writing', 'crash-b', 4096, 'writing', ?, ?,
                    strftime('%Y-%m-%dT%H:%M:%fZ','now'), 'writing...')
            """,
            (REL_A, gid),
        )
        await db.conn.execute(
            """
            INSERT INTO reclaim_requests
                (request_id, build_id, target_bytes, status, cgroup_path, cgroup_id, message)
            VALUES ('req-accepted', 'crash-b', 8192, 'accepted', ?, ?, 'accepted')
            """,
            (REL_A, gid),
        )
        await db.conn.commit()
        await db.close()

        # 第二代进程：启动恢复
        svc2 = await _start_service(paths, fake_after_restart)
        try:
            row_w = await svc2.get_reclaim("req-writing")
            assert row_w["status"] == "unknown"
            assert row_w["error_code"] == "result_unknown_write_in_doubt"
            assert "结果未知" in row_w["message"]

            row_a = await svc2.get_reclaim("req-accepted")
            assert row_a["status"] == "unknown"

            # 同号、同参数重送：返回 unknown，绝不触发写入
            again = await svc2.submit_reclaim(
                request_id="req-writing", build_id="crash-b", target_bytes=4096
            )
            assert again["status"] == "unknown"
            assert fake_after_restart.calls == []

            # 同号改参数：冲突，同样没有写入
            with pytest.raises(ReclaimRequestConflictError):
                await svc2.submit_reclaim(
                    request_id="req-writing", build_id="crash-b", target_bytes=9999
                )
            assert fake_after_restart.calls == []

            # 新请求号可以正常写入（证明服务没有被整体卡死）
            ok = await svc2.submit_reclaim(
                request_id="req-new", build_id="crash-b", target_bytes=128
            )
            assert ok["status"] == "completed"
            assert len(fake_after_restart.calls) == 1
        finally:
            await svc2.stop()

    _run_scenario(scenario)


def test_unknown_build_rejected_without_persisting_request(paths):
    fake = FakeReclaimer()

    async def scenario():
        svc = await _start_service(paths, fake)
        try:
            from app.service import ReclaimBuildNotFoundError

            with pytest.raises(ReclaimBuildNotFoundError):
                await svc.submit_reclaim(
                    request_id="req-x", build_id="ghost", target_bytes=1
                )
            assert await svc.get_reclaim("req-x") is None
            assert fake.calls == []
        finally:
            await svc.stop()

    _run_scenario(scenario)
