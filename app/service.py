"""OOM 判定核心服务。

判定规则（与需求逐条对应）：

1. 开工时读取同组 memory.events.local 的 oom_kill 作为基线，
   期间采样持续追加读数；重复通知只追加事件/读数，绝不重置基线与结论。
2. 只要同组（cgroup_id 相同）读数中出现 oom_kill 大于基线，
   判定 oom_occurred，并保存原始证据快照。
3. 没有增长证据时：必须存在**同组**的退出读数，且其值与基线相同，
   才判定 no_oom；否则 unknown（读数不足，无法判断）。
4. 采样时若原路径上的组已换成新组（inode 变化），只记录换组事件，
   新组读数绝不计入旧构建；组被删除则记录删组事件。
5. 所有数据落 SQLite，进程重启后从库中重算结论，结论依然可查。
"""

from __future__ import annotations

import asyncio
import json
import os
from datetime import datetime, timezone

from .cgroup import (
    CgroupEventsUnreadableError,
    CgroupInspection,
    CgroupNotFoundError,
    CgroupReader,
)
from .config import Settings
from .database import Database
from .schemas import (
    REASON_BASELINE_ONLY,
    REASON_NO_BASELINE,
    REASON_NO_EXIT_READING,
    REASON_OOM_GROWTH,
    STATUS_NO_OOM,
    STATUS_OOM,
    STATUS_UNKNOWN,
)

REASON_TEXT = {
    REASON_OOM_GROWTH: "同一 cgroup 组内 oom_kill 计数较开工基线增长，确认发生 OOM 杀进程",
    REASON_NO_BASELINE: "缺少开工时同组读数，无法建立 oom_kill 基线",
    REASON_NO_EXIT_READING: "没有与开工组同组的退出读数，无法确认构建结束时的计数",
    REASON_BASELINE_ONLY: "仅有开工读数，缺少构建期间/退出后的同组读数，无法判断",
}


class OomService:
    def __init__(self, settings: Settings, database: Database, reader: CgroupReader):
        self.settings = settings
        self.db = database
        self.reader = reader
        self._sampler_task: asyncio.Task | None = None

    # ------------------------------------------------------------------
    # 生命周期
    # ------------------------------------------------------------------

    async def start(self) -> None:
        await self.db.connect()
        # 重启后依据已持久化的读数重算所有结论
        for row in await self.db.list_builds():
            await self._recompute(row["build_id"])
        if self.settings.sampler_enabled:
            self._sampler_task = asyncio.create_task(self._sampler_loop())

    async def stop(self) -> None:
        if self._sampler_task is not None:
            self._sampler_task.cancel()
            try:
                await self._sampler_task
            except asyncio.CancelledError:
                pass
            self._sampler_task = None
        await self.db.close()

    # ------------------------------------------------------------------
    # 工具方法
    # ------------------------------------------------------------------

    def _utcnow_iso(self) -> str:
        return datetime.now(timezone.utc).isoformat()

    async def _record_event(
        self,
        build_id: str,
        event_type: str,
        detail: str,
        cgroup_path: str | None = None,
        cgroup_id: int | None = None,
    ) -> None:
        await self.db.insert_event(
            build_id, event_type, detail, cgroup_path=cgroup_path, cgroup_id=cgroup_id
        )

    async def _save_evidence(
        self, build_id: str, inspection: CgroupInspection, baseline: int
    ) -> str:
        """把增长读数的原始 memory.events.local 落盘为证据，返回相对文件名。"""
        directory = self.settings.evidence_dir
        os.makedirs(directory, exist_ok=True)
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f")
        safe_build = build_id.replace("/", "_")
        filename = f"{ts}_{safe_build}_cgid{inspection.cgroup_id}.events.local"
        path = os.path.join(directory, filename)
        header = (
            f"# evidence for build={build_id}\n"
            f"# captured_at={self._utcnow_iso()}\n"
            f"# cgroup_path={inspection.cgroup_path}\n"
            f"# cgroup_id={inspection.cgroup_id}\n"
            f"# baseline_oom_kill={baseline} observed_oom_kill={inspection.oom_kill}\n"
        )
        # 证据文件只写一次（同名时间戳冲突时追加序号），避免覆盖既有证据
        if os.path.exists(path):
            i = 1
            while os.path.exists(f"{path}.{i}"):
                i += 1
            path = f"{path}.{i}"
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(header)
            fh.write(inspection.raw_content)
        return os.path.basename(path)

    async def _append_evidence_file(self, build_id: str, filename: str) -> list[str]:
        """只追加证据文件名，不触碰结论列（结论统一由 _recompute 写入）。"""
        row = await self.db.get_build(build_id)
        files = json.loads(row["evidence_files"]) if row and row["evidence_files"] else []
        if filename not in files:
            files.append(filename)
        await self.db.conn.execute(
            "UPDATE builds SET evidence_files=? WHERE build_id=?",
            (json.dumps(files, ensure_ascii=False), build_id),
        )
        await self.db.conn.commit()
        return files

    # ------------------------------------------------------------------
    # 运行器通知
    # ------------------------------------------------------------------

    async def handle_notification(
        self,
        build_id: str,
        lifecycle: str,
        cgroup_path: str,
        runner_cgroup_id: int | None,
    ) -> dict:
        await self.db.ensure_build(build_id)
        build = await self.db.get_build(build_id)

        duplicate_flag = bool(
            (lifecycle == "start" and build["start_notified"])
            or (lifecycle == "finish" and build["finish_notified"])
        )

        # 先实测当前路径上的组
        try:
            inspection = await asyncio.to_thread(self.reader.inspect, cgroup_path)
        except CgroupNotFoundError:
            await self._record_event(
                build_id,
                f"{lifecycle}_notification_group_missing",
                f"收到 {lifecycle} 通知时组已不存在：{cgroup_path}",
                cgroup_path=cgroup_path,
            )
            await self._after_notification_marker(build_id, lifecycle, cgroup_path, None)
            await self._recompute(build_id)
            return {
                "build_id": build_id,
                "accepted": False,
                "duplicate": duplicate_flag,
                "cgroup_id": None,
                "oom_kill": None,
                "reading_id": None,
                "message": "通知已记录，但该 cgroup 组不存在，未取得读数",
            }
        except (CgroupEventsUnreadableError, ValueError, OSError) as exc:
            await self._record_event(
                build_id,
                f"{lifecycle}_notification_read_error",
                f"读取 {cgroup_path} 失败：{exc}",
                cgroup_path=cgroup_path,
            )
            await self._after_notification_marker(build_id, lifecycle, cgroup_path, None)
            await self._recompute(build_id)
            return {
                "build_id": build_id,
                "accepted": False,
                "duplicate": duplicate_flag,
                "cgroup_id": None,
                "oom_kill": None,
                "reading_id": None,
                "message": f"通知已记录，但读取 cgroup 失败：{exc}",
            }

        # 运行器若携带 cgroup_id，必须与服务端实测一致，防止错认组
        if runner_cgroup_id is not None and runner_cgroup_id != inspection.cgroup_id:
            await self._record_event(
                build_id,
                "cgroup_id_mismatch",
                (
                    f"运行器声明 cgroup_id={runner_cgroup_id}，"
                    f"服务端实测 {cgroup_path} 的 cgroup_id={inspection.cgroup_id}，"
                    "拒绝采用该读数"
                ),
                cgroup_path=cgroup_path,
                cgroup_id=inspection.cgroup_id,
            )
            await self._after_notification_marker(
                build_id, lifecycle, cgroup_path, inspection.cgroup_id
            )
            await self._recompute(build_id)
            return {
                "build_id": build_id,
                "accepted": False,
                "duplicate": duplicate_flag,
                "cgroup_id": inspection.cgroup_id,
                "oom_kill": None,
                "reading_id": None,
                "message": "cgroup_id 与运行器声明不一致，读数被拒绝（见事件）",
            }

        kind = "start" if lifecycle == "start" else "finish"
        reading_id = await self._store_same_group_reading(
            build_id, kind, "notification", inspection
        )

        if duplicate_flag:
            await self._record_event(
                build_id,
                f"duplicate_{lifecycle}_notification",
                (
                    f"重复的 {lifecycle} 通知：仅追加读数/事件，"
                    "不重置基线、生命周期标记与结论"
                ),
                cgroup_path=inspection.cgroup_path,
                cgroup_id=inspection.cgroup_id,
            )

        await self._after_notification_marker(
            build_id, lifecycle, inspection.cgroup_path, inspection.cgroup_id
        )
        await self._recompute(build_id)

        message = (
            "重复通知已记录，读数追加但未重置任何状态"
            if duplicate_flag
            else f"{lifecycle} 通知已接受并记录同组 oom_kill={inspection.oom_kill}"
        )
        return {
            "build_id": build_id,
            "accepted": True,
            "duplicate": duplicate_flag,
            "cgroup_id": inspection.cgroup_id,
            "oom_kill": inspection.oom_kill,
            "reading_id": reading_id,
            "message": message,
        }

    async def _after_notification_marker(
        self,
        build_id: str,
        lifecycle: str,
        cgroup_path: str | None,
        cgroup_id: int | None,
    ) -> None:
        """落生命周期标记。COALESCE 保证重复通知不会覆盖首达时间。"""
        if cgroup_path is not None and cgroup_id is not None:
            await self.db.mark_lifecycle(build_id, lifecycle, cgroup_path, cgroup_id)
        else:
            # 读数组失败时也保留通知事实，但不覆盖组身份
            await self.db.ensure_build(build_id)
            if lifecycle == "start":
                await self.db.conn.execute(
                    "UPDATE builds SET start_notified=1, "
                    "started_at=COALESCE(started_at, strftime('%Y-%m-%dT%H:%M:%fZ','now')) "
                    "WHERE build_id=?",
                    (build_id,),
                )
            else:
                await self.db.conn.execute(
                    "UPDATE builds SET finish_notified=1, "
                    "finished_at=COALESCE(finished_at, strftime('%Y-%m-%dT%H:%M:%fZ','now')) "
                    "WHERE build_id=?",
                    (build_id,),
                )
            await self.db.conn.commit()

    async def _store_same_group_reading(
        self,
        build_id: str,
        kind: str,
        source: str,
        inspection: CgroupInspection,
    ) -> int | None:
        """只有与开工组同 cgroup_id 的读数才入库；增长时留存证据。"""
        build = await self.db.get_build(build_id)
        known_id = build["cgroup_id"] if build else None

        if known_id is not None and inspection.cgroup_id != known_id:
            # 理论上调用方已拦截；双保险，绝不跨组写入
            await self._record_event(
                build_id,
                "cross_group_reading_rejected",
                (
                    f"读数所属 cgroup_id={inspection.cgroup_id} "
                    f"与开工组 cgroup_id={known_id} 不同，拒绝计入构建 {build_id}"
                ),
                cgroup_path=inspection.cgroup_path,
                cgroup_id=inspection.cgroup_id,
            )
            return None

        reading_id = await self.db.insert_reading(
            build_id,
            kind,
            source,
            inspection.cgroup_path,
            inspection.cgroup_id,
            inspection.oom_kill,
            inspection.raw_content,
        )

        # 基线 = 第一条 start 读数；首次确认增长时留存一次证据，
        # 后续高水位读数只更新 max，不重复落盘、不重置既有结论
        readings = await self.db.list_readings(build_id)
        start_readings = [r for r in readings if r["kind"] == "start"]
        if start_readings:
            baseline = start_readings[0]["oom_kill"]
            existing_evidence = json.loads(build["evidence_files"]) if build["evidence_files"] else []
            if inspection.oom_kill > baseline and not existing_evidence:
                filename = await self._save_evidence(build_id, inspection, baseline)
                await self._append_evidence_file(build_id, filename)
                await self._record_event(
                    build_id,
                    "oom_kill_growth_evidence",
                    (
                        f"同组 oom_kill 由基线 {baseline} 增长到 "
                        f"{inspection.oom_kill}，证据文件 {filename}"
                    ),
                    cgroup_path=inspection.cgroup_path,
                    cgroup_id=inspection.cgroup_id,
                )
            elif inspection.oom_kill < baseline:
                await self._record_event(
                    build_id,
                    "oom_kill_counter_regression",
                    (
                        f"同组 oom_kill 出现非单调回退：基线 {baseline}，"
                        f"当前 {inspection.oom_kill}（疑似控制文件异常）"
                    ),
                    cgroup_path=inspection.cgroup_path,
                    cgroup_id=inspection.cgroup_id,
                )
        return reading_id

    # ------------------------------------------------------------------
    # 后台采样
    # ------------------------------------------------------------------

    async def _sampler_loop(self) -> None:
        interval = max(1.0, self.settings.sample_interval)
        while True:
            try:
                await self.sample_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # 采样循环不能因单次异常退出
                await asyncio.sleep(min(interval, 5))
                # 记录到通用审计行（可能没有具体 build）
                try:
                    await self.db.ensure_build("_sampler")
                    await self.db.insert_event(
                        "_sampler", "sampler_loop_error", f"采样循环异常：{exc!r}"
                    )
                except Exception:
                    pass
            await asyncio.sleep(interval)

    async def sample_once(self) -> dict[str, str]:
        """对所有未结束构建采一次样，返回每个 build 的采样结果（供测试/手动触发）。"""
        results: dict[str, str] = {}
        build_ids = await self.db.list_active_build_ids()
        for build_id in build_ids:
            results[build_id] = await self.sample_build(build_id)
        return results

    async def sample_build(self, build_id: str) -> str:
        build = await self.db.get_build(build_id)
        if build is None:
            return "unknown_build"
        cgroup_path = build["cgroup_path"]
        known_id = build["cgroup_id"]
        if not cgroup_path or known_id is None:
            await self._record_event(
                build_id,
                "sample_skipped_no_identity",
                "构建尚无已确认的 cgroup 组身份，跳过采样",
            )
            return "no_identity"

        try:
            inspection = await asyncio.to_thread(self.reader.inspect, cgroup_path)
        except CgroupNotFoundError:
            await self._record_event(
                build_id,
                "sample_group_deleted",
                f"采样时组已被删除：{cgroup_path}（旧读数与结论保留，仍可查询）",
                cgroup_path=cgroup_path,
                cgroup_id=known_id,
            )
            return "group_deleted"
        except (CgroupEventsUnreadableError, ValueError, OSError) as exc:
            await self._record_event(
                build_id,
                "sample_read_error",
                f"采样读取 {cgroup_path} 失败：{exc}",
                cgroup_path=cgroup_path,
                cgroup_id=known_id,
            )
            return "read_error"

        if inspection.cgroup_id != known_id:
            # 原路径已换成新组：新组读数绝不能算到旧构建
            await self._record_event(
                build_id,
                "sample_group_replaced",
                (
                    f"路径 {cgroup_path} 上的组已更换：旧组 cgroup_id={known_id}，"
                    f"新组 cgroup_id={inspection.cgroup_id}（oom_kill={inspection.oom_kill}）。"
                    "新组读数不计入本构建，后续停止对该路径采样"
                ),
                cgroup_path=cgroup_path,
                cgroup_id=inspection.cgroup_id,
            )
            # 结束采样生命周期：标记构建已失去原组，避免反复刷事件
            await self.db.conn.execute(
                "UPDATE builds SET finished_at=COALESCE(finished_at, "
                "strftime('%Y-%m-%dT%H:%M:%fZ','now')) WHERE build_id=? AND finished_at IS NULL",
                (build_id,),
            )
            await self.db.conn.commit()
            await self._recompute(build_id)
            return "group_replaced"

        await self._store_same_group_reading(build_id, "sample", "sampler", inspection)
        await self._recompute(build_id)
        return "sampled"

    # ------------------------------------------------------------------
    # 结论判定（纯由已持久化读数重算，重启无损）
    # ------------------------------------------------------------------

    async def _recompute(self, build_id: str) -> None:
        build = await self.db.get_build(build_id)
        if build is None:
            return
        readings = await self.db.list_readings(build_id)
        start_readings = [r for r in readings if r["kind"] == "start"]
        finish_readings = [r for r in readings if r["kind"] == "finish"]
        active = build["finished_at"] is None

        if not start_readings:
            status = STATUS_UNKNOWN
            reason_code = REASON_NO_BASELINE
            baseline = None
            maximum = max((r["oom_kill"] for r in readings), default=None)
        else:
            baseline = start_readings[0]["oom_kill"]
            maximum = max(r["oom_kill"] for r in readings)

            if maximum > baseline:
                status = STATUS_OOM
                reason_code = REASON_OOM_GROWTH
            elif not active and finish_readings and finish_readings[-1]["oom_kill"] == baseline:
                # 无增长证据时，只有“同组退出读数存在且与开工基线相同”才报未发生
                status = STATUS_NO_OOM
                reason_code = None
            elif active:
                status = "in_progress"
                reason_code = None
            elif not finish_readings:
                status = STATUS_UNKNOWN
                reason_code = REASON_NO_EXIT_READING
            else:
                status = STATUS_UNKNOWN
                reason_code = REASON_BASELINE_ONLY

        reason_text = (
            "构建进行中，持续采样同组 oom_kill"
            if status == "in_progress"
            else (REASON_TEXT[reason_code] if reason_code else "同组退出读数与开工基线一致，未观察到 OOM 杀进程")
        )

        evidence_files = json.loads(build["evidence_files"]) if build["evidence_files"] else []
        await self.db.update_conclusion(
            build_id,
            status,
            reason_code,
            reason_text,
            baseline,
            maximum,
            json.dumps(evidence_files, ensure_ascii=False),
        )

    async def get_status(self, build_id: str) -> dict | None:
        build = await self.db.get_build(build_id)
        if build is None:
            return None
        # 每次查询都重算一次，保证手动补采/重启后结论与读数严格一致
        await self._recompute(build_id)
        build = await self.db.get_build(build_id)
        readings = await self.db.list_readings(build_id)
        events = await self.db.list_events(build_id)
        return {
            "build_id": build["build_id"],
            "status": build["status"] or "in_progress",
            "reason_code": build["reason_code"],
            "reason": build["reason"],
            "baseline_oom_kill": build["baseline_oom_kill"],
            "max_oom_kill": build["max_oom_kill"],
            "cgroup_path": build["cgroup_path"],
            "cgroup_id": build["cgroup_id"],
            "started_at": build["started_at"],
            "finished_at": build["finished_at"],
            "evidence_files": json.loads(build["evidence_files"]) if build["evidence_files"] else [],
            "same_group_reading_count": len(readings),
            "readings": [dict(r) for r in readings],
            "events": [dict(r) for r in events],
        }

    async def list_builds(self) -> list[dict]:
        rows = await self.db.list_builds()
        result = []
        for row in rows:
            result.append(
                {
                    "build_id": row["build_id"],
                    "status": row["status"] or "in_progress",
                    "reason_code": row["reason_code"],
                    "cgroup_path": row["cgroup_path"],
                    "cgroup_id": row["cgroup_id"],
                    "baseline_oom_kill": row["baseline_oom_kill"],
                    "max_oom_kill": row["max_oom_kill"],
                    "started_at": row["started_at"],
                    "finished_at": row["finished_at"],
                    "evidence_files": json.loads(row["evidence_files"])
                    if row["evidence_files"]
                    else [],
                }
            )
        return result
