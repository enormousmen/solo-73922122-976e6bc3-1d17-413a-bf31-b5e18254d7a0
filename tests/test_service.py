from pathlib import Path

from scripts.cgroup_ctl import create_group, recreate_group, remove_group, set_oom_kill

from app.config import Settings
from app.cgroup import CgroupReader
from app.database import Database
from app.schemas import (
    REASON_NO_EXIT_READING,
    STATUS_NO_OOM,
    STATUS_OOM,
    STATUS_UNKNOWN,
)
from app.service import OomService


REL = "ci/build-x"


def _notify(svc, build_id, lifecycle, gid, rel=REL):
    return __import__("asyncio").run(
        svc.handle_notification(build_id, lifecycle, rel, gid)
    )


def test_normal_build_reports_no_oom(service, paths):
    gid = create_group(paths["root"], REL, oom_kill=0)
    ack = _notify(service, "b1", "start", gid)
    assert ack["accepted"] and ack["oom_kill"] == 0
    ack = _notify(service, "b1", "finish", gid)
    assert ack["accepted"]
    st = __import__("asyncio").run(service.get_status("b1"))
    assert st["status"] == STATUS_NO_OOM
    assert st["same_group_reading_count"] == 2


def test_oom_growth_confirmed_and_evidence_saved(service, paths):
    gid = create_group(paths["root"], REL, oom_kill=0)
    _notify(service, "b2", "start", gid)
    set_oom_kill(paths["root"], REL, 2)
    assert __import__("asyncio").run(service.sample_build("b2")) == "sampled"
    _notify(service, "b2", "finish", gid)
    st = __import__("asyncio").run(service.get_status("b2"))
    assert st["status"] == STATUS_OOM
    assert st["baseline_oom_kill"] == 0 and st["max_oom_kill"] == 2
    assert len(st["evidence_files"]) == 1
    evidence = Path(paths["evidence"]) / st["evidence_files"][0]
    assert evidence.is_file()
    content = evidence.read_text()
    assert "baseline_oom_kill=0" in content and "observed_oom_kill=2" in content
    assert "oom_kill 2" in content


def test_group_replaced_new_readings_never_count(service, paths):
    old_gid = create_group(paths["root"], REL, oom_kill=0)
    _notify(service, "b3", "start", old_gid)
    new_gid = recreate_group(paths["root"], REL, oom_kill=9)
    # 采样发现换组
    result = __import__("asyncio").run(service.sample_build("b3"))
    assert result == "group_replaced"
    # 退出通知来自新组，读数同样不得计入
    ack = _notify(service, "b3", "finish", new_gid)
    st = __import__("asyncio").run(service.get_status("b3"))
    assert st["status"] == STATUS_UNKNOWN
    assert st["same_group_reading_count"] == 1  # 只有开工读数
    assert st["max_oom_kill"] == 0              # 新组的 9 绝不计入
    types = {e["event_type"] for e in st["events"]}
    assert "sample_group_replaced" in types
    remove_group(paths["root"], REL)


def test_group_deleted_keeps_prior_evidence_and_unknown(service, paths):
    gid = create_group(paths["root"], REL, oom_kill=0)
    _notify(service, "b4", "start", gid)
    remove_group(paths["root"], REL)
    result = __import__("asyncio").run(service.sample_build("b4"))
    assert result == "group_deleted"
    # 删组后通知：记录事件但不产生读数
    ack = _notify(service, "b4", "finish", gid)
    assert ack["accepted"] is False
    st = __import__("asyncio").run(service.get_status("b4"))
    assert st["status"] == STATUS_UNKNOWN
    assert st["reason_code"] == REASON_NO_EXIT_READING
    assert st["same_group_reading_count"] == 1


def test_duplicate_notifications_never_reset(service, paths):
    gid = create_group(paths["root"], REL, oom_kill=1)
    _notify(service, "b5", "start", gid)
    set_oom_kill(paths["root"], REL, 4)
    __import__("asyncio").run(service.sample_build("b5"))
    # 重复 start：当前值 4 仅追加，基线仍为 1
    ack = _notify(service, "b5", "start", gid)
    assert ack["duplicate"] is True
    _notify(service, "b5", "finish", gid)
    ack2 = _notify(service, "b5", "finish", gid)
    assert ack2["duplicate"] is True
    st = __import__("asyncio").run(service.get_status("b5"))
    assert st["baseline_oom_kill"] == 1
    assert st["status"] == STATUS_OOM
    assert st["max_oom_kill"] == 4
    # 读数全部保留（start, sample, start重复, finish, finish重复）
    assert st["same_group_reading_count"] == 5


def test_mismatched_runner_cgroup_id_rejected(service, paths):
    gid = create_group(paths["root"], REL, oom_kill=0)
    ack = _notify(service, "b6", "start", 999999)  # 运行器谎报 ID
    assert ack["accepted"] is False
    st = __import__("asyncio").run(service.get_status("b6"))
    assert st["same_group_reading_count"] == 0
    assert any(e["event_type"] == "cgroup_id_mismatch" for e in st["events"])
    # 用真实 ID 重新通知后可正常工作
    ack = _notify(service, "b6", "start", gid)
    assert ack["accepted"] is True
    remove_group(paths["root"], REL)


def test_in_progress_then_finish_without_growth_is_no_oom(service, paths):
    gid = create_group(paths["root"], REL, oom_kill=2)
    _notify(service, "b7", "start", gid)
    st = __import__("asyncio").run(service.get_status("b7"))
    assert st["status"] == "in_progress"
    set_oom_kill(paths["root"], REL, 2)  # 无增长
    _notify(service, "b7", "finish", gid)
    st = __import__("asyncio").run(service.get_status("b7"))
    assert st["status"] == STATUS_NO_OOM


def test_restart_recomputes_conclusion_from_db(paths):
    import asyncio

    settings = Settings(
        cgroup_root=paths["root"],
        db_path=paths["db"],
        evidence_dir=paths["evidence"],
        sampler_enabled=False,
    )
    gid = create_group(paths["root"], REL, oom_kill=0)
    svc = OomService(settings, Database(settings.db_path), CgroupReader(settings))
    asyncio.run(svc.start())
    asyncio.run(svc.handle_notification("b8", "start", REL, gid))
    set_oom_kill(paths["root"], REL, 1)
    asyncio.run(svc.sample_build("b8"))
    asyncio.run(svc.handle_notification("b8", "finish", REL, gid))
    st = asyncio.run(svc.get_status("b8"))
    assert st["status"] == STATUS_OOM
    asyncio.run(svc.stop())

    # 模拟进程重启：全新实例从同一 DB 恢复
    svc2 = OomService(settings, Database(settings.db_path), CgroupReader(settings))
    asyncio.run(svc2.start())
    st2 = asyncio.run(svc2.get_status("b8"))
    assert st2["status"] == STATUS_OOM
    assert st2["baseline_oom_kill"] == 0 and st2["max_oom_kill"] == 1
    assert st2["same_group_reading_count"] == 3
    assert st2["evidence_files"] == st["evidence_files"]
    asyncio.run(svc2.stop())
    remove_group(paths["root"], REL)
