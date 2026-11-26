import os

import pytest

from app.cgroup import CgroupNotFoundError, CgroupReader
from app.config import Settings

from scripts.cgroup_ctl import create_group, recreate_group, set_oom_kill


def test_parse_events_local_extracts_oom_kill(tmp_path):
    root = tmp_path / "cg"
    gid = create_group(str(root), "ci/b", oom_kill=3)
    reader = CgroupReader(Settings(cgroup_root=str(root), db_path="x", evidence_dir="y"))
    insp = reader.inspect("ci/b")
    assert insp.cgroup_id == gid
    assert insp.oom_kill == 3
    assert "oom_kill 3" in insp.raw_content


def test_recreate_changes_cgroup_id(tmp_path):
    root = str(tmp_path / "cg")
    old = create_group(root, "ci/b", oom_kill=0)
    new = recreate_group(root, "ci/b", oom_kill=5)
    assert old != new  # 同路径换组后 inode 必须变化
    reader = CgroupReader(Settings(cgroup_root=root, db_path="x", evidence_dir="y"))
    insp = reader.inspect("ci/b")
    assert insp.cgroup_id == new
    assert insp.oom_kill == 5


def test_missing_group_raises(tmp_path):
    reader = CgroupReader(
        Settings(cgroup_root=str(tmp_path / "cg"), db_path="x", evidence_dir="y")
    )
    with pytest.raises(CgroupNotFoundError):
        reader.inspect("ci/nope")


def test_path_traversal_rejected(tmp_path):
    root = tmp_path / "cg"
    root.mkdir()
    reader = CgroupReader(Settings(cgroup_root=str(root), db_path="x", evidence_dir="y"))
    with pytest.raises(ValueError):
        reader.inspect("../etc/passwd")
    with pytest.raises(ValueError):
        reader.inspect("ci/../../etc/passwd")
    # 绝对路径会被视作相对根处理，越界同样拒绝
    with pytest.raises((ValueError, CgroupNotFoundError)):
        reader.inspect("/etc/passwd")


def test_parse_bad_content(tmp_path):
    root = tmp_path / "cg"
    group = root / "ci" / "b"
    group.mkdir(parents=True)
    (group / "memory.events.local").write_text("garbage line\n")
    reader = CgroupReader(Settings(cgroup_root=str(root), db_path="x", evidence_dir="y"))
    with pytest.raises(ValueError):
        reader.inspect("ci/b")
