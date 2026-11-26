import asyncio
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from scripts.cgroup_ctl import create_group, recreate_group, remove_group, set_oom_kill

REL = "ci/api-build"


@pytest.fixture
def client(tmp_path):
    settings = Settings(
        cgroup_root=str(tmp_path / "cgroups"),
        db_path=str(tmp_path / "data" / "oom.db"),
        evidence_dir=str(tmp_path / "data" / "evidence"),
        sampler_enabled=False,
    )
    app = create_app(settings)
    with TestClient(app) as c:
        yield c, settings


def test_health_and_404(client):
    c, _ = client
    assert c.get("/health").json()["status"] == "ok"
    assert c.get("/api/v1/builds/nope").status_code == 404


def test_full_flow_via_http_and_swap(client):
    c, settings = client
    root = settings.cgroup_root

    # 正常构建
    gid = create_group(root, REL, 0)
    r = c.post(
        "/api/v1/notifications",
        json={"build_id": "A", "lifecycle": "start", "cgroup_path": REL, "cgroup_id": gid},
    )
    assert r.status_code == 200 and r.json()["accepted"]
    r = c.post(
        "/api/v1/notifications",
        json={"build_id": "A", "lifecycle": "finish", "cgroup_path": REL, "cgroup_id": gid},
    )
    assert r.json()["oom_kill"] == 0
    assert c.get("/api/v1/builds/A").json()["status"] == "no_oom"

    # 换组构建（先清理场景 1 残留的同路径组）
    remove_group(root, REL)
    old = create_group(root, REL, 0)
    c.post(
        "/api/v1/notifications",
        json={"build_id": "B", "lifecycle": "start", "cgroup_path": REL, "cgroup_id": old},
    )
    new = recreate_group(root, REL, 7)
    r = c.post("/api/v1/admin/sample-now")
    assert r.json()["sampled"]["B"] == "group_replaced"
    r = c.post(
        "/api/v1/notifications",
        json={"build_id": "B", "lifecycle": "finish", "cgroup_path": REL, "cgroup_id": new},
    )
    body = c.get("/api/v1/builds/B").json()
    assert body["status"] == "unknown"
    assert body["max_oom_kill"] == 0
    assert body["same_group_reading_count"] == 1

    # 列表接口
    builds = c.get("/api/v1/builds").json()
    ids = {b["build_id"] for b in builds}
    assert ids == {"A", "B"}

    remove_group(root, REL)


def test_validation_error_on_bad_payload(client):
    c, _ = client
    r = c.post(
        "/api/v1/notifications",
        json={"build_id": "", "lifecycle": "start", "cgroup_path": "x"},
    )
    assert r.status_code == 422
