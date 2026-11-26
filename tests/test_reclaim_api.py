"""内存回收 HTTP API 测试。"""

from __future__ import annotations

import asyncio
import os
import time

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.database import Database
from app.main import create_app
from scripts.cgroup_ctl import create_group, set_delay, set_eagain

REL = "ci/api-reclaim"


@pytest.fixture
def harness(tmp_path):
    settings = Settings(
        cgroup_root=str(tmp_path / "cgroups"),
        db_path=str(tmp_path / "data" / "oom.db"),
        evidence_dir=str(tmp_path / "data" / "evidence"),
        sampler_enabled=False,
    )
    app = create_app(settings)
    with TestClient(app) as client:
        yield client, settings, app.state.service


def _start_build(client, settings, build_id="B1", rel=REL):
    gid = create_group(settings.cgroup_root, rel, 0)
    r = client.post(
        "/api/v1/notifications",
        json={
            "build_id": build_id,
            "lifecycle": "start",
            "cgroup_path": rel,
            "cgroup_id": gid,
        },
    )
    assert r.status_code == 200 and r.json()["accepted"]
    return gid


def test_reclaim_happy_path_and_get_by_request_id(harness):
    client, settings, _ = harness
    gid = _start_build(client, settings)

    r = client.post(
        "/api/v1/reclaims",
        json={"build_id": "B1", "target_bytes": 1048576, "request_id": "req-1"},
    )
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["status"] == "completed"
    assert body["request_id"] == "req-1"
    assert body["cgroup_id"] == gid

    r = client.get("/api/v1/reclaims/req-1")
    assert r.status_code == 200 and r.json()["status"] == "completed"

    # 单数别名路径也可查
    assert client.get("/api/v1/reclaim/req-1").status_code == 200
    assert client.get("/api/v1/reclaim-requests/req-1").status_code == 200

    with open(os.path.join(settings.cgroup_root, REL, "memory.reclaim")) as fh:
        assert int(fh.read().strip()) == 1048576


def test_idempotent_retry_and_param_conflict_over_http(harness):
    client, _, svc = harness

    class CountingReclaimer:
        def __init__(self):
            self.calls = 0

        def reclaim(self, path, target, expected_id=None):
            self.calls += 1
            from app.reclaim import ReclaimWriteResult

            return ReclaimWriteResult(written_bytes=4, cgroup_id=expected_id or 0)

    fake = CountingReclaimer()
    svc.reclaimer = fake

    settings = harness[1]
    gid2 = create_group(settings.cgroup_root, "ci/r2", 0)
    client.post(
        "/api/v1/notifications",
        json={"build_id": "B2", "lifecycle": "start", "cgroup_path": "ci/r2", "cgroup_id": gid2},
    )

    payload = {"build_id": "B2", "target_bytes": 4096, "request_id": "req-idem"}
    r1 = client.post("/api/v1/reclaims", json=payload)
    r2 = client.post("/api/v1/reclaims", json=payload)
    assert r1.status_code == 200 and r2.status_code == 200
    assert r1.json()["status"] == r2.json()["status"] == "completed"
    assert fake.calls == 1

    changed = dict(payload, target_bytes=8192)
    r3 = client.post("/api/v1/reclaims", json=changed)
    assert r3.status_code == 409
    assert "request_id" in r3.json() and "冲突" in r3.json()["detail"]
    assert fake.calls == 1

    # GET 仍然返回首次结果
    assert client.get("/api/v1/reclaims/req-idem").json()["target_bytes"] == 4096


def test_request_id_via_idempotency_header(harness):
    client, settings, _ = harness
    _start_build(client, settings, build_id="BH")
    r = client.post(
        "/api/v1/reclaims",
        headers={"Idempotency-Key": "header-req-1"},
        json={"build_id": "BH", "target_bytes": 128},
    )
    assert r.status_code == 200, r.text
    assert r.json()["request_id"] == "header-req-1"
    assert client.get("/api/v1/reclaims/header-req-1").status_code == 200

    # 完全不带请求号 -> 422
    r = client.post("/api/v1/reclaims", json={"build_id": "BH", "target_bytes": 128})
    assert r.status_code == 422

    # 路径参数版本
    r = client.post(
        "/api/v1/builds/BH/reclaim",
        headers={"X-Request-Id": "path-req-1"},
        json={"target_bytes": 256},
    )
    assert r.status_code == 200 and r.json()["build_id"] == "BH"
    assert client.get("/api/v1/reclaims/path-req-1").status_code == 200


def test_request_id_in_path_put_and_post(harness):
    client, settings, _ = harness
    _start_build(client, settings, build_id="BP")
    r = client.put(
        "/api/v1/reclaims/path-key-1",
        json={"build_id": "BP", "target_bytes": 321},
    )
    assert r.status_code == 200, r.text
    assert r.json()["request_id"] == "path-key-1" and r.json()["state"] == "completed"
    # 同号重送（路径 POST）不重复写，结果一致
    r2 = client.post(
        "/api/v1/reclaims/path-key-1",
        json={"build_id": "BP", "target_bytes": 321},
    )
    assert r2.status_code == 200 and r2.json()["status"] == "completed"
    # 路径号与体号不一致 -> 400
    r3 = client.put(
        "/api/v1/reclaims/path-key-1",
        json={"build_id": "BP", "target_bytes": 321, "request_id": "other"},
    )
    assert r3.status_code == 400


def test_target_bytes_accepts_bytes_alias(harness):
    client, settings, _ = harness
    _start_build(client, settings, build_id="BA")
    r = client.post(
        "/api/v1/reclaims",
        json={"build_id": "BA", "bytes": 777, "request_id": "req-bytes-alias"},
    )
    assert r.status_code == 200, r.text
    assert r.json()["target_bytes"] == 777
    # 非法目标字节数
    r = client.post(
        "/api/v1/reclaims",
        json={"build_id": "BA", "target_bytes": 0, "request_id": "req-bad"},
    )
    assert r.status_code == 422


def test_unknown_build_404_and_unknown_request_404(harness):
    client, _, _ = harness
    r = client.post(
        "/api/v1/reclaims",
        json={"build_id": "nope", "target_bytes": 1, "request_id": "r-x"},
    )
    assert r.status_code == 404
    assert client.get("/api/v1/reclaims/missing-id").status_code == 404


def test_finished_build_reclaim_is_cancelled_over_http(harness):
    client, settings, _ = harness
    gid = _start_build(client, settings, build_id="BF")
    client.post(
        "/api/v1/notifications",
        json={"build_id": "BF", "lifecycle": "finish", "cgroup_path": REL, "cgroup_id": gid},
    )
    r = client.post(
        "/api/v1/reclaims",
        json={"build_id": "BF", "target_bytes": 4096, "request_id": "req-cancel"},
    )
    assert r.status_code == 200
    assert r.json()["status"] == "cancelled"
    reclaim_file = os.path.join(settings.cgroup_root, REL, "memory.reclaim")
    assert open(reclaim_file).read() == ""


def test_eagain_over_http_reports_partial_possible(harness):
    client, settings, _ = harness
    _start_build(client, settings, build_id="BE")
    set_eagain(settings.cgroup_root, REL, True)
    r = client.post(
        "/api/v1/reclaims",
        json={"build_id": "BE", "target_bytes": 4096, "request_id": "req-e"},
    )
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "target_not_reached" and body["error_code"] == "EAGAIN"
    assert "回收未达目标" in body["message"]
    assert "可能已释放部分内存" in body["message"]


def test_slow_simulated_write_does_not_break_api(harness):
    """顺序版本：慢写入期间事件循环未被阻塞的并发证明在服务层测试中。

    这里验证 .reclaim_delay 模拟钩子确实让写入走 to_thread 全链路并成功。
    """
    client, settings, _ = harness
    _start_build(client, settings, build_id="BS")
    set_delay(settings.cgroup_root, REL, 0.4)
    t0 = time.monotonic()
    r = client.post(
        "/api/v1/reclaims",
        json={"build_id": "BS", "target_bytes": 1, "request_id": "req-slow-http"},
    )
    elapsed = time.monotonic() - t0
    assert r.status_code == 200 and r.json()["status"] == "completed"
    assert elapsed >= 0.35


def test_restart_unknown_row_returned_by_http_and_not_rewritten(tmp_path):
    settings = Settings(
        cgroup_root=str(tmp_path / "cgroups"),
        db_path=str(tmp_path / "data" / "oom.db"),
        evidence_dir=str(tmp_path / "data" / "evidence"),
        sampler_enabled=False,
    )
    gid = create_group(settings.cgroup_root, REL, 0)

    async def seed():
        db = Database(settings.db_path)
        await db.connect()
        await db.conn.execute(
            "INSERT INTO builds(build_id, cgroup_path, cgroup_id) VALUES (?, ?, ?)",
            ("BR", REL, gid),
        )
        await db.conn.execute(
            """
            INSERT INTO reclaim_requests
                (request_id, build_id, target_bytes, status, cgroup_path, cgroup_id,
                 started_write_at, message)
            VALUES ('req-doubt', 'BR', 4096, 'writing', ?, ?,
                    strftime('%Y-%m-%dT%H:%M:%fZ','now'), 'writing')
            """,
            (REL, gid),
        )
        await db.conn.commit()
        await db.close()

    asyncio.run(seed())

    app = create_app(settings)
    with TestClient(app) as client:
        r = client.get("/api/v1/reclaims/req-doubt")
        assert r.status_code == 200 and r.json()["status"] == "unknown"

        reclaim_file = os.path.join(settings.cgroup_root, REL, "memory.reclaim")
        before = open(reclaim_file).read() if os.path.exists(reclaim_file) else None

        r = client.post(
            "/api/v1/reclaims",
            json={"build_id": "BR", "target_bytes": 4096, "request_id": "req-doubt"},
        )
        assert r.status_code == 200 and r.json()["status"] == "unknown"

        after = open(reclaim_file).read() if os.path.exists(reclaim_file) else None
        assert before == after  # 同号重送没有产生新写入

        # 列表接口包含该请求
        listing = client.get("/api/v1/reclaims").json()["items"]
        assert any(i["request_id"] == "req-doubt" for i in listing)
