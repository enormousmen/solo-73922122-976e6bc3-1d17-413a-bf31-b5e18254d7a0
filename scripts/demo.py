#!/usr/bin/env python3
"""端到端演示：构建 OOM 查询 API 的全部关键场景。

覆盖：
  场景 1  正常构建：开工/退出同组读数一致         -> no_oom
  场景 2  OOM 构建：同组 oom_kill 增长并留证据     -> oom_occurred
  场景 3  换组隔离：同路径换成新组后新组读数不计入 -> unknown（查旧构建不被污染）
  场景 4  重复通知：重复 start/finish 不重置读数/结论
  场景 5  重启持久化：重启服务后旧结论、证据、事件仍可查

仅依赖标准库（urllib），可直接在容器内运行：
    python -m scripts.demo --api-base http://localhost:8000 --keep-root
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

# 允许以 `python scripts/demo.py` 方式运行
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.cgroup_ctl import (  # noqa: E402
    create_group,
    recreate_group,
    remove_group,
    set_oom_kill,
    stat_group,
)

CGROUP_REL = "ci/runner-main"


class ApiClient:
    def __init__(self, base_url: str):
        self.base_url = base_url.rstrip("/")

    def _request(self, method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            self.base_url + path, data=data, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8"))

    def notify(self, build_id: str, lifecycle: str, rel_path: str, cgroup_id: int | None = None):
        payload = {
            "build_id": build_id,
            "lifecycle": lifecycle,
            "cgroup_path": rel_path,
        }
        if cgroup_id is not None:
            payload["cgroup_id"] = cgroup_id
        return self._request("POST", "/api/v1/notifications", payload)

    def status(self, build_id: str):
        return self._request("GET", f"/api/v1/builds/{build_id}")

    def sample_now(self):
        return self._request("POST", "/api/v1/admin/sample-now")

    def wait_healthy(self, timeout: float = 20.0) -> None:
        deadline = time.time() + timeout
        last_err = None
        while time.time() < deadline:
            try:
                code, _ = self._request("GET", "/health")
                if code == 200:
                    return
            except OSError as exc:
                last_err = exc
            time.sleep(0.4)
        raise RuntimeError(f"API 在 {timeout}s 内未就绪：{last_err}")


def banner(title: str) -> None:
    print("\n" + "=" * 72)
    print(f"  {title}")
    print("=" * 72)


def show_status(client: ApiClient, build_id: str) -> dict:
    code, body = client.status(build_id)
    assert code == 200, body
    print(
        f"[{build_id}] status={body['status']} reason={body['reason']}\n"
        f"  cgroup_id={body['cgroup_id']} baseline={body['baseline_oom_kill']} "
        f"max={body['max_oom_kill']} 同组读数={body['same_group_reading_count']} "
        f"证据={body['evidence_files']}"
    )
    for ev in body["events"]:
        print(f"  - event {ev['event_type']}: {ev['detail']}")
    return body


def assert_eq(name: str, actual, expected) -> None:
    ok = actual == expected
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}: 实际={actual!r} 期望={expected!r}")
    if not ok:
        raise AssertionError(name)


def _stop_proc(proc: subprocess.Popen) -> None:
    if proc.poll() is not None:
        return
    for sig in ("terminate", "kill"):
        try:
            getattr(proc, sig)()
            proc.wait(timeout=10)
            return
        except (PermissionError, ProcessLookupError, subprocess.TimeoutExpired):
            continue


def main() -> int:
    parser = argparse.ArgumentParser(description="OOM 查询 API 端到端演示")
    parser.add_argument("--api-base", default="http://localhost:8000")
    parser.add_argument(
        "--cgroup-root",
        default=None,
        help="样例 cgroup 根目录；默认新建临时目录（与容器共享时用 /tmp/sample-cgroups）",
    )
    parser.add_argument("--keep-root", action="store_true", help="结束后保留样例组目录")
    parser.add_argument(
        "--spawn-server",
        action="store_true",
        help="自行拉起 uvicorn（本地裸机演示用），需要可写 DB 目录",
    )
    parser.add_argument("--port", type=int, default=8000, help="spawn-server 时监听端口")
    parser.add_argument("--db-path", default=None)
    parser.add_argument("--evidence-dir", default=None)
    args = parser.parse_args()

    owns_root = args.cgroup_root is None
    cgroup_root = args.cgroup_root or tempfile.mkdtemp(prefix="sample-cgroups-")
    db_path = args.db_path or os.path.join(tempfile.mkdtemp(prefix="oom-db-"), "oom.db")
    evidence_dir = args.evidence_dir or os.path.join(os.path.dirname(db_path), "evidence")
    print(f"样例 cgroup 根目录: {cgroup_root}")
    print(f"数据库: {db_path}")
    print(f"证据目录: {evidence_dir}")

    server_proc = None
    if args.spawn_server:
        env = dict(os.environ)
        env.update(
            CGROUP_ROOT=cgroup_root,
            DB_PATH=db_path,
            EVIDENCE_DIR=evidence_dir,
            SAMPLER_ENABLED="0",
        )
        server_proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "uvicorn",
                "app.main:app",
                "--host",
                "127.0.0.1",
                "--port",
                str(args.port),
            ],
            env=env,
            cwd=str(Path(__file__).resolve().parents[1]),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        api_base = f"http://127.0.0.1:{args.port}"
    else:
        api_base = args.api_base

    client = ApiClient(api_base)
    try:
        client.wait_healthy()

        # ---------------- 场景 1：正常构建，无 OOM ----------------
        banner("场景 1  正常构建：同组开工/退出读数一致 -> no_oom")
        b1 = "build-normal-001"
        gid1 = create_group(cgroup_root, CGROUP_REL, oom_kill=0)
        stat_group(cgroup_root, CGROUP_REL)
        code, ack = client.notify(b1, "start", CGROUP_REL, gid1)
        assert_eq("start 接受", code, 200)
        assert_eq("start ack.accepted", ack["accepted"], True)
        code, ack = client.notify(b1, "finish", CGROUP_REL, gid1)
        assert_eq("finish 接受", code, 200)
        body = show_status(client, b1)
        assert_eq("结论", body["status"], "no_oom")
        assert_eq("基线", body["baseline_oom_kill"], 0)
        remove_group(cgroup_root, CGROUP_REL)

        # ---------------- 场景 2：OOM 构建，计数增长 ----------------
        banner("场景 2  OOM 构建：同组 oom_kill 0->2，留存证据 -> oom_occurred")
        b2 = "build-oom-002"
        gid2 = create_group(cgroup_root, CGROUP_REL, oom_kill=0)
        code, _ = client.notify(b2, "start", CGROUP_REL, gid2)
        assert_eq("start 接受", code, 200)
        # 构建期间内核记录两次 OOM kill
        set_oom_kill(cgroup_root, CGROUP_REL, 2)
        code, sampled = client.sample_now()
        assert_eq("手动采样 200", code, 200)
        assert_eq("采样结果", sampled["sampled"].get(b2), "sampled")
        code, ack = client.notify(b2, "finish", CGROUP_REL, gid2)
        assert_eq("finish 接受", code, 200)
        body = show_status(client, b2)
        assert_eq("结论", body["status"], "oom_occurred")
        assert_eq("最大值", body["max_oom_kill"], 2)
        assert_eq("证据文件数", len(body["evidence_files"]), 1)
        evidence_path = Path(evidence_dir) / body["evidence_files"][0]
        assert_eq("证据文件落盘", evidence_path.is_file(), True)
        print("  证据内容：")
        for line in evidence_path.read_text(encoding="utf-8").splitlines():
            print(f"    {line}")
        remove_group(cgroup_root, CGROUP_REL)

        # ---------------- 场景 3：换组隔离 ----------------
        banner("场景 3  换组：同路径重建新组（新 inode），新组读数不得污染旧构建")
        b3 = "build-swap-003"
        old_gid = create_group(cgroup_root, CGROUP_REL, oom_kill=0)
        print(f"  旧组 cgroup_id={old_gid}")
        code, _ = client.notify(b3, "start", CGROUP_REL, old_gid)
        assert_eq("start 接受", code, 200)
        # 旧组被删，同路径建起新组，且新组已经有 OOM
        new_gid = recreate_group(cgroup_root, CGROUP_REL, oom_kill=5)
        print(f"  新组 cgroup_id={new_gid}（同路径 {CGROUP_REL}）")
        assert_eq("换组后 inode 必须不同", new_gid != old_gid, True)
        stat_group(cgroup_root, CGROUP_REL)
        # 后台/手动采样发现换组：拒绝采用新组读数
        code, sampled = client.sample_now()
        assert_eq("采样识别换组", sampled["sampled"].get(b3), "group_replaced")
        # 运行器随后发来的退出通知也属于新组，同样不能算到旧构建
        code, ack = client.notify(b3, "finish", CGROUP_REL, new_gid)
        print(f"  退出通知应答: {ack}")
        body = show_status(client, b3)
        assert_eq("结论（读数不足）", body["status"], "unknown")
        assert_eq("同组读数只有开工 1 条", body["same_group_reading_count"], 1)
        assert_eq("最大读数不被新组污染", body["max_oom_kill"], 0)
        event_types = {e["event_type"] for e in body["events"]}
        assert_eq("记录换组事件", "sample_group_replaced" in event_types, True)
        remove_group(cgroup_root, CGROUP_REL)

        # ---------------- 场景 4：重复通知不重置 ----------------
        banner("场景 4  重复通知：重复 start/finish 不重置基线与结论")
        b4 = "build-dup-004"
        gid4 = create_group(cgroup_root, CGROUP_REL, oom_kill=1)
        client.notify(b4, "start", CGROUP_REL, gid4)
        set_oom_kill(cgroup_root, CGROUP_REL, 3)
        client.sample_now()
        # 重复 start：当前读数 3 也只是追加，基线必须仍是 1
        code, ack = client.notify(b4, "start", CGROUP_REL, gid4)
        assert_eq("重复 start 被标记 duplicate", ack["duplicate"], True)
        client.notify(b4, "finish", CGROUP_REL, gid4)
        code, ack = client.notify(b4, "finish", CGROUP_REL, gid4)
        assert_eq("重复 finish 被标记 duplicate", ack["duplicate"], True)
        body = show_status(client, b4)
        assert_eq("基线未被重置", body["baseline_oom_kill"], 1)
        assert_eq("结论仍为 OOM", body["status"], "oom_occurred")
        remove_group(cgroup_root, CGROUP_REL)

        # ---------------- 场景 5：重启持久化 ----------------
        if args.spawn_server:
            banner("场景 5  重启持久化：重启服务后结论/证据/事件仍可查")
            _stop_proc(server_proc)
            server_proc = None
            env = dict(os.environ)
            env.update(
                CGROUP_ROOT=cgroup_root,
                DB_PATH=db_path,
                EVIDENCE_DIR=evidence_dir,
                SAMPLER_ENABLED="0",
            )
            server_proc = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "uvicorn",
                    "app.main:app",
                    "--host",
                    "127.0.0.1",
                    "--port",
                    str(args.port),
                ],
                env=env,
                cwd=str(Path(__file__).resolve().parents[1]),
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
            )
            client.wait_healthy()
            for bid, expect in [
                (b1, "no_oom"),
                (b2, "oom_occurred"),
                (b3, "unknown"),
                (b4, "oom_occurred"),
            ]:
                code, body = client.status(bid)
                assert_eq(f"重启后 {bid} 结论", body["status"], expect)
        else:
            banner("场景 5  重启持久化（容器场景）")
            print("  跳过进程重启；请执行 `docker compose restart api` 后重新 GET 各构建，")
            print("  SQLite 与证据文件位于持久化卷 /data，结论保持不变。")

        banner("汇总")
        code, builds = client._request("GET", "/api/v1/builds")
        for item in builds:
            print(
                f"  {item['build_id']:<18} {item['status']:<14} "
                f"baseline={item['baseline_oom_kill']} max={item['max_oom_kill']}"
            )
        print("\n全部断言通过。")
        return 0
    finally:
        if server_proc is not None:
            _stop_proc(server_proc)
        if owns_root and not args.keep_root:
            shutil.rmtree(cgroup_root, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
