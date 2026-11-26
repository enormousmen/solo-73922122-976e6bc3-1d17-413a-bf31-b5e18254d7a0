#!/usr/bin/env python3
"""端到端演示：OOM 查询 + 内存回收 API 的全部关键场景。

覆盖：
  场景 1  正常构建：开工/退出同组读数一致         -> no_oom
  场景 2  OOM 构建：同组 oom_kill 增长并留证据     -> oom_occurred
  场景 3  换组隔离：同路径换成新组后新组读数不计入 -> unknown
  场景 4  重复通知：重复 start/finish 不重置读数/结论
  场景 5  重启持久化：重启服务后旧结论、证据、事件仍可查
  场景 6  内存回收：写 memory.reclaim、同号重试只写一次、改参 409
  场景 7  EAGAIN：target_not_reached，提示未达目标/可能部分回收
  场景 8  退出取消：cancelled，不写入
  场景 9  换组拦截：group_replaced，不写新组
  场景 10 慢写入并发：退出通知与 OOM 采样照常快速完成
  场景 11 重启恢复：writing 存疑行 -> unknown，同号不再写

仅依赖标准库（urllib/sqlite3/threading），可直接在容器内运行：
    python -m scripts.demo --api-base http://localhost:8000 --keep-root
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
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
    set_delay,
    set_eagain,
    set_oom_kill,
    stat_group,
)

CGROUP_REL = "ci/runner-main"
RECLAIM_REL = "ci/reclaim-demo"


class ApiClient:
    def __init__(self, base_url: str):
        self.base_url = base_url.rstrip("/")

    def _request(
        self,
        method: str,
        path: str,
        body: dict | None = None,
        extra_headers: dict | None = None,
        timeout: float = 10,
    ) -> tuple[int, dict]:
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        if extra_headers:
            headers.update(extra_headers)
        req = urllib.request.Request(
            self.base_url + path, data=data, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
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

    def reclaim(
        self,
        request_id: str,
        build_id: str,
        target_bytes: int,
        *,
        use_header: bool = False,
        timeout: float = 10,
    ):
        """发起回收。use_header=True 时请求号走 Idempotency-Key 头。"""
        if use_header:
            return self._request(
                "POST",
                "/api/v1/reclaims",
                {"build_id": build_id, "target_bytes": target_bytes},
                extra_headers={"Idempotency-Key": request_id},
                timeout=timeout,
            )
        return self._request(
            "POST",
            "/api/v1/reclaims",
            {
                "build_id": build_id,
                "target_bytes": target_bytes,
                "request_id": request_id,
            },
            timeout=timeout,
        )

    def get_reclaim(self, request_id: str):
        return self._request("GET", f"/api/v1/reclaims/{request_id}")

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


def fresh_group(root: str, rel_path: str, oom_kill: int = 0) -> int:
    """场景幂等建组：先清掉 init-groups 或上次演示留下的同名组，再新建。"""
    remove_group(root, rel_path)
    return create_group(root, rel_path, oom_kill)


def show_reclaim(client: ApiClient, request_id: str) -> dict:
    code, body = client.get_reclaim(request_id)
    assert code == 200, body
    print(
        f"[{request_id}] status={body['status']} outcome={body.get('outcome')} "
        f"target={body['target_bytes']} cgroup_id={body.get('cgroup_id')} "
        f"errno={body.get('errno')} code={body.get('error_code')}"
    )
    print(f"    {body['message']}")
    return body


def spawn_server(
    args, cgroup_root: str, db_path: str, evidence_dir: str, port: int | None = None
) -> subprocess.Popen:
    env = dict(os.environ)
    env.update(
        CGROUP_ROOT=cgroup_root,
        DB_PATH=db_path,
        EVIDENCE_DIR=evidence_dir,
        SAMPLER_ENABLED="0",
    )
    return subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "app.main:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(port or args.port),
        ],
        env=env,
        cwd=str(Path(__file__).resolve().parents[1]),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )


def _free_port() -> int:
    import socket

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def restart_on_fresh_port_if_needed(
    args, cgroup_root, db_path, evidence_dir, old_proc, current_port
):
    """停旧服务；停不掉（信号被禁）就换空闲端口起新一代。

    返回 (new_proc, new_port, new_client)。
    """
    stopped = _stop_proc(old_proc) if old_proc is not None else True
    if stopped:
        port = current_port
    else:
        port = _free_port()
        print(
            f"  [note] 环境禁止向旧服务进程发信号，旧进程仍占用 {current_port}；"
            f"改用新端口 {port} 启动新一代服务验证重启恢复（DB/样例目录不变）"
        )
    proc = spawn_server(args, cgroup_root, db_path, evidence_dir, port=port)
    new_client = ApiClient(f"http://127.0.0.1:{port}")
    new_client.wait_healthy()
    return proc, port, new_client


def _stop_proc(proc: subprocess.Popen) -> bool:
    """尽力停止子进程；返回进程是否已退出。

    某些受限沙箱会以 EPERM 拒绝 kill（即使进程是当前脚本的子进程），
    此时返回 False，由调用方改用新端口启动“新一代服务”。
    """
    if proc.poll() is not None:
        return True
    for sig in ("terminate", "kill"):
        try:
            getattr(proc, sig)()
            proc.wait(timeout=10)
            return True
        except (PermissionError, ProcessLookupError):
            # 信号被环境拒绝：换另一个信号通常也会被拒，直接上报未退出
            return proc.poll() is not None
        except subprocess.TimeoutExpired:
            continue
    return proc.poll() is not None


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
        server_proc = spawn_server(args, cgroup_root, db_path, evidence_dir)
        api_base = f"http://127.0.0.1:{args.port}"
    else:
        api_base = args.api_base

    client = ApiClient(api_base)
    current_port = args.port
    try:
        client.wait_healthy()

        # ---------------- 场景 1：正常构建，无 OOM ----------------
        banner("场景 1  正常构建：同组开工/退出读数一致 -> no_oom")
        b1 = "build-normal-001"
        gid1 = fresh_group(cgroup_root, CGROUP_REL, oom_kill=0)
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
        gid2 = fresh_group(cgroup_root, CGROUP_REL, oom_kill=0)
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
        old_gid = fresh_group(cgroup_root, CGROUP_REL, oom_kill=0)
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
        gid4 = fresh_group(cgroup_root, CGROUP_REL, oom_kill=1)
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
            server_proc, current_port, client = restart_on_fresh_port_if_needed(
                args, cgroup_root, db_path, evidence_dir, server_proc, current_port
            )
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

        # ---------------- 场景 6：内存回收 + 同号幂等 + 改参冲突 ----------------
        banner("场景 6  内存回收：写 memory.reclaim、同号重试只写一次、改参 409")
        b6 = "build-reclaim-006"
        req6 = "req-reclaim-006"
        target6 = 256 * 1024 * 1024
        gid6 = fresh_group(cgroup_root, RECLAIM_REL, 0)
        code, ack = client.notify(b6, "start", RECLAIM_REL, gid6)
        assert_eq("start 接受", code, 200)
        code, out = client.reclaim(req6, b6, target6)
        assert_eq("回收请求 HTTP 200", code, 200)
        assert_eq("回收状态", out["status"], "completed")
        stat_group(cgroup_root, RECLAIM_REL)
        written6 = int(
            (Path(cgroup_root) / RECLAIM_REL / "memory.reclaim")
            .read_text(encoding="utf-8")
            .strip()
        )
        assert_eq("memory.reclaim 中的目标字节数", written6, target6)

        # 黑盒证明“同号只写一次”：把文件改成哨兵，重送后哨兵必须保留
        reclaim_file6 = Path(cgroup_root) / RECLAIM_REL / "memory.reclaim"
        reclaim_file6.write_text("SENTINEL_NO_REWRITE\n", encoding="utf-8")
        code, replay = client.reclaim(req6, b6, target6)
        assert_eq("同号重送 HTTP 200", code, 200)
        assert_eq("同号重送结果一致", replay["status"], "completed")
        assert_eq(
            "同号重送不再次写入（哨兵保留）",
            reclaim_file6.read_text(encoding="utf-8"),
            "SENTINEL_NO_REWRITE\n",
        )
        code, conflict = client.reclaim(req6, b6, target6 * 2)
        assert_eq("同号改参重送 -> 409", code, 409)
        print(f"  409 detail: {conflict.get('detail')}")
        show_reclaim(client, req6)
        remove_group(cgroup_root, RECLAIM_REL)

        # ---------------- 场景 7：EAGAIN ----------------
        banner("场景 7  内核 EAGAIN：告知未达目标、可能已释放部分内存")
        b7 = "build-reclaim-007"
        req7 = "req-reclaim-007"
        gid7 = fresh_group(cgroup_root, RECLAIM_REL, 0)
        set_eagain(cgroup_root, RECLAIM_REL, True)  # 模拟内核回收未达目标
        client.notify(b7, "start", RECLAIM_REL, gid7)
        code, out = client.reclaim(req7, b7, 512 * 1024 * 1024)
        assert_eq("EAGAIN 仍以 200 返回业务结果", code, 200)
        assert_eq("状态为 target_not_reached", out["status"], "target_not_reached")
        assert_eq("error_code=EAGAIN", out["error_code"], "EAGAIN")
        assert ("回收未达目标" in out["message"]) and (
            "可能已释放部分内存" in out["message"]
        )
        print(f"  值班员提示：{out['message']}")
        show_reclaim(client, req7)
        remove_group(cgroup_root, RECLAIM_REL)

        # ---------------- 场景 8：退出后取消 ----------------
        banner("场景 8  写入前已登记构建退出 -> cancelled，绝不写入")
        b8 = "build-reclaim-008"
        req8 = "req-reclaim-008"
        gid8 = fresh_group(cgroup_root, RECLAIM_REL, 0)
        client.notify(b8, "start", RECLAIM_REL, gid8)
        code, _ = client.notify(b8, "finish", RECLAIM_REL, gid8)
        assert_eq("finish 通知 200", code, 200)
        code, out = client.reclaim(req8, b8, 4096)
        assert_eq("回收请求 200", code, 200)
        assert_eq("状态 cancelled", out["status"], "cancelled")
        content8 = (
            Path(cgroup_root) / RECLAIM_REL / "memory.reclaim"
        ).read_text(encoding="utf-8")
        assert_eq("memory.reclaim 仍为空", content8, "")
        remove_group(cgroup_root, RECLAIM_REL)

        # ---------------- 场景 9：同路径换组 ----------------
        banner("场景 9  同路径换组：旧请求不得写到新组 -> group_replaced")
        b9 = "build-reclaim-009"
        req9 = "req-reclaim-009"
        old_gid9 = fresh_group(cgroup_root, RECLAIM_REL, 0)
        client.notify(b9, "start", RECLAIM_REL, old_gid9)
        new_gid9 = recreate_group(cgroup_root, RECLAIM_REL, 0)
        print(f"  旧组 cgroup_id={old_gid9} -> 新组 cgroup_id={new_gid9}")
        code, out = client.reclaim(req9, b9, 4096)
        assert_eq("回收请求 200", code, 200)
        assert_eq("状态 group_replaced", out["status"], "group_replaced")
        content9 = (
            Path(cgroup_root) / RECLAIM_REL / "memory.reclaim"
        ).read_text(encoding="utf-8")
        assert_eq("新组 memory.reclaim 未被写入", content9, "")
        show_reclaim(client, req9)
        remove_group(cgroup_root, RECLAIM_REL)

        # ---------------- 场景 10：慢写入不阻塞通知/采样 ----------------
        banner("场景 10  回收写入再慢（模拟 2s），退出通知与 OOM 采样照常处理")
        b10 = "build-reclaim-010"
        req10 = "req-reclaim-010"
        rel10b = RECLAIM_REL + "-sampler"
        gid10 = fresh_group(cgroup_root, RECLAIM_REL, 0)
        gid10b = fresh_group(cgroup_root, rel10b, 0)
        set_delay(cgroup_root, RECLAIM_REL, 2.0)
        client.notify(b10, "start", RECLAIM_REL, gid10)
        client.notify("build-sampler-010", "start", rel10b, gid10b)

        box: dict = {}

        def _slow_reclaim_worker() -> None:
            box["result"] = client.reclaim(req10, b10, 4096, timeout=20)

        worker = threading.Thread(target=_slow_reclaim_worker, daemon=True)
        worker.start()

        # 等服务端把状态推进到 writing
        deadline = time.time() + 5
        while time.time() < deadline:
            code, body = client.get_reclaim(req10)
            if code == 200 and body["status"] == "writing":
                break
            time.sleep(0.1)
        code, body = client.get_reclaim(req10)
        assert_eq("慢写入期间可查到 writing", body["status"], "writing")

        t0 = time.monotonic()
        code, ack = client.notify(b10, "finish", RECLAIM_REL, gid10)
        finish_elapsed = time.monotonic() - t0
        assert_eq("慢写入期间退出通知仍 200", code, 200)
        print(f"  退出通知耗时 {finish_elapsed:.3f}s（写入线程仍阻塞中）")
        assert finish_elapsed < 3.0

        t0 = time.monotonic()
        code, sampled = client.sample_now()
        sample_elapsed = time.monotonic() - t0
        assert_eq("采样接口 200", code, 200)
        assert_eq(
            "另一个构建的 OOM 采样照常完成",
            sampled["sampled"].get("build-sampler-010"),
            "sampled",
        )
        print(f"  sample-now 耗时 {sample_elapsed:.3f}s")
        assert sample_elapsed < 3.0

        worker.join(timeout=15)
        assert not worker.is_alive(), "慢回收工作线程未在限定时间内结束"
        code, out10 = box["result"]
        assert_eq("慢回收最终 200", code, 200)
        assert_eq("慢回收最终 completed", out10["status"], "completed")
        remove_group(cgroup_root, RECLAIM_REL)
        remove_group(cgroup_root, rel10b)

        # ---------------- 场景 11：重启后在途请求 -> 结果未知 ----------------
        banner("场景 11  重启恢复：写入可能已发生但结果未保存 -> unknown，同号不再写")
        req11 = "req-crash-011"
        b11 = "build-crash-011"
        rel11 = RECLAIM_REL + "-crash"
        gid11 = fresh_group(cgroup_root, rel11, 0)
        client.notify(b11, "start", rel11, gid11)

        if args.spawn_server:
            stopped = _stop_proc(server_proc)
            if stopped:
                next_port = current_port
            else:
                next_port = _free_port()
                print(
                    f"  [note] 无法终止旧进程，改用新端口 {next_port} 启动新一代服务"
                )

            # 模拟进程在 writing 标记提交后、最终结果落库前被 kill
            conn = sqlite3.connect(db_path)
            try:
                conn.execute(
                    """
                    INSERT OR REPLACE INTO reclaim_requests
                        (request_id, build_id, target_bytes, status,
                         cgroup_path, cgroup_id, started_write_at, message)
                    VALUES (?, ?, 4096, 'writing', ?, ?,
                            strftime('%Y-%m-%dT%H:%M:%fZ','now'), 'writing...')
                    """,
                    (req11, b11, rel11, gid11),
                )
                conn.commit()
            finally:
                conn.close()

            server_proc = spawn_server(
                args, cgroup_root, db_path, evidence_dir, port=next_port
            )
            current_port = next_port
            client = ApiClient(f"http://127.0.0.1:{next_port}")
            client.wait_healthy()

            body = show_reclaim(client, req11)
            assert_eq("重启后状态 unknown", body["status"], "unknown")
            assert_eq(
                "由启动恢复标记（写入存疑）",
                body["error_code"],
                "result_unknown_write_in_doubt",
            )
            reclaim11 = Path(cgroup_root) / rel11 / "memory.reclaim"
            before = reclaim11.read_text(encoding="utf-8") if reclaim11.exists() else ""
            code, out = client.reclaim(req11, b11, 4096)
            assert_eq("同号重送 200", code, 200)
            assert_eq("同号重送仍是 unknown", out["status"], "unknown")
            after = reclaim11.read_text(encoding="utf-8") if reclaim11.exists() else ""
            assert_eq("同号重送不产生写入", after, before)
            code, _ = client.reclaim(req11, b11, 99999)
            assert_eq("unknown 后同号改参仍 409", code, 409)
            remove_group(cgroup_root, rel11)
        else:
            print("  容器场景可这样验证：")
            print("    1) 发起回收后、完成前 kill -9 api 进程（或直接把该行 status 置为 writing）；")
            print("    2) docker compose restart api；")
            print(f"    3) GET /api/v1/reclaims/{req11} -> status=unknown；")
            print("    4) 同号同参/改参重送均不会再次写入（改参返回 409）。")

        banner("汇总")
        code, builds = client._request("GET", "/api/v1/builds")
        for item in builds:
            print(
                f"  build {item['build_id']:<22} {item['status']:<14} "
                f"baseline={item['baseline_oom_kill']} max={item['max_oom_kill']}"
            )
        code, reclaim_list = client._request("GET", "/api/v1/reclaims")
        for item in reclaim_list.get("items", []):
            print(
                f"  reclaim {item['request_id']:<20} {item['status']:<20} "
                f"build={item['build_id']} target={item['target_bytes']}"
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
