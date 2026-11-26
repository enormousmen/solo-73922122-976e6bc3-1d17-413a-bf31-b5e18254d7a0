"""FastAPI 应用入口。

路由：
- GET  /health                                  健康检查
- POST /api/v1/notifications                    运行器开工/退出通知
- GET  /api/v1/builds                           构建结论列表
- GET  /api/v1/builds/{build_id}                单个构建的完整证据链（读数+事件）
- POST /api/v1/admin/sample-now                 立即触发一次采样（演示/排障用）
- POST /api/v1/reclaims                         申请内存回收（build_id/target_bytes/request_id）
- POST /api/v1/builds/{build_id}/reclaim        同上，构建号取自路径
- GET  /api/v1/reclaims/{request_id}            按请求号查询回收结果
- GET  /api/v1/reclaims                         回收请求列表（运维/演示）

兼容性别名：/api/v1/reclaim、/api/v1/reclaim-requests 下的同名查询。
"""

from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse

from .cgroup import CgroupReader
from .config import Settings, get_settings
from .database import Database
from .schemas import (
    BuildStatusOut,
    NotificationAck,
    NotificationIn,
    ReclaimForBuildIn,
    ReclaimRequestIn,
)
from .service import (
    OomService,
    ReclaimBuildNotFoundError,
    ReclaimRequestConflictError,
)


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    reader = CgroupReader(settings)
    database = Database(settings.db_path)
    service = OomService(settings, database, reader)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await service.start()
        app.state.service = service
        try:
            yield
        finally:
            await service.stop()

    app = FastAPI(
        title="CI 构建 OOM 查询 / 内存回收 API",
        version="1.1.0",
        description=(
            "基于 cgroup v2 的构建期 OOM 杀进程判定服务，"
            "并支持按请求号幂等申请向原组 memory.reclaim 写入目标字节数"
        ),
        lifespan=lifespan,
    )
    app.state.service = service

    def get_service() -> OomService:
        return app.state.service

    # ------------------------------------------------------------------
    # 异常处理：同号改参 -> 409；未知构建 -> 404
    # ------------------------------------------------------------------

    @app.exception_handler(ReclaimRequestConflictError)
    async def _reclaim_conflict_handler(
        request: Request, exc: ReclaimRequestConflictError
    ) -> JSONResponse:
        # 顶层既放 detail 也展开已存在记录，方便不同客户端直接读取
        content = {"detail": str(exc), **exc.record}
        return JSONResponse(status_code=409, content=content)

    @app.exception_handler(ReclaimBuildNotFoundError)
    async def _reclaim_build_not_found_handler(
        request: Request, exc: ReclaimBuildNotFoundError
    ) -> JSONResponse:
        return JSONResponse(status_code=404, content={"detail": str(exc)})

    @app.get("/health")
    async def health() -> dict:
        return {"status": "ok", "cgroup_root": settings.cgroup_root}

    @app.post("/api/v1/notifications", response_model=NotificationAck)
    async def receive_notification(
        payload: NotificationIn,
        svc: OomService = Depends(get_service),
    ) -> NotificationAck:
        result = await svc.handle_notification(
            build_id=payload.build_id,
            lifecycle=payload.lifecycle,
            cgroup_path=payload.cgroup_path,
            runner_cgroup_id=payload.cgroup_id,
        )
        return NotificationAck(**result)

    @app.get("/api/v1/builds", response_model=list[dict])
    async def list_builds(svc: OomService = Depends(get_service)) -> list[dict]:
        return await svc.list_builds()

    @app.get("/api/v1/builds/{build_id}", response_model=BuildStatusOut)
    async def get_build(build_id: str, svc: OomService = Depends(get_service)) -> BuildStatusOut:
        status = await svc.get_status(build_id)
        if status is None:
            raise HTTPException(status_code=404, detail=f"未知构建: {build_id}")
        return BuildStatusOut(**status)

    @app.post("/api/v1/admin/sample-now")
    async def sample_now(svc: OomService = Depends(get_service)) -> dict:
        results = await svc.sample_once()
        return {"sampled": results}

    # ------------------------------------------------------------------
    # 内存回收
    # ------------------------------------------------------------------

    def _resolve_request_id(
        payload_request_id: str | None,
        idempotency_key: str | None,
        x_request_id: str | None,
    ) -> str:
        header_id = idempotency_key or x_request_id
        if payload_request_id and header_id and payload_request_id != header_id:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"请求体 request_id={payload_request_id!r} 与幂等请求头 "
                    f"{header_id!r} 不一致"
                ),
            )
        request_id = payload_request_id or header_id
        if not request_id or not request_id.strip():
            raise HTTPException(
                status_code=422,
                detail=(
                    "必须提供请求号：请求体 request_id 字段或 "
                    "Idempotency-Key / X-Request-Id 请求头"
                ),
            )
        return request_id.strip()

    @app.post("/api/v1/reclaims")
    @app.post("/api/v1/reclaim")
    @app.post("/api/v1/memory/reclaim")
    async def create_reclaim(
        payload: ReclaimRequestIn,
        svc: OomService = Depends(get_service),
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
        x_request_id: str | None = Header(default=None, alias="X-Request-Id"),
    ) -> dict:
        request_id = _resolve_request_id(
            payload.request_id, idempotency_key, x_request_id
        )
        return await svc.submit_reclaim(
            request_id=request_id,
            build_id=payload.build_id,
            target_bytes=payload.target_bytes,
        )

    @app.post("/api/v1/builds/{build_id}/reclaim")
    async def create_reclaim_for_build(
        build_id: str,
        payload: ReclaimForBuildIn,
        svc: OomService = Depends(get_service),
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
        x_request_id: str | None = Header(default=None, alias="X-Request-Id"),
    ) -> dict:
        request_id = _resolve_request_id(
            payload.request_id, idempotency_key, x_request_id
        )
        return await svc.submit_reclaim(
            request_id=request_id,
            build_id=build_id,
            target_bytes=payload.target_bytes,
        )

    @app.get("/api/v1/reclaims")
    async def list_reclaims(svc: OomService = Depends(get_service)) -> dict:
        return {"items": await svc.list_reclaims()}

    # “请求号放在路径上”的幂等写法：PUT/POST /api/v1/reclaims/{request_id}
    @app.put("/api/v1/reclaims/{request_id}")
    @app.post("/api/v1/reclaims/{request_id}")
    async def create_reclaim_with_path_id(
        request_id: str,
        payload: ReclaimRequestIn,
        svc: OomService = Depends(get_service),
    ) -> dict:
        if payload.request_id and payload.request_id != request_id:
            raise HTTPException(
                status_code=400,
                detail="路径 request_id 与请求体 request_id 不一致",
            )
        return await svc.submit_reclaim(
            request_id=request_id,
            build_id=payload.build_id,
            target_bytes=payload.target_bytes,
        )

    async def _get_reclaim_or_404(request_id: str, svc: OomService) -> dict:
        result = await svc.get_reclaim(request_id)
        if result is None:
            raise HTTPException(status_code=404, detail=f"未知回收请求号: {request_id}")
        return result

    @app.get("/api/v1/reclaims/{request_id}")
    async def get_reclaim(
        request_id: str, svc: OomService = Depends(get_service)
    ) -> dict:
        return await _get_reclaim_or_404(request_id, svc)

    # 常见单数/复合命名别名，行为完全一致
    @app.get("/api/v1/reclaim/{request_id}")
    async def get_reclaim_alias_singular(
        request_id: str, svc: OomService = Depends(get_service)
    ) -> dict:
        return await _get_reclaim_or_404(request_id, svc)

    @app.get("/api/v1/reclaim-requests/{request_id}")
    async def get_reclaim_alias_requests(
        request_id: str, svc: OomService = Depends(get_service)
    ) -> dict:
        return await _get_reclaim_or_404(request_id, svc)

    @app.get("/api/v1/memory/reclaim/{request_id}")
    async def get_reclaim_alias_memory(
        request_id: str, svc: OomService = Depends(get_service)
    ) -> dict:
        return await _get_reclaim_or_404(request_id, svc)

    return app


app = create_app()
