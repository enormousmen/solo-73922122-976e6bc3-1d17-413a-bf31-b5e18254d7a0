"""FastAPI 应用入口。

路由：
- GET  /health                       健康检查
- POST /api/v1/notifications         运行器开工/退出通知
- GET  /api/v1/builds                构建结论列表
- GET  /api/v1/builds/{build_id}     单个构建的完整证据链（读数+事件）
- POST /api/v1/admin/sample-now      立即触发一次采样（演示/排障用）
"""

from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException

from .cgroup import CgroupReader
from .config import Settings, get_settings
from .database import Database
from .schemas import BuildStatusOut, NotificationAck, NotificationIn
from .service import OomService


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
        title="CI 构建 OOM 查询 API",
        version="1.0.0",
        description="基于 cgroup v2 memory.events.local 的构建期 OOM 杀进程判定服务",
        lifespan=lifespan,
    )
    app.state.service = service

    def get_service() -> OomService:
        return app.state.service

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

    return app


app = create_app()
