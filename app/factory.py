from __future__ import annotations

from fastapi import FastAPI

from .api import create_router
from .config import AppConfig
from .services import ConsistencyMode, build_service


def create_app(mode: ConsistencyMode) -> FastAPI:
    config = AppConfig.from_env(mode.value)
    app = FastAPI(
        title=f"Twitter Feed Demo ({mode.value.title()} Consistency)",
        version="0.1.0",
    )
    service = build_service(config.replication, mode)
    app.include_router(create_router(service, mode))

    @app.get("/health", tags=["system"])
    async def healthcheck() -> dict[str, str]:
        return {"status": "ok", "mode": mode.value}

    return app


def create_eventual_app() -> FastAPI:
    return create_app(ConsistencyMode.EVENTUAL)


def create_causal_app() -> FastAPI:
    return create_app(ConsistencyMode.CAUSAL)
