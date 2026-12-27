"""HTTP API and page for the demo. The nodes themselves do not use HTTP at all."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Literal

from fastapi import FastAPI, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field

from gossipmesh.demo.cluster import ClusterError, LocalCluster

PAGE = Path(__file__).parent / "static" / "index.html"


class Split(BaseModel):
    nodes: list[str] = Field(min_length=1, examples=[["node-1", "node-2"]])


def create_app(size: int | None = None, probe_interval: float | None = None) -> FastAPI:
    cluster = LocalCluster(
        size or int(os.environ.get("GOSSIPMESH_DEMO_NODES", "7")),
        probe_interval or float(os.environ.get("GOSSIPMESH_DEMO_PROBE_INTERVAL", "0.5")),
    )

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        await run_in_threadpool(cluster.start)
        try:
            yield
        finally:
            await run_in_threadpool(cluster.close)

    app = FastAPI(title="GossipMesh demo", version="0.1.0", lifespan=lifespan)
    app.state.cluster = cluster

    def problem(status: int, title: str, detail: str) -> JSONResponse:
        return JSONResponse(
            {"type": "about:blank", "title": title, "status": status, "detail": detail},
            status,
            media_type="application/problem+json",
        )

    @app.exception_handler(ClusterError)
    async def conflict(_: Request, error: ClusterError) -> JSONResponse:
        return problem(409, "Not possible right now", str(error))

    @app.exception_handler(KeyError)
    async def unknown(_: Request, error: KeyError) -> JSONResponse:
        return problem(404, "Unknown node", f"There is no node named {error.args[0]}.")

    @app.exception_handler(RequestValidationError)
    async def invalid(_: Request, error: RequestValidationError) -> JSONResponse:
        first = error.errors()[0]
        where = ".".join(str(part) for part in first["loc"])
        return problem(422, "Invalid request", f"{where}: {first['msg']}")

    @app.get("/", include_in_schema=False)
    def page() -> FileResponse:
        return FileResponse(PAGE)

    @app.get("/api/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/api/cluster")
    def state() -> dict[str, Any]:
        """Every node, what it believes about the others, and how fast faults were noticed."""
        return cluster.snapshot()

    @app.post("/api/nodes/{name}/{action}")
    def act(
        name: str, action: Literal["kill", "pause", "resume", "leave", "restart"]
    ) -> dict[str, Any]:
        """Kill the process, freeze it, let it go on, ask it to leave, or start it again."""
        actions: dict[str, Callable[[str], None]] = {
            "kill": cluster.kill,
            "pause": cluster.pause,
            "resume": cluster.resume,
            "leave": cluster.leave,
            "restart": cluster.restart,
        }
        actions[action](name)
        return cluster.snapshot()

    @app.post("/api/split")
    def split(request: Split) -> dict[str, Any]:
        """Cut these nodes off from the rest."""
        cluster.split(request.nodes)
        return cluster.snapshot()

    @app.post("/api/heal")
    def heal() -> dict[str, Any]:
        """Connect both sides again."""
        cluster.heal()
        return cluster.snapshot()

    return app
