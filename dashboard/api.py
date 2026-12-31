"""Local FastAPI bridge to the existing durable read-only harness.

The child process owns agent state; HTTP clients read committed snapshots and
replay the SQLite event journal. No LLM credentials or prompts go to the UI.
"""
from __future__ import annotations

import asyncio
import json
import os
import re
import sys
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from starlette.middleware.trustedhost import TrustedHostMiddleware

from .catalog import AirflowCatalog
from .jobs import JobConflict, JobManager

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "agent"))
from harness.session_store import SessionConflict, SessionStore
from harness.state import AgentState

TERMINAL = {"paused", "completed", "failed", "interrupted"}
LOCAL_ORIGINS = {f"http://{host}:{port}" for host in ("localhost", "127.0.0.1", "[::1]") for port in (5173, 8000)}


class StartRequest(BaseModel):
    dataset: str = Field(pattern=r"^[A-Za-z0-9_-]+$", max_length=100)
    run_id: str = Field(min_length=1, max_length=500)
    question: str | None = Field(default=None, max_length=4000)
    enable_rag: bool = True


def metrics(s: AgentState):
    """Use committed counters; elapsed time includes prior resumed attempts."""
    ev = s.events
    count = lambda kind: sum(e.get("kind") == kind for e in ev)
    return {
        "elapsed_seconds": max(s.elapsed_seconds, max((e.get("elapsed_seconds", 0) for e in ev), default=0)),
        "model_attempts": s.model_attempts,
        "model_retries": count("retry_wait"),
        "tool_executions": count("tool_finish"),
        "tool_errors": sum(e.get("kind") == "tool_finish" and e.get("status") == "error" for e in ev),
        "investigation_steps": s.trace_steps,
        "context_compactions": count("context_compaction") if s.advanced else None,
        "goal_redirects": s.goal_redirects if s.advanced else None,
        "stop_reason": s.stop_reason,
    }


def create_app(*, store=None, catalog=None, jobs=None, root=ROOT):
    root = Path(root)
    store = store if store is not None else SessionStore(os.getenv("AGENT_RUNTIME_DB", str(root / ".agent_runtime/agent_runtime.db")))
    catalog = catalog if catalog is not None else AirflowCatalog(root)
    jobs = jobs if jobs is not None else JobManager(root, store)

    @asynccontextmanager
    async def lifespan(_app):
        yield
        await asyncio.to_thread(jobs.shutdown)

    app = FastAPI(title="Pipeline Debugger", lifespan=lifespan)
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=["localhost", "127.0.0.1", "[::1]", "testserver"])

    @app.middleware("http")
    async def local_writes(request: Request, call_next):
        # The loopback-only demo has no user accounts. Guard cross-site browser
        # POSTs as well as Host headers; do not expose this service publicly.
        if request.method == "POST":
            origin = request.headers.get("origin")
            if origin and origin not in LOCAL_ORIGINS:
                from fastapi.responses import JSONResponse
                return JSONResponse({"detail": "Cross-origin action denied."}, status_code=403)
        return await call_next(request)

    def valid_id(session_id):
        if not re.fullmatch(r"[a-f0-9]{32}", session_id):
            raise HTTPException(404, "Session not found.")

    def detail(session_id):
        valid_id(session_id)
        job = jobs.job(session_id)
        active = job is not None and job.process.poll() is None
        try:
            s = store.load(session_id)
        except KeyError:
            if job is None:
                raise HTTPException(404, "Session not found.")
            return {"session_id": session_id, "dataset": job.dataset, "run_id": job.run_id,
                    "status": "starting" if active else "failed", "phase": "investigate",
                    "revision": 0, "worker_active": active, "can_pause": False, "can_resume": False,
                    "pause_requested": False, "metrics": {}, "task_plan": [], "goal": {},
                    "observations": [], "knowledge": [], "diagnosis": None,
                    "error": None if active else "Worker exited before its first checkpoint. See the local web_logs directory."}
        status = s.status
        if s.status == "running" and not active:
            try:
                with store.lock(session_id):
                    status = "interrupted"
            except SessionConflict:
                pass  # A CLI-owned session is actually running.
        error = s.error
        if job and not active and job.process.poll() != 0 and s.revision == job.initial_revision:
            error = "Worker exited without a new checkpoint. Check the local web_logs for configuration or resume errors."
        observations = [{k: o.get(k) for k in ("evidence_id", "tool_name", "status", "arguments")}
                        for o in s.observations]
        chunks = {}
        for o in s.observations:
            result = o.get("result")
            if o.get("tool_name") == "tool_search_knowledge" and o.get("status") == "ok" and isinstance(result, dict):
                for chunk in result.get("chunks", []):
                    if isinstance(chunk, dict) and chunk.get("chunk_id"):
                        chunks[chunk["chunk_id"]] = {**chunk, "evidence_id": o["evidence_id"]}
        return {"session_id": s.session_id, "dataset": s.dataset, "run_id": s.run_id,
                "status": status, "phase": s.phase,
                "runtime_version": s.runtime_version, "revision": s.revision, "rag_enabled": s.rag_enabled,
                "worker_active": active, "pause_requested": bool(active and job.pause_requested),
                "can_pause": bool(active and status == "running" and not job.pause_requested),
                "can_resume": status in {"paused", "interrupted"} and not active,
                "metrics": metrics(s), "task_plan": s.task_plan, "goal": s.goal_status,
                "observations": observations, "knowledge": list(chunks.values()),
                "diagnosis": s.diagnosis, "error": error}

    @app.get("/api/datasets")
    def datasets():
        return catalog.datasets()

    @app.get("/api/runs")
    def runs(dataset: str | None = None, limit: int = Query(25, ge=1, le=100)):
        try:
            return catalog.runs(dataset, limit)
        except KeyError:
            raise HTTPException(404, "Dataset not found.")

    @app.get("/api/sessions")
    def sessions():
        rows = store.list_sessions()
        seen = {r["session_id"] for r in rows}
        rows = [{"session_id": j.session_id, "updated_at": None} for j in jobs.jobs() if j.session_id not in seen] + rows
        result = []
        for row in rows:
            d = detail(row["session_id"])
            result.append({**row, **{k: d[k] for k in ("session_id", "dataset", "run_id", "status", "phase", "revision", "metrics")}, "runtime_version": d.get("runtime_version")})
        return result

    @app.get("/api/sessions/{session_id}")
    def get_session(session_id: str):
        return detail(session_id)

    @app.get("/api/sessions/{session_id}/evidence/{evidence_id}")
    def evidence(session_id: str, evidence_id: str):
        valid_id(session_id)
        try:
            state = store.load(session_id)
        except KeyError:
            raise HTTPException(404, "Session not found.")
        for o in state.observations:
            if o.get("evidence_id") == evidence_id:
                return o
        raise HTTPException(404, "Evidence not found.")

    @app.post("/api/sessions", status_code=202)
    def start(body: StartRequest):
        if not catalog.require_dataset(body.dataset):
            raise HTTPException(404, "Dataset not found.")
        if not body.run_id.strip():
            raise HTTPException(422, "Run ID cannot be blank.")
        try:
            session_id = jobs.start(body.dataset, body.run_id, (body.question or "").strip(), body.enable_rag)
        except JobConflict as exc:
            raise HTTPException(409, str(exc))
        except OSError:
            raise HTTPException(503, "Cannot launch harness worker.")
        return {"session_id": session_id}

    @app.post("/api/sessions/{session_id}/pause", status_code=202)
    def pause(session_id: str):
        detail(session_id)
        try:
            jobs.pause(session_id)
        except JobConflict as exc:
            raise HTTPException(409, str(exc))
        return {"session_id": session_id}

    @app.post("/api/sessions/{session_id}/resume", status_code=202)
    def resume(session_id: str):
        d = detail(session_id)
        if not d["can_resume"]:
            raise HTTPException(409, "Session cannot resume while active or terminal.")
        try:
            jobs.resume(session_id)
        except (JobConflict, KeyError) as exc:
            raise HTTPException(409, str(exc))
        except OSError:
            raise HTTPException(503, "Cannot launch harness worker.")
        return {"session_id": session_id}

    @app.get("/api/sessions/{session_id}/events")
    async def events(session_id: str, request: Request, after: int = Query(0, ge=0)):
        await asyncio.to_thread(detail, session_id)
        try:
            cursor = max(after, int(request.headers.get("last-event-id", "0")))
        except ValueError:
            raise HTTPException(400, "Invalid event cursor.")

        def frame(kind, payload, seq=None):
            return (f"id: {seq}\n" if seq is not None else "") + f"event: {kind}\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n"

        async def stream():
            nonlocal cursor
            last = None
            heartbeat = 0
            while not await request.is_disconnected():
                # The state and events are in the same SQLite transaction.
                d = await asyncio.to_thread(detail, session_id)
                for event in await asyncio.to_thread(store.events, session_id, cursor):
                    cursor = event["seq"]
                    yield frame("trace", event, cursor)
                key = (d["revision"], d["status"], d["worker_active"], d["pause_requested"])
                if key != last:
                    yield frame("snapshot", d)
                    last = key
                if d["status"] in TERMINAL and not d["worker_active"]:
                    # Refresh after terminal observation so no final trace gets lost.
                    for event in await asyncio.to_thread(store.events, session_id, cursor):
                        cursor = event["seq"]
                        yield frame("trace", event, cursor)
                    yield frame("end", {"status": d["status"]})
                    break
                heartbeat += 1
                if heartbeat % 25 == 0:
                    yield ": heartbeat\n\n"
                await asyncio.sleep(.4)

        return StreamingResponse(stream(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    # Development uses the Vite proxy. A production *local* build can be
    # served by the same HTTP origin, with no separate frontend process.
    if (root / "frontend/dist/index.html").is_file():
        app.mount("/", StaticFiles(directory=root / "frontend/dist", html=True), name="frontend")
    return app


app = create_app()
