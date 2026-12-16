"""FastAPI Coordinator application for the distributed MapReduce system."""

from __future__ import annotations

import asyncio
import logging
import time
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, HTTPException, Query

from src.common.config import settings
from src.common.models import (
    HeartbeatRequest,
    HeartbeatResponse,
    JobPhase,
    JobStatusResponse,
    StartJobRequest,
    TaskAssignmentResponse,
    TaskResultRequest,
    TaskResultResponse,
    WorkerRegisterRequest,
    WorkerRegisterResponse,
)
from src.coordinator.scheduler import MapReduceScheduler

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("mapreduce.coordinator")


def create_app(scheduler: Optional[MapReduceScheduler] = None) -> FastAPI:
    sched = scheduler or MapReduceScheduler(
        heartbeat_timeout=settings.HEARTBEAT_TIMEOUT,
        output_dir=settings.OUTPUT_DIR,
    )

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        stop_event = asyncio.Event()

        async def monitor_loop() -> None:
            while not stop_event.is_set():
                sched.check_worker_timeouts()
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=0.5)
                except asyncio.TimeoutError:
                    pass

        monitor_task = asyncio.create_task(monitor_loop())
        logger.info(
            "Coordinator started (heartbeat_timeout=%.1fs)",
            sched.heartbeat_timeout,
        )
        try:
            yield
        finally:
            stop_event.set()
            monitor_task.cancel()
            try:
                await monitor_task
            except asyncio.CancelledError:
                pass

    app = FastAPI(
        title="Distributed MapReduce Coordinator",
        version="1.0.0",
        lifespan=lifespan,
    )
    app.state.scheduler = sched

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok", "phase": sched.phase}

    @app.post("/register", response_model=WorkerRegisterResponse)
    def register_worker(req: WorkerRegisterRequest) -> WorkerRegisterResponse:
        sched.register_worker(req.worker_id, req.host)
        return WorkerRegisterResponse(
            worker_id=req.worker_id,
            status="registered",
            heartbeat_interval=settings.HEARTBEAT_INTERVAL,
        )

    @app.post("/heartbeat", response_model=HeartbeatResponse)
    def heartbeat(req: HeartbeatRequest) -> HeartbeatResponse:
        state = sched.record_heartbeat(req.worker_id)
        return HeartbeatResponse(
            worker_id=state.worker_id,
            status=state.status.value,
            server_time=time.time(),
        )

    @app.post("/jobs/start")
    def start_job(req: Optional[StartJobRequest] = None) -> dict:
        req = req or StartJobRequest()
        data_dir = req.data_dir or settings.DATA_DIR
        chunk_size = req.chunk_size_bytes or settings.CHUNK_SIZE_BYTES
        num_reducers = req.num_reducers or settings.NUM_REDUCERS

        try:
            job_id = sched.start_job(
                data_dir=data_dir,
                chunk_size_bytes=chunk_size,
                num_reducers=num_reducers,
            )
        except (FileNotFoundError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except RuntimeError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

        return {
            "job_id": job_id,
            "phase": sched.phase,
            "map_tasks": len(sched.map_tasks),
            "num_reducers": num_reducers,
            "alive_workers": len(sched.get_alive_workers()),
        }

    @app.get("/tasks/next", response_model=TaskAssignmentResponse)
    def get_next_task(worker_id: str = Query(..., min_length=1)) -> TaskAssignmentResponse:
        task = sched.assign_next_task(worker_id)
        if task is None:
            return TaskAssignmentResponse(
                task=None,
                phase=sched.phase,
                message="No pending tasks available",
            )
        return TaskAssignmentResponse(
            task=task,
            phase=sched.phase,
            message=f"Assigned {task.task_id}",
        )

    @app.post("/tasks/result", response_model=TaskResultResponse)
    def submit_task_result(req: TaskResultRequest) -> TaskResultResponse:
        return sched.submit_result(req)

    @app.get("/status", response_model=JobStatusResponse)
    def get_status() -> JobStatusResponse:
        return sched.get_status()

    @app.get("/result")
    def get_result(
        top: int = Query(20, ge=1, le=10000),
        full: bool = Query(False),
    ) -> dict:
        if sched.phase != JobPhase.COMPLETED:
            raise HTTPException(
                status_code=409,
                detail=f"Job not completed yet (current phase: {sched.phase})",
            )
        counts = sched.final_result
        return {
            "job_id": sched.job_id,
            "total_unique_words": len(counts),
            "total_word_occurrences": sum(counts.values()),
            "top_words": dict(list(counts.items())[:top]),
            "all_counts": counts if full else None,
        }

    return app


app = create_app()
