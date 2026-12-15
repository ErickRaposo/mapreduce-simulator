"""Task scheduler, heartbeat monitor, and fault-tolerance logic for the Coordinator."""

from __future__ import annotations

import logging
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional

from src.common.models import (
    JobPhase,
    JobStatusResponse,
    TaskPayload,
    TaskResultRequest,
    TaskResultResponse,
    TaskStatus,
    TaskType,
    WorkerInfo,
    WorkerStatus,
)
from src.pipeline.metrics import JobMetrics
from src.pipeline.partitioner import partition_directory
from src.pipeline.shuffler import merge_reduce_outputs, shuffle_map_outputs

logger = logging.getLogger("mapreduce.scheduler")


@dataclass
class WorkerState:
    worker_id: str
    host: str
    status: WorkerStatus = WorkerStatus.ALIVE
    last_heartbeat: float = 0.0
    completed_tasks: int = 0
    failed_tasks: int = 0


@dataclass
class ManagedTask:
    task_id: str
    task_type: TaskType
    partition_id: int
    status: TaskStatus = TaskStatus.PENDING
    attempt: int = 1
    assigned_worker: Optional[str] = None
    started_at: Optional[float] = None
    # Payload fields
    text: Optional[str] = None
    source_file: Optional[str] = None
    grouped_data: Optional[Dict[str, List[int]]] = None


class MapReduceScheduler:
    """Manages job lifecycle, task queue, worker heartbeats, and failure recovery."""

    def __init__(
        self,
        heartbeat_timeout: float = 3.5,
        output_dir: str | Path = "/app/output",
    ) -> None:
        self.heartbeat_timeout = heartbeat_timeout
        self.output_dir = Path(output_dir)

        self.workers: Dict[str, WorkerState] = {}
        self.job_id: Optional[str] = None
        self.phase: JobPhase = JobPhase.IDLE
        self.num_reducers: int = 6

        self.map_tasks: Dict[str, ManagedTask] = {}
        self.reduce_tasks: Dict[str, ManagedTask] = {}
        self.map_results: Dict[str, Dict[str, int]] = {}
        self.reduce_results: Dict[str, Dict[str, int]] = {}
        self.final_result: Dict[str, int] = {}

        self.reassigned_tasks: int = 0
        self.job_started_monotonic: Optional[float] = None
        self.metrics: Optional[JobMetrics] = None

    # ------------------------------------------------------------------
    # Worker registration & heartbeats
    # ------------------------------------------------------------------

    def register_worker(self, worker_id: str, host: str = "localhost") -> WorkerState:
        now = time.monotonic()
        existing = self.workers.get(worker_id)
        if existing:
            existing.host = host
            existing.status = WorkerStatus.ALIVE
            existing.last_heartbeat = now
            logger.info("Worker re-registered: %s (%s)", worker_id, host)
            return existing

        state = WorkerState(
            worker_id=worker_id,
            host=host,
            status=WorkerStatus.ALIVE,
            last_heartbeat=now,
        )
        self.workers[worker_id] = state
        logger.info("Worker registered: %s (%s)", worker_id, host)
        return state

    def record_heartbeat(self, worker_id: str) -> WorkerState:
        now = time.monotonic()
        state = self.workers.get(worker_id)
        if state is None:
            state = self.register_worker(worker_id)
        else:
            if state.status == WorkerStatus.DEAD:
                logger.info("Worker %s recovered and is ALIVE again", worker_id)
            state.status = WorkerStatus.ALIVE
            state.last_heartbeat = now
        return state

    def get_alive_workers(self) -> List[WorkerState]:
        return [w for w in self.workers.values() if w.status == WorkerStatus.ALIVE]

    # ------------------------------------------------------------------
    # Job lifecycle
    # ------------------------------------------------------------------

    def start_job(
        self,
        data_dir: str | Path,
        chunk_size_bytes: int = 512 * 1024,
        num_reducers: int = 6,
    ) -> str:
        if self.phase in {JobPhase.PARTITIONING, JobPhase.MAP, JobPhase.SHUFFLE, JobPhase.REDUCE}:
            raise RuntimeError(f"A job ({self.job_id}) is already running in phase {self.phase}")

        self.job_id = f"job-{uuid.uuid4().hex[:8]}"
        self.num_reducers = num_reducers
        self.map_tasks.clear()
        self.reduce_tasks.clear()
        self.map_results.clear()
        self.reduce_results.clear()
        self.final_result.clear()
        self.reassigned_tasks = 0
        for w in self.workers.values():
            w.completed_tasks = 0
            w.failed_tasks = 0

        self.job_started_monotonic = time.monotonic()
        self.metrics = JobMetrics(
            job_id=self.job_id,
            active_workers_at_start=len(self.get_alive_workers()),
            num_reducers=num_reducers,
        )

        # Phase 1: Partitioning
        self.phase = JobPhase.PARTITIONING
        self.metrics.start_phase("partition")
        partitions = partition_directory(data_dir, chunk_size_bytes=chunk_size_bytes)
        self.metrics.end_phase("partition")
        self.metrics.num_partitions = len(partitions)

        for part in partitions:
            task_id = f"map-{part.partition_id:04d}"
            self.map_tasks[task_id] = ManagedTask(
                task_id=task_id,
                task_type=TaskType.MAP,
                partition_id=part.partition_id,
                text=part.text,
                source_file=part.source_file,
            )

        # Phase 2: Map
        self.phase = JobPhase.MAP
        self.metrics.start_phase("map")
        logger.info(
            "Started %s with %d map partitions and %d alive workers",
            self.job_id,
            len(self.map_tasks),
            len(self.get_alive_workers()),
        )
        return self.job_id

    # ------------------------------------------------------------------
    # Task assignment & result submission
    # ------------------------------------------------------------------

    def assign_next_task(self, worker_id: str) -> Optional[TaskPayload]:
        worker = self.workers.get(worker_id)
        if worker is None:
            worker = self.register_worker(worker_id)
        else:
            worker.status = WorkerStatus.ALIVE
            worker.last_heartbeat = time.monotonic()

        task_pool: Optional[Dict[str, ManagedTask]] = None
        if self.phase == JobPhase.MAP:
            task_pool = self.map_tasks
        elif self.phase == JobPhase.REDUCE:
            task_pool = self.reduce_tasks
        else:
            return None

        for task in task_pool.values():
            if task.status == TaskStatus.PENDING:
                task.status = TaskStatus.IN_PROGRESS
                task.assigned_worker = worker_id
                task.started_at = time.monotonic()
                logger.info(
                    "Assigned %s (attempt %d) to %s",
                    task.task_id,
                    task.attempt,
                    worker_id,
                )
                return TaskPayload(
                    task_id=task.task_id,
                    task_type=task.task_type,
                    partition_id=task.partition_id,
                    attempt=task.attempt,
                    text=task.text,
                    source_file=task.source_file,
                    grouped_data=task.grouped_data,
                )

        return None

    def submit_result(self, req: TaskResultRequest) -> TaskResultResponse:
        task = self.map_tasks.get(req.task_id) or self.reduce_tasks.get(req.task_id)
        if task is None:
            return TaskResultResponse(accepted=False, message=f"Unknown task {req.task_id}")

        if task.status == TaskStatus.COMPLETED:
            logger.warning(
                "Ignored duplicate result for already completed task %s from %s",
                req.task_id,
                req.worker_id,
            )
            return TaskResultResponse(accepted=False, message="Task already completed")

        if task.status != TaskStatus.IN_PROGRESS:
            return TaskResultResponse(accepted=False, message="Task is not in progress")

        if task.assigned_worker != req.worker_id or task.attempt != req.attempt:
            logger.warning(
                "Rejected stale result for %s from %s (attempt %d); expected %s (attempt %d)",
                req.task_id,
                req.worker_id,
                req.attempt,
                task.assigned_worker,
                task.attempt,
            )
            return TaskResultResponse(
                accepted=False,
                message="Task was reassigned to another worker or attempt",
            )

        now = time.monotonic()
        wall_time = (now - task.started_at) if task.started_at else req.execution_time_s
        task.status = TaskStatus.COMPLETED

        worker = self.workers.get(req.worker_id)
        if worker:
            worker.completed_tasks += 1
            worker.last_heartbeat = now

        if self.metrics:
            self.metrics.record_task(
                task_id=task.task_id,
                task_type=task.task_type.value,
                worker_id=req.worker_id,
                attempt=req.attempt,
                worker_exec_time_s=req.execution_time_s,
                wall_time_s=wall_time,
            )

        if task.task_type == TaskType.MAP:
            self.map_results[task.task_id] = req.result
            logger.info(
                "Completed %s by %s (%d/%d map tasks)",
                task.task_id,
                req.worker_id,
                len(self.map_results),
                len(self.map_tasks),
            )
            if len(self.map_results) == len(self.map_tasks):
                self._run_shuffle_and_prepare_reduce()

        elif task.task_type == TaskType.REDUCE:
            self.reduce_results[task.task_id] = req.result
            logger.info(
                "Completed %s by %s (%d/%d reduce tasks)",
                task.task_id,
                req.worker_id,
                len(self.reduce_results),
                len(self.reduce_tasks),
            )
            if len(self.reduce_results) == len(self.reduce_tasks):
                self._finalize_job()

        return TaskResultResponse(accepted=True, message="Result accepted")

    def _run_shuffle_and_prepare_reduce(self) -> None:
        if self.metrics:
            self.metrics.end_phase("map")
            self.metrics.start_phase("shuffle")

        self.phase = JobPhase.SHUFFLE
        logger.info("All Map tasks completed. Starting SHUFFLE phase...")

        shuffled = shuffle_map_outputs(
            list(self.map_results.values()),
            num_reducers=self.num_reducers,
        )

        for bucket_id, grouped_words in sorted(shuffled.items()):
            task_id = f"reduce-{bucket_id:04d}"
            self.reduce_tasks[task_id] = ManagedTask(
                task_id=task_id,
                task_type=TaskType.REDUCE,
                partition_id=bucket_id,
                grouped_data=grouped_words,
            )

        if self.metrics:
            self.metrics.end_phase("shuffle")

        if not self.reduce_tasks:
            self._finalize_job()
            return

        self.phase = JobPhase.REDUCE
        if self.metrics:
            self.metrics.start_phase("reduce")
        logger.info("SHUFFLE complete. Created %d Reduce tasks.", len(self.reduce_tasks))

    def _finalize_job(self) -> None:
        if self.metrics:
            self.metrics.end_phase("reduce")

        self.final_result = merge_reduce_outputs(list(self.reduce_results.values()))
        self.phase = JobPhase.COMPLETED

        if self.metrics:
            self.metrics.finish(self.final_result)
            self.metrics.save(self.output_dir, self.final_result)
            logger.info(
                "Job %s COMPLETED in %.3fs (%d unique words, %d total occurrences, %d reassigned tasks)",
                self.job_id,
                self.metrics.total_duration_s or 0.0,
                self.metrics.total_unique_words,
                self.metrics.total_word_occurrences,
                self.reassigned_tasks,
            )

    # ------------------------------------------------------------------
    # Fault detection & task redistribution
    # ------------------------------------------------------------------

    def check_worker_timeouts(self, now: Optional[float] = None) -> List[str]:
        """Detect workers that missed heartbeats and reassign their in-progress tasks."""
        current = time.monotonic() if now is None else now
        newly_dead: List[str] = []

        for worker in self.workers.values():
            if worker.status == WorkerStatus.ALIVE:
                elapsed = current - worker.last_heartbeat
                if elapsed > self.heartbeat_timeout:
                    worker.status = WorkerStatus.DEAD
                    newly_dead.append(worker.worker_id)
                    reassigned = self._reassign_worker_tasks(worker)
                    logger.warning(
                        "FAULT DETECTED: Worker %s missed heartbeat (%.2fs > %.2fs). Reassigned tasks: %s",
                        worker.worker_id,
                        elapsed,
                        self.heartbeat_timeout,
                        reassigned,
                    )
                    if self.metrics:
                        self.metrics.record_fault(
                            worker_id=worker.worker_id,
                            reassigned_tasks=reassigned,
                        )

        return newly_dead

    def _reassign_worker_tasks(self, worker: WorkerState) -> List[str]:
        reassigned_ids: List[str] = []
        for pool in (self.map_tasks, self.reduce_tasks):
            for task in pool.values():
                if task.status == TaskStatus.IN_PROGRESS and task.assigned_worker == worker.worker_id:
                    task.status = TaskStatus.PENDING
                    task.assigned_worker = None
                    task.started_at = None
                    task.attempt += 1
                    self.reassigned_tasks += 1
                    worker.failed_tasks += 1
                    reassigned_ids.append(task.task_id)
        return reassigned_ids

    # ------------------------------------------------------------------
    # Status snapshot
    # ------------------------------------------------------------------

    def get_status(self) -> JobStatusResponse:
        now = time.monotonic()
        worker_infos = [
            WorkerInfo(
                worker_id=w.worker_id,
                host=w.host,
                status=w.status,
                last_heartbeat_ago_s=round(max(0.0, now - w.last_heartbeat), 2),
                completed_tasks=w.completed_tasks,
                failed_tasks=w.failed_tasks,
            )
            for w in sorted(self.workers.values(), key=lambda x: x.worker_id)
        ]

        elapsed: Optional[float] = None
        if self.metrics and self.metrics.total_duration_s is not None:
            elapsed = self.metrics.total_duration_s
        elif self.job_started_monotonic is not None:
            elapsed = round(now - self.job_started_monotonic, 3)

        return JobStatusResponse(
            job_id=self.job_id,
            phase=self.phase,
            workers=worker_infos,
            map_tasks_total=len(self.map_tasks),
            map_tasks_completed=len(self.map_results),
            reduce_tasks_total=len(self.reduce_tasks),
            reduce_tasks_completed=len(self.reduce_results),
            reassigned_tasks=self.reassigned_tasks,
            elapsed_time_s=elapsed,
            metrics=self.metrics.to_dict() if self.metrics else None,
        )
