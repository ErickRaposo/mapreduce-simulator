"""Shared Pydantic models for Coordinator <-> Worker communication."""

from __future__ import annotations

from enum import Enum
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field


class JobPhase(str, Enum):
    IDLE = "IDLE"
    PARTITIONING = "PARTITIONING"
    MAP = "MAP"
    SHUFFLE = "SHUFFLE"
    REDUCE = "REDUCE"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


class TaskType(str, Enum):
    MAP = "MAP"
    REDUCE = "REDUCE"


class TaskStatus(str, Enum):
    PENDING = "PENDING"
    IN_PROGRESS = "IN_PROGRESS"
    COMPLETED = "COMPLETED"


class WorkerStatus(str, Enum):
    ALIVE = "ALIVE"
    DEAD = "DEAD"


class WorkerRegisterRequest(BaseModel):
    worker_id: str
    host: str = "localhost"


class WorkerRegisterResponse(BaseModel):
    worker_id: str
    status: str
    heartbeat_interval: float


class HeartbeatRequest(BaseModel):
    worker_id: str


class HeartbeatResponse(BaseModel):
    worker_id: str
    status: str
    server_time: float


class TaskPayload(BaseModel):
    task_id: str
    task_type: TaskType
    partition_id: int
    attempt: int = 1
    # For MAP tasks: text content of the partition
    text: Optional[str] = None
    source_file: Optional[str] = None
    # For REDUCE tasks: grouped word -> list of partial counts
    grouped_data: Optional[Dict[str, List[int]]] = None


class TaskAssignmentResponse(BaseModel):
    task: Optional[TaskPayload] = None
    phase: JobPhase
    message: str = ""


class TaskResultRequest(BaseModel):
    worker_id: str
    task_id: str
    attempt: int
    # MAP result: dict[word, partial_count]; REDUCE result: dict[word, total_count]
    result: Dict[str, int]
    execution_time_s: float


class TaskResultResponse(BaseModel):
    accepted: bool
    message: str


class StartJobRequest(BaseModel):
    data_dir: Optional[str] = None
    chunk_size_bytes: Optional[int] = None
    num_reducers: Optional[int] = None


class WorkerInfo(BaseModel):
    worker_id: str
    host: str
    status: WorkerStatus
    last_heartbeat_ago_s: float
    completed_tasks: int = 0
    failed_tasks: int = 0


class JobStatusResponse(BaseModel):
    job_id: Optional[str]
    phase: JobPhase
    workers: List[WorkerInfo] = Field(default_factory=list)
    map_tasks_total: int = 0
    map_tasks_completed: int = 0
    reduce_tasks_total: int = 0
    reduce_tasks_completed: int = 0
    reassigned_tasks: int = 0
    elapsed_time_s: Optional[float] = None
    metrics: Optional[Dict[str, Any]] = None
