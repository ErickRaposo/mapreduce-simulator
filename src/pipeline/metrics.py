"""Execution metrics and structured reporting for MapReduce jobs."""

from __future__ import annotations

import json
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional


@dataclass
class TaskMetric:
    task_id: str
    task_type: str
    worker_id: str
    attempt: int
    worker_exec_time_s: float
    wall_time_s: float
    completed_at: float


@dataclass
class FaultEvent:
    timestamp: float
    worker_id: str
    reassigned_tasks: List[str]
    reason: str = "heartbeat_timeout"


@dataclass
class JobMetrics:
    job_id: str
    started_at: float = field(default_factory=time.time)
    finished_at: Optional[float] = None
    total_duration_s: Optional[float] = None
    phase_durations_s: Dict[str, float] = field(default_factory=dict)
    _phase_starts: Dict[str, float] = field(default_factory=dict, repr=False)
    active_workers_at_start: int = 0
    num_partitions: int = 0
    num_reducers: int = 0
    total_unique_words: int = 0
    total_word_occurrences: int = 0
    task_metrics: List[TaskMetric] = field(default_factory=list)
    fault_events: List[FaultEvent] = field(default_factory=list)

    def start_phase(self, phase_name: str) -> None:
        self._phase_starts[phase_name] = time.monotonic()

    def end_phase(self, phase_name: str) -> float:
        start = self._phase_starts.pop(phase_name, None)
        if start is None:
            return 0.0
        duration = round(time.monotonic() - start, 4)
        self.phase_durations_s[phase_name] = duration
        return duration

    def record_task(
        self,
        task_id: str,
        task_type: str,
        worker_id: str,
        attempt: int,
        worker_exec_time_s: float,
        wall_time_s: float,
    ) -> None:
        self.task_metrics.append(
            TaskMetric(
                task_id=task_id,
                task_type=task_type,
                worker_id=worker_id,
                attempt=attempt,
                worker_exec_time_s=round(worker_exec_time_s, 4),
                wall_time_s=round(wall_time_s, 4),
                completed_at=round(time.time(), 3),
            )
        )

    def record_fault(self, worker_id: str, reassigned_tasks: List[str], reason: str = "heartbeat_timeout") -> None:
        self.fault_events.append(
            FaultEvent(
                timestamp=round(time.time(), 3),
                worker_id=worker_id,
                reassigned_tasks=list(reassigned_tasks),
                reason=reason,
            )
        )

    def finish(self, final_counts: Dict[str, int]) -> None:
        self.finished_at = time.time()
        self.total_duration_s = round(self.finished_at - self.started_at, 4)
        self.total_unique_words = len(final_counts)
        self.total_word_occurrences = sum(final_counts.values())

    def to_dict(self) -> Dict[str, Any]:
        tasks_by_worker: Dict[str, int] = {}
        for tm in self.task_metrics:
            tasks_by_worker[tm.worker_id] = tasks_by_worker.get(tm.worker_id, 0) + 1

        return {
            "job_id": self.job_id,
            "started_at": round(self.started_at, 3),
            "finished_at": round(self.finished_at, 3) if self.finished_at else None,
            "total_duration_s": self.total_duration_s,
            "active_workers_at_start": self.active_workers_at_start,
            "num_partitions": self.num_partitions,
            "num_reducers": self.num_reducers,
            "total_unique_words": self.total_unique_words,
            "total_word_occurrences": self.total_word_occurrences,
            "phase_durations_s": self.phase_durations_s,
            "tasks_completed_by_worker": tasks_by_worker,
            "fault_events_count": len(self.fault_events),
            "fault_events": [asdict(fe) for fe in self.fault_events],
            "task_metrics": [asdict(tm) for tm in self.task_metrics],
        }

    def save(self, output_dir: str | Path, final_counts: Dict[str, int]) -> None:
        out = Path(output_dir)
        out.mkdir(parents=True, exist_ok=True)

        metrics_path = out / "metrics.json"
        metrics_path.write_text(
            json.dumps(self.to_dict(), indent=2, ensure_ascii=False),
            encoding="utf-8",
        )

        result_path = out / "result.json"
        top_50 = dict(list(final_counts.items())[:50])
        summary = {
            "job_id": self.job_id,
            "total_unique_words": self.total_unique_words,
            "total_word_occurrences": self.total_word_occurrences,
            "top_50_words": top_50,
            "all_counts": final_counts,
        }
        result_path.write_text(
            json.dumps(summary, indent=2, ensure_ascii=False),
            encoding="utf-8",
        )
