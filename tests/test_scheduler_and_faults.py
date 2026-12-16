"""Unit tests for MapReduceScheduler, heartbeat timeouts, and task redistribution."""

from __future__ import annotations

import time
from pathlib import Path

from src.common.models import JobPhase, TaskResultRequest, WorkerStatus
from src.coordinator.scheduler import MapReduceScheduler
from src.worker.mapreduce import map_word_count, reduce_word_count


def _create_sample_corpus(data_dir: Path) -> dict[str, int]:
    texts = [
        "mapreduce distributed systems coordinator worker\n" * 10,
        "worker heartbeat fault tolerance redistribution\n" * 10,
        "shuffle reduce map partition systems worker\n" * 10,
    ]
    for idx, content in enumerate(texts, start=1):
        (data_dir / f"doc_{idx}.txt").write_text(content, encoding="utf-8")

    return map_word_count("".join(texts))


def test_scheduler_full_lifecycle(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    out_dir = tmp_path / "output"
    data_dir.mkdir()
    expected = _create_sample_corpus(data_dir)

    sched = MapReduceScheduler(heartbeat_timeout=3.0, output_dir=out_dir)
    sched.register_worker("worker-1")
    sched.register_worker("worker-2")
    sched.register_worker("worker-3")

    sched.start_job(data_dir=data_dir, chunk_size_bytes=200, num_reducers=3)
    assert sched.phase == JobPhase.MAP
    assert len(sched.map_tasks) >= 3

    # Execute all MAP tasks across workers
    workers = ["worker-1", "worker-2", "worker-3"]
    idx = 0
    while sched.phase == JobPhase.MAP:
        w = workers[idx % len(workers)]
        idx += 1
        task = sched.assign_next_task(w)
        assert task is not None
        res = map_word_count(task.text or "")
        ack = sched.submit_result(
            TaskResultRequest(
                worker_id=w,
                task_id=task.task_id,
                attempt=task.attempt,
                result=res,
                execution_time_s=0.01,
            )
        )
        assert ack.accepted is True

    assert sched.phase == JobPhase.REDUCE
    assert len(sched.reduce_tasks) > 0

    # Execute all REDUCE tasks
    while sched.phase == JobPhase.REDUCE:
        w = workers[idx % len(workers)]
        idx += 1
        task = sched.assign_next_task(w)
        assert task is not None
        res = reduce_word_count(task.grouped_data or {})
        ack = sched.submit_result(
            TaskResultRequest(
                worker_id=w,
                task_id=task.task_id,
                attempt=task.attempt,
                result=res,
                execution_time_s=0.01,
            )
        )
        assert ack.accepted is True

    assert sched.phase == JobPhase.COMPLETED
    assert sched.final_result == expected
    assert (out_dir / "metrics.json").exists()
    assert (out_dir / "result.json").exists()


def test_fault_detection_and_stale_result_rejection(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    out_dir = tmp_path / "output"
    data_dir.mkdir()
    expected = _create_sample_corpus(data_dir)

    sched = MapReduceScheduler(heartbeat_timeout=2.0, output_dir=out_dir)
    sched.register_worker("worker-1")
    sched.register_worker("worker-2")
    sched.start_job(data_dir=data_dir, chunk_size_bytes=500, num_reducers=2)

    # worker-2 gets a task, then stops sending heartbeats
    stolen_task = sched.assign_next_task("worker-2")
    assert stolen_task is not None

    # Simulate worker-2 heartbeat expiring while worker-1 stays alive
    now = time.monotonic()
    sched.workers["worker-1"].last_heartbeat = now
    sched.workers["worker-2"].last_heartbeat = now - 5.0

    dead = sched.check_worker_timeouts(now=now)
    assert dead == ["worker-2"]
    assert sched.workers["worker-2"].status == WorkerStatus.DEAD
    assert sched.reassigned_tasks == 1
    assert len(sched.metrics.fault_events) == 1

    # worker-1 picks up the reassigned task (now attempt=2)
    reassigned = sched.assign_next_task("worker-1")
    assert reassigned is not None
    assert reassigned.task_id == stolen_task.task_id
    assert reassigned.attempt == 2

    # Late/zombie result from worker-2 (attempt=1) must be rejected
    stale_ack = sched.submit_result(
        TaskResultRequest(
            worker_id="worker-2",
            task_id=stolen_task.task_id,
            attempt=1,
            result={"wrong": 999},
            execution_time_s=0.1,
        )
    )
    assert stale_ack.accepted is False

    # worker-1 completes the reassigned task and all remaining tasks
    ack = sched.submit_result(
        TaskResultRequest(
            worker_id="worker-1",
            task_id=reassigned.task_id,
            attempt=reassigned.attempt,
            result=map_word_count(reassigned.text or ""),
            execution_time_s=0.01,
        )
    )
    assert ack.accepted is True

    while sched.phase != JobPhase.COMPLETED:
        task = sched.assign_next_task("worker-1")
        assert task is not None
        if sched.phase == JobPhase.MAP:
            res = map_word_count(task.text or "")
        else:
            res = reduce_word_count(task.grouped_data or {})
        sched.submit_result(
            TaskResultRequest(
                worker_id="worker-1",
                task_id=task.task_id,
                attempt=task.attempt,
                result=res,
                execution_time_s=0.01,
            )
        )

    assert sched.final_result == expected
