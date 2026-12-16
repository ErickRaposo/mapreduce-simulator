"""End-to-end API integration test for Coordinator REST endpoints."""

from __future__ import annotations

import time
from pathlib import Path

from fastapi.testclient import TestClient

from src.coordinator.app import create_app
from src.coordinator.scheduler import MapReduceScheduler
from src.worker.mapreduce import map_word_count, reduce_word_count


def test_end_to_end_http_api_with_simulated_worker_failure(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    out_dir = tmp_path / "output"
    data_dir.mkdir()

    doc1 = "ufu facom sistemas distribuidos mapreduce\n" * 8
    doc2 = "coordenador worker shuffle reduce falha recuperacao\n" * 8
    (data_dir / "doc1.txt").write_text(doc1, encoding="utf-8")
    (data_dir / "doc2.txt").write_text(doc2, encoding="utf-8")
    expected = map_word_count(doc1 + doc2)

    sched = MapReduceScheduler(heartbeat_timeout=1.5, output_dir=out_dir)
    app = create_app(scheduler=sched)

    with TestClient(app) as client:
        assert client.get("/health").status_code == 200

        for wid in ("worker-1", "worker-2", "worker-3"):
            r = client.post("/register", json={"worker_id": wid, "host": wid})
            assert r.status_code == 200

        start = client.post(
            "/jobs/start",
            json={"data_dir": str(data_dir), "chunk_size_bytes": 250, "num_reducers": 3},
        )
        assert start.status_code == 200
        assert start.json()["map_tasks"] >= 2

        # worker-2 pulls a task and "crashes" without submitting
        failed_task = client.get("/tasks/next", params={"worker_id": "worker-2"}).json()["task"]
        assert failed_task is not None

        # Force timeout on worker-2
        sched.workers["worker-2"].last_heartbeat = time.monotonic() - 5.0
        sched.check_worker_timeouts()

        # worker-1 and worker-3 finish all remaining MAP and REDUCE tasks via HTTP
        active_workers = ["worker-1", "worker-3"]
        turn = 0
        while True:
            status = client.get("/status").json()
            if status["phase"] == "COMPLETED":
                break
            wid = active_workers[turn % 2]
            turn += 1
            client.post("/heartbeat", json={"worker_id": wid})
            assignment = client.get("/tasks/next", params={"worker_id": wid}).json()
            task = assignment["task"]
            if not task:
                continue
            if task["task_type"] == "MAP":
                res = map_word_count(task["text"])
            else:
                res = reduce_word_count(task["grouped_data"])
            submit = client.post(
                "/tasks/result",
                json={
                    "worker_id": wid,
                    "task_id": task["task_id"],
                    "attempt": task["attempt"],
                    "result": res,
                    "execution_time_s": 0.005,
                },
            )
            assert submit.status_code == 200
            assert submit.json()["accepted"] is True

        final_status = client.get("/status").json()
        assert final_status["reassigned_tasks"] == 1
        assert final_status["metrics"]["fault_events_count"] == 1

        result_resp = client.get("/result", params={"full": True}).json()
        assert result_resp["all_counts"] == expected
