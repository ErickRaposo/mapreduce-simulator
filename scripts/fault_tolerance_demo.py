"""Fault-tolerance demo: kills worker-2 mid-execution and verifies task redistribution."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

import httpx

from scripts.run_job import wait_for_workers

ROOT = Path(__file__).resolve().parent.parent


def docker_compose(args: list[str], extra_env: dict[str, str] | None = None) -> None:
    env = os.environ.copy()
    if extra_env:
        env.update(extra_env)
    cmd = ["docker", "compose", *args]
    print(f"$ {' '.join(cmd)}")
    subprocess.run(cmd, cwd=ROOT, env=env, check=True)


def run_demo() -> None:
    data_files = list((ROOT / "data").glob("*.txt"))
    if not data_files:
        subprocess.run([sys.executable, str(ROOT / "scripts" / "generate_data.py")], cwd=ROOT, check=True)

    # Add a small per-task delay so worker-2 is guaranteed to be mid-task when killed
    extra_env = {
        "SIMULATE_WORK_MS": "400",
        "HEARTBEAT_INTERVAL": "1.0",
        "HEARTBEAT_TIMEOUT": "3.0",
    }

    docker_compose(["down", "--remove-orphans"], extra_env=extra_env)
    docker_compose(["up", "-d", "--build"], extra_env=extra_env)

    url = "http://localhost:8000"
    killed = False

    try:
        with httpx.Client() as client:
            wait_for_workers(client, url, expected_workers=3)

            start_resp = client.post(f"{url}/jobs/start", json={}, timeout=30.0)
            start_resp.raise_for_status()
            job_info = start_resp.json()
            print(f"\nStarted {job_info['job_id']} with {job_info['map_tasks']} map tasks.")

            while True:
                status = client.get(f"{url}/status", timeout=10.0).json()
                phase = status["phase"]
                alive_ids = [w["worker_id"] for w in status["workers"] if w["status"] == "ALIVE"]
                dead_ids = [w["worker_id"] for w in status["workers"] if w["status"] == "DEAD"]
                print(
                    f"  [{phase}] Map {status['map_tasks_completed']}/{status['map_tasks_total']} | "
                    f"Reduce {status['reduce_tasks_completed']}/{status['reduce_tasks_total']} | "
                    f"Alive={alive_ids} Dead={dead_ids} | Reassigned={status['reassigned_tasks']}"
                )

                # Kill worker-2 early in the MAP phase
                if not killed and phase == "MAP" and status["map_tasks_completed"] >= 1:
                    print("\n>>> INJECTING FAULT: Killing worker-2 mid-execution! <<<\n")
                    docker_compose(["kill", "worker-2"], extra_env=extra_env)
                    killed = True

                if phase == "COMPLETED":
                    break
                time.sleep(0.5)

            metrics = status["metrics"]
            out_file = ROOT / "output" / "fault_tolerance_report.json"
            out_file.parent.mkdir(parents=True, exist_ok=True)
            out_file.write_text(json.dumps(metrics, indent=2), encoding="utf-8")

            print("\n=== FAULT TOLERANCE SUMMARY ===")
            print(f"Job completed in:  {metrics['total_duration_s']}s")
            print(f"Fault events:      {metrics['fault_events']}")
            print(f"Tasks per worker:  {metrics['tasks_completed_by_worker']}")
            print(f"Total occurrences: {metrics['total_word_occurrences']}")
            print(f"Report saved to:   {out_file}")
    finally:
        docker_compose(["down", "--remove-orphans"], extra_env=extra_env)


if __name__ == "__main__":
    run_demo()
