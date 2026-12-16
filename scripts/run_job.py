"""Trigger a MapReduce Word Count job on the Coordinator and display progress + summary."""

from __future__ import annotations

import argparse
import sys
import time

import httpx


def wait_for_workers(client: httpx.Client, url: str, expected_workers: int, timeout_s: float = 30.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            resp = client.get(f"{url}/status", timeout=5.0)
            resp.raise_for_status()
            data = resp.json()
            alive = [w for w in data.get("workers", []) if w["status"] == "ALIVE"]
            if len(alive) >= expected_workers:
                print(f"Coordinator ready with {len(alive)} alive worker(s): {[w['worker_id'] for w in alive]}")
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise TimeoutError(f"Timed out waiting for {expected_workers} worker(s) at {url}")


def run_job(url: str, expected_workers: int = 1, chunk_size: int | None = None, num_reducers: int | None = None) -> dict:
    url = url.rstrip("/")
    with httpx.Client() as client:
        wait_for_workers(client, url, expected_workers)

        payload = {}
        if chunk_size:
            payload["chunk_size_bytes"] = chunk_size
        if num_reducers:
            payload["num_reducers"] = num_reducers

        start_resp = client.post(f"{url}/jobs/start", json=payload, timeout=30.0)
        start_resp.raise_for_status()
        job_info = start_resp.json()
        print(
            f"Started {job_info['job_id']} | Map tasks: {job_info['map_tasks']} | "
            f"Reducers: {job_info['num_reducers']} | Alive workers: {job_info['alive_workers']}"
        )

        while True:
            status = client.get(f"{url}/status", timeout=10.0).json()
            phase = status["phase"]
            print(
                f"  [{phase}] Map: {status['map_tasks_completed']}/{status['map_tasks_total']} | "
                f"Reduce: {status['reduce_tasks_completed']}/{status['reduce_tasks_total']} | "
                f"Reassigned: {status['reassigned_tasks']} | "
                f"Elapsed: {status['elapsed_time_s']}s"
            )
            if phase == "COMPLETED":
                break
            if phase == "FAILED":
                sys.exit("Job failed!")
            time.sleep(0.5)

        result = client.get(f"{url}/result", params={"top": 15}, timeout=10.0).json()
        print("\n=== JOB SUMMARY ===")
        metrics = status["metrics"]
        print(f"Total duration:    {metrics['total_duration_s']}s")
        print(f"Phase durations:   {metrics['phase_durations_s']}")
        print(f"Tasks per worker:  {metrics['tasks_completed_by_worker']}")
        print(f"Fault events:      {metrics['fault_events_count']}")
        print(f"Unique words:      {result['total_unique_words']}")
        print(f"Total occurrences: {result['total_word_occurrences']}")
        print("Top 10 words:")
        for word, count in list(result["top_words"].items())[:10]:
            print(f"  {word:<20} {count}")

        return status


def main() -> None:
    parser = argparse.ArgumentParser(description="Run a MapReduce Word Count job.")
    parser.add_argument("--url", default="http://localhost:8000")
    parser.add_argument("--expected-workers", type=int, default=3)
    parser.add_argument("--chunk-size", type=int, default=None)
    parser.add_argument("--num-reducers", type=int, default=None)
    args = parser.parse_args()
    run_job(args.url, args.expected_workers, args.chunk_size, args.num_reducers)


if __name__ == "__main__":
    main()
