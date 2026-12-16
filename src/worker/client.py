"""Distributed MapReduce Worker client (registration, heartbeats, task execution)."""

from __future__ import annotations

import asyncio
import logging
import socket
import time

import httpx

from src.common.config import settings
from src.common.models import TaskPayload, TaskType
from src.worker.mapreduce import map_word_count, reduce_word_count

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("mapreduce.worker")


def execute_task_sync(task: TaskPayload, simulate_work_ms: int = 0) -> tuple[dict[str, int], float]:
    """Execute a Map or Reduce task synchronously and measure execution time."""
    start = time.monotonic()

    if task.task_type == TaskType.MAP:
        result = map_word_count(task.text or "")
    elif task.task_type == TaskType.REDUCE:
        result = reduce_word_count(task.grouped_data or {})
    else:
        raise ValueError(f"Unsupported task type: {task.task_type}")

    if simulate_work_ms > 0:
        time.sleep(simulate_work_ms / 1000.0)

    elapsed = time.monotonic() - start
    return result, elapsed


class WorkerNode:
    """Async worker that registers with the Coordinator, sends heartbeats, and executes tasks."""

    def __init__(
        self,
        worker_id: str | None = None,
        coordinator_url: str | None = None,
        heartbeat_interval: float | None = None,
        poll_interval: float | None = None,
        simulate_work_ms: int | None = None,
    ) -> None:
        self.worker_id = worker_id or settings.WORKER_ID
        self.coordinator_url = (coordinator_url or settings.COORDINATOR_URL).rstrip("/")
        self.heartbeat_interval = heartbeat_interval or settings.HEARTBEAT_INTERVAL
        self.poll_interval = poll_interval or settings.POLL_INTERVAL
        self.simulate_work_ms = (
            settings.SIMULATE_WORK_MS if simulate_work_ms is None else simulate_work_ms
        )
        self.host = socket.gethostname()
        self._stop_event = asyncio.Event()

    async def register(self, client: httpx.AsyncClient) -> None:
        """Register with Coordinator, retrying until it becomes reachable."""
        while not self._stop_event.is_set():
            try:
                resp = await client.post(
                    f"{self.coordinator_url}/register",
                    json={"worker_id": self.worker_id, "host": self.host},
                    timeout=5.0,
                )
                resp.raise_for_status()
                logger.info(
                    "Worker %s registered with coordinator at %s",
                    self.worker_id,
                    self.coordinator_url,
                )
                return
            except Exception as exc:
                logger.warning(
                    "Worker %s waiting for coordinator (%s): %s",
                    self.worker_id,
                    self.coordinator_url,
                    exc,
                )
                await asyncio.sleep(1.0)

    async def heartbeat_loop(self, client: httpx.AsyncClient) -> None:
        """Send periodic heartbeats so Coordinator knows this worker is alive."""
        while not self._stop_event.is_set():
            try:
                await client.post(
                    f"{self.coordinator_url}/heartbeat",
                    json={"worker_id": self.worker_id},
                    timeout=3.0,
                )
            except Exception as exc:
                logger.warning("Heartbeat failed for %s: %s", self.worker_id, exc)
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=self.heartbeat_interval)
            except asyncio.TimeoutError:
                pass

    async def task_loop(self, client: httpx.AsyncClient) -> None:
        """Poll Coordinator for pending tasks, execute them, and submit results."""
        while not self._stop_event.is_set():
            try:
                resp = await client.get(
                    f"{self.coordinator_url}/tasks/next",
                    params={"worker_id": self.worker_id},
                    timeout=10.0,
                )
                resp.raise_for_status()
                payload = resp.json()
                task_data = payload.get("task")

                if not task_data:
                    await asyncio.sleep(self.poll_interval)
                    continue

                task = TaskPayload.model_validate(task_data)
                logger.info(
                    "Worker %s executing %s (%s, attempt %d)",
                    self.worker_id,
                    task.task_id,
                    task.task_type.value,
                    task.attempt,
                )

                # Run CPU-bound Map/Reduce in a worker thread so heartbeats stay responsive
                result, elapsed = await asyncio.to_thread(
                    execute_task_sync,
                    task,
                    self.simulate_work_ms,
                )

                submit_resp = await client.post(
                    f"{self.coordinator_url}/tasks/result",
                    json={
                        "worker_id": self.worker_id,
                        "task_id": task.task_id,
                        "attempt": task.attempt,
                        "result": result,
                        "execution_time_s": round(elapsed, 4),
                    },
                    timeout=30.0,
                )
                submit_resp.raise_for_status()
                submit_data = submit_resp.json()
                logger.info(
                    "Worker %s finished %s in %.3fs (accepted=%s)",
                    self.worker_id,
                    task.task_id,
                    elapsed,
                    submit_data.get("accepted"),
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("Worker %s task loop error: %s", self.worker_id, exc)
                await asyncio.sleep(1.0)

    async def run(self) -> None:
        async with httpx.AsyncClient() as client:
            await self.register(client)
            hb_task = asyncio.create_task(self.heartbeat_loop(client))
            try:
                await self.task_loop(client)
            finally:
                self._stop_event.set()
                hb_task.cancel()
                try:
                    await hb_task
                except asyncio.CancelledError:
                    pass

    def stop(self) -> None:
        self._stop_event.set()


def main() -> None:
    worker = WorkerNode()
    try:
        asyncio.run(worker.run())
    except KeyboardInterrupt:
        logger.info("Worker %s stopped by user", worker.worker_id)


if __name__ == "__main__":
    main()
