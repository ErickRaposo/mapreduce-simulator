"""Environment-based configuration for Coordinator and Workers."""

from __future__ import annotations

import os


class Settings:
    COORDINATOR_HOST: str = os.getenv("COORDINATOR_HOST", "0.0.0.0")
    COORDINATOR_PORT: int = int(os.getenv("COORDINATOR_PORT", "8000"))
    COORDINATOR_URL: str = os.getenv("COORDINATOR_URL", "http://coordinator:8000")

    WORKER_ID: str = os.getenv("WORKER_ID", "worker-1")
    HEARTBEAT_INTERVAL: float = float(os.getenv("HEARTBEAT_INTERVAL", "1.0"))
    HEARTBEAT_TIMEOUT: float = float(os.getenv("HEARTBEAT_TIMEOUT", "3.5"))
    POLL_INTERVAL: float = float(os.getenv("POLL_INTERVAL", "0.25"))

    DATA_DIR: str = os.getenv("DATA_DIR", "/app/data")
    OUTPUT_DIR: str = os.getenv("OUTPUT_DIR", "/app/output")
    CHUNK_SIZE_BYTES: int = int(os.getenv("CHUNK_SIZE_BYTES", str(512 * 1024)))  # 512 KB
    NUM_REDUCERS: int = int(os.getenv("NUM_REDUCERS", "6"))

    # Optional artificial work delay (ms) per task for slow-motion demos
    SIMULATE_WORK_MS: int = int(os.getenv("SIMULATE_WORK_MS", "0"))


settings = Settings()
