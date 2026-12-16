"""Benchmark script: compares Word Count execution time with 1, 2, and 3 workers in Docker."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

from scripts.run_job import run_job

ROOT = Path(__file__).resolve().parent.parent


def docker_compose(args: list[str], extra_env: dict[str, str] | None = None) -> None:
    env = os.environ.copy()
    if extra_env:
        env.update(extra_env)
    cmd = ["docker", "compose", *args]
    print(f"$ {' '.join(cmd)}")
    subprocess.run(cmd, cwd=ROOT, env=env, check=True)


def run_benchmark(simulate_work_ms: int = 0) -> None:
    data_files = list((ROOT / "data").glob("*.txt"))
    if not data_files:
        print("No data files found in data/. Generating default corpus...")
        subprocess.run([sys.executable, str(ROOT / "scripts" / "generate_data.py")], cwd=ROOT, check=True)

    extra_env = {"SIMULATE_WORK_MS": str(simulate_work_ms)}
    results = []

    docker_compose(["build"], extra_env=extra_env)

    for num_workers in (1, 2, 3):
        services = ["coordinator"] + [f"worker-{i}" for i in range(1, num_workers + 1)]
        print(f"\n{'=' * 60}")
        print(f"BENCHMARK: Running with {num_workers} worker(s)")
        print(f"{'=' * 60}")

        docker_compose(["down", "--remove-orphans"], extra_env=extra_env)
        docker_compose(["up", "-d", *services], extra_env=extra_env)

        try:
            status = run_job("http://localhost:8000", expected_workers=num_workers)
            m = status["metrics"]
            results.append(
                {
                    "workers": num_workers,
                    "total_duration_s": m["total_duration_s"],
                    "phase_durations_s": m["phase_durations_s"],
                    "tasks_completed_by_worker": m["tasks_completed_by_worker"],
                    "total_unique_words": m["total_unique_words"],
                    "total_word_occurrences": m["total_word_occurrences"],
                }
            )
        finally:
            docker_compose(["down", "--remove-orphans"], extra_env=extra_env)

    base_time = results[0]["total_duration_s"]
    for row in results:
        row["speedup"] = round(base_time / row["total_duration_s"], 2) if row["total_duration_s"] else 0.0

    out_dir = ROOT / "output"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_file = out_dir / "benchmark_results.json"
    out_file.write_text(json.dumps(results, indent=2), encoding="utf-8")

    print("\n=== BENCHMARK RESULTS (Markdown) ===")
    print("| Workers | Total (s) | Map (s) | Shuffle (s) | Reduce (s) | Speedup |")
    print("|--------:|----------:|--------:|------------:|-----------:|--------:|")
    for row in results:
        p = row["phase_durations_s"]
        print(
            f"| {row['workers']} | {row['total_duration_s']:.3f} | "
            f"{p.get('map', 0):.3f} | {p.get('shuffle', 0):.3f} | "
            f"{p.get('reduce', 0):.3f} | {row['speedup']:.2f}x |"
        )
    print(f"\nSaved benchmark report to {out_file}")


if __name__ == "__main__":
    sim_ms = int(os.getenv("SIMULATE_WORK_MS", "0"))
    run_benchmark(simulate_work_ms=sim_ms)
