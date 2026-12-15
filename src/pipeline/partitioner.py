"""Input file partitioning respecting line/word boundaries."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import List


@dataclass
class DataPartition:
    partition_id: int
    source_file: str
    text: str
    size_bytes: int


def partition_directory(data_dir: str | Path, chunk_size_bytes: int = 512 * 1024) -> List[DataPartition]:
    """Read all .txt files in data_dir and split them into line-aligned chunks."""
    if chunk_size_bytes <= 0:
        raise ValueError("chunk_size_bytes must be positive")

    root = Path(data_dir)
    if not root.exists() or not root.is_dir():
        raise FileNotFoundError(f"Data directory not found: {root}")

    txt_files = sorted(p for p in root.glob("*.txt") if p.is_file())
    if not txt_files:
        raise ValueError(f"No .txt files found in {root}")

    partitions: List[DataPartition] = []
    partition_id = 0

    for file_path in txt_files:
        file_partitions = partition_file(file_path, chunk_size_bytes, start_id=partition_id)
        partitions.extend(file_partitions)
        partition_id += len(file_partitions)

    return partitions


def partition_file(
    file_path: str | Path,
    chunk_size_bytes: int = 512 * 1024,
    start_id: int = 0,
) -> List[DataPartition]:
    """Split a single text file into chunks without breaking lines/words."""
    path = Path(file_path)
    partitions: List[DataPartition] = []
    current_lines: List[str] = []
    current_bytes = 0
    pid = start_id

    with path.open("r", encoding="utf-8", errors="replace") as fh:
        for line in fh:
            line_bytes = len(line.encode("utf-8"))
            if current_lines and (current_bytes + line_bytes) > chunk_size_bytes:
                text = "".join(current_lines)
                partitions.append(
                    DataPartition(
                        partition_id=pid,
                        source_file=path.name,
                        text=text,
                        size_bytes=current_bytes,
                    )
                )
                pid += 1
                current_lines = []
                current_bytes = 0

            current_lines.append(line)
            current_bytes += line_bytes

    if current_lines:
        text = "".join(current_lines)
        if text.strip():
            partitions.append(
                DataPartition(
                    partition_id=pid,
                    source_file=path.name,
                    text=text,
                    size_bytes=current_bytes,
                )
            )

    return partitions
