"""Unit tests for partitioning, Map, Shuffle, and Reduce functions."""

from __future__ import annotations

from pathlib import Path

import pytest

from src.pipeline.partitioner import partition_directory, partition_file
from src.pipeline.shuffler import hash_partition, merge_reduce_outputs, shuffle_map_outputs
from src.worker.mapreduce import map_word_count, reduce_word_count


def test_map_word_count_handles_punctuation_and_accents() -> None:
    text = "Sistemas Distribuídos! Sistemas, distribuição: ação e ação (123)."
    counts = map_word_count(text)
    assert counts == {
        "sistemas": 2,
        "distribuídos": 1,
        "distribuição": 1,
        "ação": 2,
        "e": 1,
    }


def test_partition_file_respects_line_boundaries(tmp_path: Path) -> None:
    sample = tmp_path / "sample.txt"
    lines = [f"linha numero {i} com varias palavras\n" for i in range(20)]
    sample.write_text("".join(lines), encoding="utf-8")

    partitions = partition_file(sample, chunk_size_bytes=120)
    assert len(partitions) > 1
    # Reconstructed text must match original exactly (no lost or split words)
    reconstructed = "".join(p.text for p in partitions)
    assert reconstructed == "".join(lines)


def test_partition_directory_multiple_files(tmp_path: Path) -> None:
    (tmp_path / "a.txt").write_text("alpha beta\ngamma\n", encoding="utf-8")
    (tmp_path / "b.txt").write_text("delta alpha\n", encoding="utf-8")
    (tmp_path / "ignore.md").write_text("should not be read", encoding="utf-8")

    partitions = partition_directory(tmp_path, chunk_size_bytes=1024)
    assert len(partitions) == 2
    assert {p.source_file for p in partitions} == {"a.txt", "b.txt"}


def test_partition_directory_errors_on_empty_dir(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="No .txt files"):
        partition_directory(tmp_path)


def test_shuffle_and_reduce_end_to_end() -> None:
    map_outputs = [
        {"sistemas": 3, "rede": 1, "mapa": 2},
        {"sistemas": 2, "reduce": 4, "rede": 5},
        {"mapa": 1, "falha": 2},
    ]
    buckets = shuffle_map_outputs(map_outputs, num_reducers=3)

    # Every word must appear in exactly one reducer bucket
    seen_words: set[str] = set()
    reduce_outputs = []
    for bucket_id, grouped in buckets.items():
        for word in grouped:
            assert hash_partition(word, 3) == bucket_id
            assert word not in seen_words
            seen_words.add(word)
        reduce_outputs.append(reduce_word_count(grouped))

    final = merge_reduce_outputs(reduce_outputs)
    assert final == {
        "rede": 6,
        "sistemas": 5,
        "reduce": 4,
        "mapa": 3,
        "falha": 2,
    }
