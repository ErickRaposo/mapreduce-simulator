"""Shuffle engine: groups intermediate Map outputs by key into Reduce partitions."""

from __future__ import annotations

import zlib
from collections import defaultdict
from typing import Dict, List


def hash_partition(key: str, num_reducers: int) -> int:
    """Deterministic hash partitioning across processes (uses CRC32)."""
    return zlib.crc32(key.encode("utf-8")) % num_reducers


def shuffle_map_outputs(
    map_outputs: List[Dict[str, int]],
    num_reducers: int,
) -> Dict[int, Dict[str, List[int]]]:
    """
    Group all intermediate (word -> count) dicts from Map tasks by key
    and assign each key to a Reduce partition [0 .. num_reducers - 1].
    Returns only non-empty reduce partitions.
    """
    if num_reducers <= 0:
        raise ValueError("num_reducers must be positive")

    buckets: Dict[int, Dict[str, List[int]]] = {
        i: defaultdict(list) for i in range(num_reducers)
    }

    for partial_counts in map_outputs:
        for word, count in partial_counts.items():
            bucket_id = hash_partition(word, num_reducers)
            buckets[bucket_id][word].append(count)

    return {
        bucket_id: dict(grouped)
        for bucket_id, grouped in buckets.items()
        if grouped
    }


def merge_reduce_outputs(reduce_outputs: List[Dict[str, int]]) -> Dict[str, int]:
    """Merge disjoint Reduce outputs into a single dict sorted by descending frequency."""
    merged: Dict[str, int] = {}
    for output in reduce_outputs:
        for word, count in output.items():
            merged[word] = merged.get(word, 0) + count

    return dict(sorted(merged.items(), key=lambda item: (-item[1], item[0])))
