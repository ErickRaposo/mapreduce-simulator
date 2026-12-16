"""Core Map and Reduce functions for distributed Word Count."""

from __future__ import annotations

import re
from collections import Counter
from typing import Dict, List

# Matches Unicode alphabetic words (supports Portuguese accents such as ação, distribuído)
WORD_PATTERN = re.compile(r"[^\W\d_]+", flags=re.UNICODE)


def map_word_count(text: str) -> Dict[str, int]:
    """Tokenize text into lowercase words and return partial word counts."""
    if not text:
        return {}
    tokens = WORD_PATTERN.findall(text.lower())
    return dict(Counter(tokens))


def reduce_word_count(grouped_data: Dict[str, List[int]]) -> Dict[str, int]:
    """Aggregate partial word counts for each key in a Reduce partition."""
    return {word: sum(counts) for word, counts in grouped_data.items()}
