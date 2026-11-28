"""Bounded local-only regression, not a benchmark or universal calibration.

Use an existing snapshot directory and exact model/config version. This module
does not run under pytest, download weights, or read Host conversations.
"""
import argparse
import json
import os
from pathlib import Path
import tempfile
import time

os.environ["HF_HUB_OFFLINE"] = "1"
os.environ["TRANSFORMERS_OFFLINE"] = "1"

from eidema import AccessScope, MemoryScope, MemoryStore, LocalE5Embedder
import numpy as np


MEMORIES = (
    "週末は日本語の面接の練習をしたいです。",
    "私は毎朝コーヒーを飲みます。",
    "I prefer concise answers with a short example.",
    "My Python project uses PostgreSQL for persistent storage.",
    "I am allergic to peanuts.",
    "I take a train to work on weekdays.",
)
# label, current query, intended memory index (None means unrelated).
CASES = (
    ("cnjp", "周末我想练习日语面试", 0),
    ("interview_paraphrase", "Can we rehearse questions for my Japanese job interview this weekend?", 0),
    ("coffee_indirect", "What do I usually drink each morning?", 1),
    ("style", "How should you format your explanation for me?", 2),
    ("database", "Which database do I use in my Python project?", 3),
    ("allergy_indirect", "Which foods should I avoid because of my allergy?", 4),
    ("commute_indirect", "How do I commute to my workplace?", 5),
    ("allergy_cn_direct", "你记得我对什么过敏吗", 4),
    ("allergy_en_direct", "What am I allergic to?", 4),
    ("coffee_direct", "What do I drink in the morning?", 1),
    ("commute_direct", "What is my usual way of getting to work?", 5),
    ("unrelated_math", "What is the derivative of x squared?", None),
    ("unrelated_code", "Explain how a binary search tree balances itself.", None),
    ("unrelated_weather", "What causes rainbows to form?", None),
    ("unrelated_cn", "火星的大气主要由什么组成？", None),
    ("unrelated_common", "Please help me understand this error message.", None),
    ("unrelated_hi", "Hello, how are you?", None),
    ("unrelated_overlap", "Write a PostgreSQL query to count rows in a table.", None),
)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("model_path")
    parser.add_argument("--version", required=True)
    parser.add_argument("--admission-threshold", type=float, default=.84)
    args = parser.parse_args()
    started = time.monotonic()
    embedder = LocalE5Embedder(args.model_path, version=args.version)
    vectors = np.asarray(embedder.embed_passages(MEMORIES))
    measurements = []
    for label, query, expected in CASES:
        scores = vectors @ np.asarray(embedder.embed_query(query))
        order = np.argsort(scores)[::-1]
        admitted = [int(i) for i in order if scores[i] >= args.admission_threshold]
        measurements.append({"case": label, "expected": expected,
                             "top_two": [[int(i), round(float(scores[i]), 6)] for i in order[:2]],
                             "expected_score": None if expected is None else round(float(scores[expected]), 6),
                             "admitted": admitted})
    with tempfile.TemporaryDirectory(prefix=".e5-smoke-", dir=Path.cwd()) as tmp:
        with MemoryStore(Path(tmp) / "synthetic.sqlite", scan_timeout_ms=None) as store:
            access = AccessScope("synthetic-user", "synthetic-character")
            scope = MemoryScope("character", access.user_id, access.character_id)
            identities = [store.remember(access, scope, operation_id="synthetic-save", item_id=str(n),
                                         text=text, now_ms=1).memory_id for n, text in enumerate(MEMORIES)]
            lexical = store.recall(access, CASES[0][1], now_ms=2)
            store.configure_embedder(embedder)
            indexed = store.run_index_batch()
            result = store.recall(access, CASES[0][1], now_ms=2)
            assert indexed.indexed == len(MEMORIES)
            assert not lexical.candidates
            assert result.candidates[0].memory_id == identities[0]
            assert result.candidates[0].semantic_score >= args.admission_threshold
            assert not result.candidates[0].lexical_match
            # Rank-only search can return unrelated candidates. Automatic
            # admission is a separate Host policy on actual relevance evidence.
            nohit = store.recall(access, "What causes rainbows to form?", now_ms=3)
            assert nohit.candidates
            assert not [c for c in nohit.candidates if c.semantic_score is not None
                        and c.semantic_score >= args.admission_threshold]

    bounded_inputs = []
    for label, query in (("code", "path/to/module.py::function(arg=value); " * 300),
                         ("multilingual", "这是多语言查询。日本語の長い質問です。" * 300)):
        prepared = embedder.prepare_query(query, context=["older optional context"])
        tokens = len(embedder._tokenizer.encode("query: " + prepared, truncation=False))
        assert query.startswith(prepared) and tokens <= embedder._max_tokens
        embedder.embed_query(prepared)
        bounded_inputs.append({"case": label, "raw_chars": len(query),
                               "prepared_chars": len(prepared), "prefixed_tokens": tokens})

    print(json.dumps({"model_version": args.version, "dimensions": embedder.dimensions,
                      "max_tokens": embedder._max_tokens, "prefixes": ["query: ", "passage: "],
                      "normalization": "L2", "admission_threshold": args.admission_threshold,
                      "lexical_cnjp_hits": len(lexical.candidates), "measurements": measurements,
                      "bounded_inputs": bounded_inputs,
                      "elapsed_seconds_including_load": round(time.monotonic()-started, 3),
                      "kind": "bounded synthetic regression; includes false negatives; not a benchmark"}))
    for case in measurements:
        if case["expected"] is None:
            assert not case["admitted"], case["case"]
    for label in ("cnjp", "interview_paraphrase", "style", "database"):
        case = next(c for c in measurements if c["case"] == label)
        assert case["expected"] in case["admitted"], label


if __name__ == "__main__":
    main()
