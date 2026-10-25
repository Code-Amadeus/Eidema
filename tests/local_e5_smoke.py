"""Opt-in synthetic smoke; no downloads, user data, benchmark or paid calls.

Run from the repository root with PYTHONPATH=src, supplying an existing snapshot
directory and its exact model/config version. Does not run under pytest.
"""
import argparse
import os
from pathlib import Path
import tempfile
import time

os.environ["HF_HUB_OFFLINE"] = "1"
os.environ["TRANSFORMERS_OFFLINE"] = "1"

from eidema import AccessScope, MemoryScope, MemoryStore, LocalE5Embedder


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("model_path")
    parser.add_argument("--version", required=True)
    args = parser.parse_args()
    started = time.monotonic()
    embedder = LocalE5Embedder(args.model_path, version=args.version)
    with tempfile.TemporaryDirectory(prefix=".e5-smoke-", dir=Path.cwd()) as tmp:
        with MemoryStore(Path(tmp) / "synthetic.sqlite", scan_timeout_ms=None) as store:
            access = AccessScope("synthetic-user", "synthetic-character")
            scope = MemoryScope("character", access.user_id, access.character_id)
            wanted = store.remember(access, scope, operation_id="synthetic-remember", item_id="interview",
                                    text="週末は日本語の面接の練習をしたいです。", now_ms=1)
            store.remember(access, scope, operation_id="synthetic-remember", item_id="coffee",
                           text="私は毎朝コーヒーを飲みます。", now_ms=1)
            query = "周末我想练习日语面试"
            lexical = store.recall(access, query, now_ms=2, limit=1)
            store.configure_embedder(embedder)
            indexed = store.run_index_batch()
            result = store.recall(access, query, now_ms=2, limit=1)
            assert indexed.indexed == 2
            assert not lexical.candidates
            assert result.candidates[0].memory_id == wanted.memory_id
            print({"model_version": args.version, "dimensions": embedder.dimensions,
                   "lexical_hits": len(lexical.candidates), "indexed": indexed.indexed,
                   "semantic_top1": "synthetic-interview", "coverage": result.coverage.semantic,
                   "elapsed_seconds_including_load": round(time.monotonic()-started, 3),
                   "kind": "single synthetic smoke, not a benchmark"})


if __name__ == "__main__":
    main()
