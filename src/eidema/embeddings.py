"""Replaceable local embeddings. Importing Eidema never loads a model."""
from __future__ import annotations

import math
from pathlib import Path
from typing import Protocol, Sequence


class Embedder(Protocol):
    version: str
    dimensions: int

    def split_passage(self, text: str) -> Sequence[str]:
        """Return nonempty contiguous chunks whose concatenation equals text."""
        ...

    def embed_passages(self, texts: Sequence[str]) -> Sequence[Sequence[float]]:
        ...

    def embed_query(self, query: str) -> Sequence[float]:
        ...


def normalized(vector: Sequence[float], dimensions: int) -> list[float]:
    values = [float(v) for v in vector]
    if len(values) != dimensions or not all(math.isfinite(v) for v in values):
        raise ValueError("invalid_embedding")
    norm = math.sqrt(sum(v * v for v in values))
    if norm == 0:
        raise ValueError("zero_embedding")
    return [v / norm for v in values]


class LocalE5Embedder:
    """An explicitly provided, already local multilingual-e5-compatible model.

    ``version`` identifies model weights AND tokenization/configuration. Change it
    whenever those change. No Hub lookup, download, or remote code is allowed.
    Host constructs this off its conversation event loop.
    """

    def __init__(self, model_path: str | Path, *, version: str,
                 max_tokens: int = 512, batch_size: int = 8):
        path = Path(model_path).resolve()
        if not path.is_dir():
            raise ValueError("local_model_directory_required")
        if not version or max_tokens < 16 or batch_size < 1:
            raise ValueError("invalid_embedding_configuration")
        from sentence_transformers import SentenceTransformer
        self._model = SentenceTransformer(str(path), local_files_only=True,
                                          trust_remote_code=False, device="cpu")
        self._tokenizer = self._model.tokenizer
        self.version = version
        self.dimensions = self._model.get_sentence_embedding_dimension()
        self._max_tokens = min(max_tokens, self._model.max_seq_length)
        self._batch_size = batch_size

    def _fits(self, text: str) -> bool:
        return len(self._tokenizer.encode(text, truncation=False)) <= self._max_tokens

    def split_passage(self, text: str) -> list[str]:
        # Binary-search codepoint boundaries; retain every character exactly.
        chunks = []
        start = 0
        while start < len(text):
            lo, hi = start + 1, min(len(text), start + self._max_tokens * 4)
            best = start
            while lo <= hi:
                mid = (lo + hi) // 2
                if self._fits("passage: " + text[start:mid]):
                    best, lo = mid, mid + 1
                else:
                    hi = mid - 1
            if best == start:
                raise ValueError("embedding_character_too_long")
            chunks.append(text[start:best])
            start = best
        return chunks

    def embed_passages(self, texts: Sequence[str]) -> list[list[float]]:
        inputs = ["passage: " + text for text in texts]
        if not all(self._fits(text) for text in inputs):
            raise ValueError("passage_too_long")
        return self._model.encode(inputs, batch_size=self._batch_size,
                                  normalize_embeddings=True,
                                  show_progress_bar=False).tolist()

    def embed_query(self, query: str) -> list[float]:
        text = "query: " + query
        if not self._fits(text):
            raise ValueError("query_too_long")
        return self._model.encode(text, normalize_embeddings=True,
                                  show_progress_bar=False).tolist()
