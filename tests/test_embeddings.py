import sys
from types import SimpleNamespace

import numpy as np
import pytest

from eidema import LocalE5Embedder


def test_local_adapter_prefixes_normalization_and_complete_chunking(tmp_path, monkeypatch):
    calls = []

    class FakeModel:
        max_seq_length = 32
        tokenizer = SimpleNamespace(encode=lambda text, truncation: list(text))

        def __init__(self, path, **kwargs):
            assert kwargs == {"local_files_only": True, "trust_remote_code": False, "device": "cpu"}

        def get_sentence_embedding_dimension(self):
            return 3

        def encode(self, inputs, **kwargs):
            assert kwargs["normalize_embeddings"]
            calls.append(inputs)
            if isinstance(inputs, str):
                return np.asarray([1.0, 0.0, 0.0])
            return np.asarray([[1.0, 0.0, 0.0] for _ in inputs])

    monkeypatch.setitem(sys.modules, "sentence_transformers", SimpleNamespace(SentenceTransformer=FakeModel))
    embedder = LocalE5Embedder(tmp_path, version="synthetic-config-v1", max_tokens=32)
    text = "synthetic long text " * 10
    chunks = embedder.split_passage(text)
    assert len(chunks) > 1 and "".join(chunks) == text
    embedder.embed_passages(chunks)
    embedder.embed_query("synthetic query")
    assert all(text.startswith("passage: ") and len(text) <= 32 for text in calls[0])
    assert calls[1] == "query: synthetic query"
    with pytest.raises(ValueError, match="query_too_long"):
        embedder.embed_query("x" * 100)
    with pytest.raises(ValueError, match="passage_too_long"):
        embedder.embed_passages(["x" * 100])


def test_local_adapter_does_not_treat_model_name_as_download_request(tmp_path):
    with pytest.raises(ValueError, match="local_model_directory_required"):
        LocalE5Embedder(tmp_path / "not-present", version="synthetic-v1")
