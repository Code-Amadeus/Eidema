import sys
from types import SimpleNamespace

import numpy as np
import pytest

from eidema import LocalE5Embedder, prepare_embedding_query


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


@pytest.mark.parametrize("query", ["a/b/c.py::function(value)->result;" * 50,
                                    "这是多语言查询。日本語の長い質問です。" * 50])
def test_query_budget_counts_prefix_specials_and_prioritizes_current(query):
    class CharacterTokenizer:
        def encode(self, text, truncation=False):
            return [0] + list(text) + [1]

        def __call__(self, text, **kwargs):
            assert kwargs == dict(add_special_tokens=True, truncation=False,
                                  return_offsets_mapping=True)
            return {"offset_mapping": [(0, 0)] + [(n, n + 1) for n in range(len(text))] + [(0, 0)]}

    tokenizer = CharacterTokenizer()
    bounded = prepare_embedding_query(tokenizer, query, max_tokens=32,
                                      context=["optional older context"])
    assert query.startswith(bounded) and bounded
    assert len(tokenizer.encode("query: " + bounded)) <= 32
    assert bounded == prepare_embedding_query(tokenizer, query, max_tokens=32)
    current = "current"
    with_context = prepare_embedding_query(tokenizer, current, max_tokens=32,
                                           context=["recent " * 50, "older ignored"])
    assert with_context.startswith(current + "\n")
    assert len(tokenizer.encode("query: " + with_context)) <= 32
    assert "older" not in with_context
