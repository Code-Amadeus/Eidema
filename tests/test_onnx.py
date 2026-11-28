"""Small offline graph for the optional CPU embedding contract."""
from base64 import b64decode
import json

import numpy as np
import pytest

from eidema.onnx import OnnxTextEmbedder


# ONNX opset 11. ReduceSum on each input's token axis, concatenate the two
# results, then cast to float32. Output dimensions are [batch, 2].
GRAPH = (
    "CAg6wQIKKQoJaW5wdXRfaWRzEgRzdW1zIglSZWR1Y2VTdW0qCwoEYXhlc0ABoAEHCjAKDmF0dGVud"
    "Glvbl9tYXNrEgZjb3VudHMiCVJlZHVjZVN1bSoLCgRheGVzQAGgAQcKKwoEc3VtcwoGY291bnRzEg"
    "ZtZXJnZWQiBkNvbmNhdCoLCgRheGlzGAGgAQIKJgoGbWVyZ2VkEgt0ZXN0X3ZlY3RvciIEQ2FzdCo"
    "JCgJ0bxgBoAECEhBzdW1faWRzX2FuZF9tYXNrWigKCWlucHV0X2lkcxIbChkIBxIVCgcSBWJhdGNo"
    "CgoSCHNlcXVlbmNlWi0KDmF0dGVudGlvbl9tYXNrEhsKGQgHEhUKBxIFYmF0Y2gKChIIc2VxdWVuY"
    "2ViIgoLdGVzdF92ZWN0b3ISEwoRCAESDQoHEgViYXRjaAoCCAJCAhAL"
)


def test_offline_onnx_cpu_batch_and_budget(tmp_path):
    pytest.importorskip("onnxruntime")
    tokenizers = pytest.importorskip("tokenizers")
    tokenizer = tokenizers.Tokenizer(tokenizers.models.WordLevel(
        {"[PAD]": 0, "[UNK]": 1, "q": 2, "d": 3, "猫": 4, "alpha": 5, "🙂": 6},
        unk_token="[UNK]",
    ))
    tokenizer.pre_tokenizer = tokenizers.pre_tokenizers.Whitespace()
    tokenizer_file, config_file, model_file = (
        tmp_path / name for name in ("tokenizer.json", "config.json", "model.onnx"))
    tokenizer.save(str(tokenizer_file))
    config_file.write_text(json.dumps({"pad_token": "[PAD]"}), encoding="utf-8")
    model_file.write_bytes(b64decode(GRAPH))
    model = OnnxTextEmbedder(model_file, tokenizer_file, config_file,
        version="test-onnx", dimensions=2, query_prefix="q ", document_prefix="d ",
        max_tokens=12, max_passage_tokens=6, max_history_tokens=6, output_name="test_vector")

    vectors = model.embed_passages(["猫 alpha", "🙂"])
    expected = np.asarray([[12, 3], [9, 2]], dtype=np.float32)
    np.testing.assert_allclose(vectors, expected / np.linalg.norm(expected, axis=1, keepdims=True))
    text = ("猫 🙂 alpha \n  " * 13) + "tail"
    chunks = model.split_passage(text)
    assert len(chunks) > 1 and "".join(chunks) == text
    assert all(len(tokenizer.encode("d " + chunk).ids) <= 6 for chunk in chunks)
    assert len(model.embed_passages(chunks)) == len(chunks)
    prepared = model.prepare_query("猫 alpha", context=("alpha " * 17, "🙂 " * 19))
    assert prepared.startswith("猫 alpha")
    assert len(tokenizer.encode("q " + prepared).ids) <= 12
    with pytest.raises(ValueError, match="passage_too_long"):
        model.embed_passages([text])
