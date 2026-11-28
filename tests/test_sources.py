"""Exact source locations; no model or real memory/session fixtures."""
from dataclasses import asdict
import builtins
import os
import socket
import sqlite3
import subprocess

import pytest

from eidema import (
    AccessScope, MemoryScope, MemoryStore, MemoryValidationError, SourceSpan,
    locate_source_quote,
)


WHOLE = SourceSpan("synthetic-host/text-v1", "synthetic-record", 7)


@pytest.mark.parametrize("text,quote,start,end", [
    ("甲乙丙", "乙", 1, 2),
    ("前置き。日本語の引用。終わり", "日本語の引用", 4, 10),
    ("中😀文。日本語。English", "文。日本語", 2, 7),
    ("a😀𠮷日本語b", "😀𠮷日本語", 1, 6),
    ("前😀日本語。", "😀", 1, 2),
    ("e\u0301😀X", "e\u0301", 0, 2),
    (" \t\n", "\t", 1, 2),
    (" ", " ", 0, 1),
    (" \t ", " \t ", 0, 3),
])
def test_exact_quote_returns_half_open_codepoints_and_preserves_identity(text, quote, start, end):
    before = asdict(WHOLE)
    result = locate_source_quote(WHOLE, text, quote)
    assert result == SourceSpan(WHOLE.namespace, WHOLE.record_key, WHOLE.revision, start, end)
    assert text[result.start_cp:result.end_cp] == quote
    assert asdict(WHOLE) == before


@pytest.mark.parametrize("text,quote", [
    ("aaa", "aa"),
    ("ababa", "aba"),
    ("😀😀😀", "😀😀"),
    ("同じ。ほか。同じ。", "同じ"),
])
def test_repeated_including_overlapping_quotes_are_ambiguous(text, quote):
    with pytest.raises(MemoryValidationError) as error:
        locate_source_quote(WHOLE, text, quote)
    assert error.value.args == ("quote_not_unique",)


@pytest.mark.parametrize("text,quote", [
    ("", "absent"),
    ("Hello", "hello"),
    ("e\u0301", "é"),
    ("A\r\nB", "A\nB"),
    ("a b", "a  b"),
    ("日本語", "日本语"),
])
def test_missing_or_normalization_only_matches_are_not_repaired(text, quote):
    with pytest.raises(MemoryValidationError) as error:
        locate_source_quote(WHOLE, text, quote)
    assert error.value.args == ("quote_not_found",)


def test_line_endings_are_part_of_the_host_canonical_projection():
    crlf = locate_source_quote(WHOLE, "A\r\n😀B", "😀B")
    lf = locate_source_quote(WHOLE, "A\n😀B", "😀B")
    assert (crlf.start_cp, crlf.end_cp) == (3, 5)
    assert (lf.start_cp, lf.end_cp) == (2, 4)
    assert (crlf.namespace, crlf.record_key, crlf.revision) == (WHOLE.namespace, WHOLE.record_key, WHOLE.revision)
    assert locate_source_quote(WHOLE, "A\r\nB", "\r\n").start_cp == 1


@pytest.mark.parametrize("quote", ["", None, b"quote", 0, [], {}])
def test_quote_requires_a_nonempty_string_without_logging_input(quote):
    with pytest.raises(MemoryValidationError) as error:
        locate_source_quote(WHOLE, "SyntheticBodyMustNotAppearInErrors", quote)
    assert error.value.args == ("invalid_quote",)


@pytest.mark.parametrize("text", [None, b"quote", 0, [], {}])
def test_canonical_source_text_must_be_a_string(text):
    with pytest.raises(MemoryValidationError) as error:
        locate_source_quote(WHOLE, text, "SyntheticQuoteMustNotAppearInErrors")
    assert error.value.args == ("invalid_source_text",)


@pytest.mark.parametrize("source,code", [
    ({}, "invalid_source"),
    ("source", "invalid_source"),
    (SourceSpan("", "record", 1), "invalid_identity"),
    (SourceSpan("namespace", " \t", 1), "invalid_identity"),
    (SourceSpan("n" * 2049, "record", 1), "invalid_identity"),
    (SourceSpan(None, "record", 1), "invalid_identity"),
    (SourceSpan("namespace", 3, 1), "invalid_identity"),
    (SourceSpan("namespace", "record", 0), "invalid_source_revision"),
    (SourceSpan("namespace", "record", -1), "invalid_source_revision"),
    (SourceSpan("namespace", "record", True), "invalid_source_revision"),
    (SourceSpan("namespace", "record", False), "invalid_source_revision"),
    (SourceSpan("namespace", "record", 1.0), "invalid_source_revision"),
    (SourceSpan("namespace", "record", "1"), "invalid_source_revision"),
    (SourceSpan("namespace", "record", None), "invalid_source_revision"),
    (SourceSpan("namespace", "record", 1, 0, None), "invalid_source_span"),
    (SourceSpan("namespace", "record", 1, None, 1), "invalid_source_span"),
    (SourceSpan("namespace", "record", 1, -1, 1), "invalid_source_span"),
    (SourceSpan("namespace", "record", 1, 0, 0), "invalid_source_span"),
    (SourceSpan("namespace", "record", 1, 3, 2), "invalid_source_span"),
    (SourceSpan("namespace", "record", 1, True, 3), "invalid_source_span"),
    (SourceSpan("namespace", "record", 1, 0, False), "invalid_source_span"),
    (SourceSpan("namespace", "record", 1, 0, 1.0), "invalid_source_span"),
    (SourceSpan("namespace", "record", 1, "0", 1), "invalid_source_span"),
])
def test_shape_errors_match_existing_store_entry_without_eager_dto_validation(source, code):
    # Invalid SourceSpans above remain constructible; validation is at use time.
    for validate in (MemoryStore._source, lambda value: locate_source_quote(value, "quote", "quote")):
        with pytest.raises(MemoryValidationError) as error:
            validate(source)
        assert error.value.args == (code,)


def test_optional_store_source_remains_optional_but_locator_requires_identity():
    assert MemoryStore._source(None) is None
    with pytest.raises(MemoryValidationError) as error:
        locate_source_quote(None, "quote", "quote")
    assert error.value.args == ("invalid_source",)


@pytest.mark.parametrize("source", [SourceSpan("n", "r", 1, 0, 1), SourceSpan("n", "r", 1, 2, 8)])
def test_locator_rejects_valid_fragment_identities_without_changing_store_support(source):
    assert MemoryStore._source(source) is None
    with pytest.raises(MemoryValidationError) as error:
        locate_source_quote(source, "unique quote", "quote")
    assert error.value.args == ("quote_requires_whole_source",)


def test_identity_is_preserved_without_trimming_or_rewriting():
    source = SourceSpan(" synthetic/projection-v1 ", "record-😀 ", 13)
    result = locate_source_quote(source, "quote", "quote")
    assert result == SourceSpan(source.namespace, source.record_key, source.revision, 0, 5)


def test_locator_opens_no_resources_or_environment(monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("source locator performed I/O")
    with monkeypatch.context() as patch:
        patch.setattr(builtins, "open", forbidden)
        patch.setattr(sqlite3, "connect", forbidden)
        patch.setattr(socket, "create_connection", forbidden)
        patch.setattr(subprocess, "Popen", forbidden)
        patch.setattr(os, "getenv", forbidden)
        result = locate_source_quote(WHOLE, "前😀日本語。", "日本語")
    assert result == SourceSpan(WHOLE.namespace, WHOLE.record_key, WHOLE.revision, 2, 5)


def test_located_disjoint_origins_use_the_existing_store_lifecycle(tmp_path):
    access = AccessScope("synthetic-user", "synthetic-character", "synthetic-project")
    scope = MemoryScope("character", access.user_id, access.character_id)
    text = "钥匙在抽屉。雨伞在门旁。"
    keys = locate_source_quote(WHOLE, text, "钥匙在抽屉")
    umbrella = locate_source_quote(WHOLE, text, "雨伞在门旁")
    with MemoryStore(tmp_path / "synthetic-source.sqlite") as store:
        first = store.remember(access, scope, operation_id="save", item_id="keys", text="Synthetic keys note", now_ms=1, source=keys)
        second = store.remember(access, scope, operation_id="save", item_id="umbrella", text="Synthetic umbrella note", now_ms=1, source=umbrella)
        assert store.detail(access, first.memory_id).memory.source == keys
        preview = store.preview_forget(access, first.memory_id, 1)
        assert len(preview.targets) == 1
        store.forget(access, first.memory_id, 1, operation_id="forget", item_id="keys", now_ms=2)
        assert store.source_exclusions(access) == (keys,)
        assert store.detail(access, second.memory_id).memory.source == umbrella


def test_store_keeps_validation_order_for_lazy_source_shapes(tmp_path):
    access = AccessScope("synthetic-user", "synthetic-character")
    scope = MemoryScope("character", access.user_id, access.character_id)
    invalid = SourceSpan("namespace", "record", 0)
    with MemoryStore(tmp_path / "synthetic-order.sqlite") as store:
        with pytest.raises(MemoryValidationError) as error:
            store.remember(access, scope, operation_id="save", item_id="invalid", text="", now_ms=1, source=invalid)
        assert error.value.args == ("invalid_text_length",)
        with pytest.raises(MemoryValidationError) as error:
            store.remember(access, scope, operation_id="save", item_id="invalid", text="Synthetic note", now_ms=1, source=invalid)
        assert error.value.args == ("invalid_source_revision",)
