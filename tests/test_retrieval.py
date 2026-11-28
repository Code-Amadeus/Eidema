from schema19_test_support import historical_rows, schema19_rows, reconstruct_historical
"""Synthetic projection contracts; no real model, Host history or network."""
from dataclasses import replace
from pathlib import Path
import sqlite3
import struct
import threading

import pytest

from eidema import (
    AccessScope, MemoryScope, SourceSpan, MemoryStore, Maintenance, SourceChange,
    SourceInput, Candidates, CandidateDraft, EvidenceQuote, CandidateReference,
    BudgetWindow, Usage, Retrieval, RetrievalReference, MemoryConflict,
    MemoryNotFound, MemoryValidationError,
)
from eidema.retrieval import MAX_SOURCE_CHARS


ACCESS = AccessScope("synthetic-user", "character-a", "project-a")
SCOPE = MemoryScope("character", ACCESS.user_id, ACCESS.character_id)
A = SourceSpan("synthetic-host", "a", 1)
B = SourceSpan("synthetic-host", "b", 1)


class SyntheticEmbedder:
    """Deterministic concept routing, never a Jina quality/latency claim."""
    version = "synthetic-concepts-v1"
    dimensions = 3

    def split_passage(self, text):
        return [text[i:i+64] for i in range(0, len(text), 64)]

    def vector(self, text):
        if "distractor" in text:
            return [.7, .714142842854285, 0]
        if any(term in text for term in ("面接", "面试", "interview", "hiring rehearsal")):
            return [1, 0, 0]
        if any(term in text for term in ("茶", "tea")):
            return [0, 1, 0]
        return [0, 0, 1]

    def embed_passages(self, texts):
        return [self.vector(text) for text in texts]

    def embed_query(self, query):
        return self.vector(query)

    def prepare_query(self, query, *, context=()):
        self.prepared = query, tuple(context)
        return query


@pytest.fixture
def setup(tmp_path):
    with MemoryStore(tmp_path / "synthetic.sqlite") as store:
        maintenance = Maintenance(store)
        maintenance.register_stream(ACCESS, "stream", SCOPE)
        maintenance.configure_budget(BudgetWindow("window", 0, 10000, 100, Usage(100000, 100000, 100000)))
        yield store, maintenance, Candidates(store), Retrieval(store)


def change(maintenance, source=A, *, lookup=True, formation=False, policy="policy", recorded=None, action="upsert"):
    position = maintenance.progress(ACCESS, "stream", "pipeline").received_position + 1
    event = SourceChange(position, source, action, formation, policy, recorded, lookup)
    maintenance.append_changes(ACCESS, "stream", [event])
    return event


def cache(maintenance, retrieval, text="synthetic original", source=A, **kwargs):
    change(maintenance, source, **kwargs)
    item = maintenance.lookup_input(ACCESS, "stream", source)
    return item, retrieval.materialize_source(ACCESS, item, text)


def pending(maintenance, candidates, *, sources=None, text="synthetic pending", condition=None, support=None):
    sources = sources or {A: "first evidence", B: "independent second evidence"}
    for source in sources:
        change(maintenance, source, formation=True)
    task = maintenance.prepare(ACCESS, "stream", "pipeline")
    attempt = maintenance.reserve_attempt(ACCESS, task.task_id, reservation_key="first", window_id="window", reserved=Usage(10, 5, 2), now_ms=1).attempt
    support = support or tuple(EvidenceQuote(source, body) for source, body in sources.items())
    draft = CandidateDraft("one", text, "hypothesis", support, condition=condition)
    return candidates.commit(ACCESS, attempt.attempt_id, [draft], canonical_texts=sources, now_ms=2).candidates[0]


def saved(store, *, source=None, text="independent explicit", key="one"):
    return store.remember(ACCESS, SCOPE, operation_id="remember", item_id=key, text=text, source=source, now_ms=1)


def counts(store):
    return tuple(store._db.execute("SELECT count(*) FROM " + table).fetchone()[0] for table in ("retrieval_documents", "retrieval_embeddings"))


@pytest.mark.parametrize("fail_encoding", [False, True])
def test_prepared_lookup_is_lazy_and_shared_across_indices(setup, monkeypatch, fail_encoding):
    store, maintenance, _, retrieval = setup
    embedder = SyntheticEmbedder()
    store.configure_embedder(embedder)
    calls = []
    original_encode = embedder.embed_query

    def encode(query):
        calls.append(query)
        if fail_encoding:
            raise ValueError("synthetic encoding failure")
        return original_encode(query)

    monkeypatch.setattr(embedder, "embed_query", encode)
    question, history = "tea", ("Earlier context",)
    lookup = store.prepare_lookup_query(question, recent_context=history)
    assert not retrieval.lookup_sources(ACCESS, question, recent_context=history, lookup_query=lookup).items
    assert not store.recall(ACCESS, question, now_ms=2, recent_context=history, max_vectors=16,
                            lookup_query=lookup).candidates
    assert calls == []

    cache(maintenance, retrieval, "tea source")
    saved(store, text="tea note")
    retrieval.run_index_batch()
    store.run_index_batch()
    originals = retrieval.lookup_sources(ACCESS, question, recent_context=history, lookup_query=lookup).items
    notes = store.recall(ACCESS, question, now_ms=2, recent_context=history, max_vectors=16,
                         lookup_query=lookup).candidates
    assert [item.text for item in originals] == ["tea source"]
    assert [item.text for item in notes] == ["tea note"]
    expected = None if fail_encoding else 1.0
    assert originals[0].semantic_score == notes[0].semantic_score == expected
    assert calls == [question] and embedder.prepared == (question, history)
    assert lookup.passage_splitter()("original") == ["original"]

    with pytest.raises(MemoryValidationError, match="lookup_query_mismatch"):
        store.recall(ACCESS, "different", now_ms=2, recent_context=history, lookup_query=lookup)
    with pytest.raises(MemoryValidationError, match="lookup_query_mismatch"):
        retrieval.lookup_sources(ACCESS, question, recent_context=(), lookup_query=lookup)
    with MemoryStore(":memory:") as second_store:
        with pytest.raises(MemoryValidationError, match="lookup_query_mismatch"):
            second_store.recall(ACCESS, question, now_ms=2, recent_context=history, lookup_query=lookup)

    # A replacement with the same profile is still a different model owner.
    store.configure_embedder(SyntheticEmbedder())
    assert not lookup.model_is_current and lookup.passage_splitter() is None
    after_swap = retrieval.lookup_sources(ACCESS, question, recent_context=history,
                                          lookup_query=lookup).items
    assert after_swap[0].lexical_match and after_swap[0].semantic_score is None


def test_default_lookup_is_closed_and_formation_and_lookup_are_independent(setup):
    store, m, _, r = setup
    event = SourceChange(1, A, "upsert", True, "policy")
    assert not event.lookup_allowed
    m.append_changes(ACCESS, "stream", [event])
    assert m.prepare(ACCESS, "stream", "pipeline").inputs
    with pytest.raises(MemoryNotFound):
        m.lookup_input(ACCESS, "stream", A)
    assert r.coverage(ACCESS, target_kind="source").eligible_targets == 0
    change(m, B, lookup=True, formation=False)
    assert r.coverage(ACCESS, target_kind="source").unmaterialized_targets == 1
    # A separate formation pipeline can inspect both events: lookup-only B
    # contributes no formation input, while formation-only A remains eligible.
    first = m.prepare(ACCESS, "stream", "pipeline")
    assert [item.source for item in first.inputs] == [A]
    assert not r.lookup_sources(ACCESS, "original").items
    assert not store.recall(ACCESS, "original", now_ms=2).candidates


def test_lookup_only_source_works_before_any_candidate_and_keeps_m1_separate(setup):
    store, m, c, r = setup
    token, ref = cache(m, r, "我は原話のsynthetic café。")
    task = m.prepare(ACCESS, "stream", "pipeline")
    assert task.state == "done" and not task.inputs and not c.list(ACCESS)
    result = r.lookup_sources(ACCESS, "café")
    assert result.items[0].reference == ref and result.items[0].text == "我は原話のsynthetic café。"
    assert result.items[0].state == "original" and result.items[0].source == A
    assert result.items[0].scope == SCOPE and result.items[0].candidate is None
    assert result.coverage.semantic == "unavailable" and result.coverage.pending_documents == 1
    assert not r.review_candidates(ACCESS, "café").items
    explicit = saved(store, text="explicit café")
    assert [item.memory_id for item in store.recall(ACCESS, "café", now_ms=3).candidates] == [explicit.memory_id]
    assert [item.reference for item in r.lookup_sources(ACCESS, "café").items] == [ref]
    assert token.source == A


def test_fixed_source_identity_full_metadata_idempotence_and_exact_body_conflict(setup):
    store, m, _, r = setup
    token, ref = cache(m, r, "line one\r\nline two", recorded=7)
    assert r.materialize_source(ACCESS, token, "line one\r\nline two") == ref
    for changed in ("line one\nline two", "line one\r\nline two!", "different"):
        with pytest.raises(MemoryConflict, match="projection_conflict"):
            r.materialize_source(ACCESS, token, changed)
    for forged in (replace(token, state_version=token.state_version+1), replace(token, policy_revision="different"), replace(token, recorded_at_ms=8)):
        with pytest.raises(MemoryConflict, match="stale_source_input"):
            r.materialize_source(ACCESS, forged, "other")
    assert counts(store) == (1, 0)
    assert not any("fingerprint" in row[1] or "hash" in row[1] for row in store._db.execute("PRAGMA table_info(retrieval_documents)"))
    change(m, recorded=7)
    assert m.lookup_input(ACCESS, "stream", A) == token
    assert r.detail(ACCESS, ref).text == "line one\r\nline two"


@pytest.mark.parametrize("field,value", [("recorded", 1), ("policy", "new-policy"), ("formation", True), ("lookup", False)])
def test_every_effective_source_metadata_change_deletes_original_projection(setup, field, value):
    store, m, _, r = setup
    token, ref = cache(m, r)
    change(m, **{field: value})
    assert counts(store) == (0, 0)
    assert not r.revalidate_sources(ACCESS, [ref]).items
    with pytest.raises((MemoryConflict, MemoryNotFound)):
        r.materialize_source(ACCESS, token, "synthetic original")


def test_lexical_preparation_cannot_publish_after_lookup_revocation(setup, monkeypatch):
    from eidema import retrieval as module
    store, m, _, r = setup
    change(m)
    token = m.lookup_input(ACCESS, "stream", A)
    started, release = threading.Event(), threading.Event()
    original = module._terms
    def slow(text, **kwargs):
        started.set()
        assert release.wait(5)
        return original(text, **kwargs)
    monkeypatch.setattr(module, "_terms", slow)
    outcomes = []
    def run():
        try:
            r.materialize_source(ACCESS, token, "prepared outside transaction")
        except Exception as exc:
            outcomes.append(exc)
    thread = threading.Thread(target=run)
    thread.start()
    assert started.wait(5)
    change(m, lookup=False)
    release.set()
    thread.join(5)
    assert not thread.is_alive() and isinstance(outcomes[0], MemoryNotFound)
    assert counts(store) == (0, 0)


def test_lookup_aba_requires_new_host_text_and_never_reuses_document_ids(setup):
    store, m, _, r = setup
    token, old = cache(m, r, "old original")
    position = m.progress(ACCESS, "stream", "pipeline").received_position
    m.append_changes(ACCESS, "stream", [SourceChange(position+1, A, "upsert", False, "policy", lookup_allowed=False),
                                         SourceChange(position+2, A, "upsert", False, "policy", lookup_allowed=True)])
    assert not r.lookup_sources(ACCESS, "old").items
    with pytest.raises(MemoryConflict, match="stale_source_input"):
        r.materialize_source(ACCESS, token, "old original")
    current = m.lookup_input(ACCESS, "stream", A)
    new = r.materialize_source(ACCESS, current, "fresh Host original")
    assert new.document_key != old.document_key and new.target_version != old.target_version
    assert store._db.execute("SELECT document_id FROM retrieval_documents").fetchone()[0] == 2
    assert not r.revalidate_sources(ACCESS, [old]).items
    assert r.detail(ACCESS, new).text == "fresh Host original"
    # Intermediate withdrawal is not hidden by the final higher revision.
    pos = m.progress(ACCESS, "stream", "pipeline").received_position
    newer = replace(A, revision=2)
    m.append_changes(ACCESS, "stream", [SourceChange(pos+1, A, "withdraw", False, "policy", lookup_allowed=True),
                                         SourceChange(pos+2, newer, "upsert", False, "policy", lookup_allowed=True)])
    assert not r.revalidate_sources(ACCESS, [new]).items
    with pytest.raises(MemoryNotFound):
        r.materialize_source(ACCESS, current, "fresh Host original")
    fresh = r.materialize_source(ACCESS, m.lookup_input(ACCESS, "stream", newer), "revision two")
    assert fresh.document_key != new.document_key
    assert store._db.execute("SELECT document_id FROM retrieval_documents").fetchone()[0] == 3


def test_feed_replay_includes_lookup_flag_and_invalid_lookup_is_rejected(setup):
    _, m, _, _ = setup
    event = change(m)
    assert m.append_changes(ACCESS, "stream", [event]) == 1
    with pytest.raises(MemoryConflict, match="feed_position_conflict"):
        m.append_changes(ACCESS, "stream", [replace(event, lookup_allowed=False)])
    with pytest.raises(MemoryValidationError):
        m.append_changes(ACCESS, "stream", [replace(event, position=2, lookup_allowed=1)])


def test_candidate_projection_reads_authority_and_ready_is_not_semantic_or_adopted(setup):
    store, m, c, r = setup
    candidate = pending(m, c, text="pending proposal", condition="conditionkeyword")
    assert c.pending_index(ACCESS) == (candidate,)
    refs = r.materialize_candidates(ACCESS, [candidate])
    assert r.materialize_candidates(ACCESS, [candidate]) == refs
    assert not c.pending_index(ACCESS)
    detail = c.detail(ACCESS, candidate.candidate_id)
    assert detail.state == detail.review_state == "pending" and detail.index_state == "ready"
    result = r.review_candidates(ACCESS, "conditionkeyword")
    assert result.items[0].text == "pending proposal" and result.items[0].condition == "conditionkeyword"
    assert result.items[0].state == "pending" and result.items[0].candidate == candidate
    assert result.items[0].evidence == detail.evidence and result.items[0].source is None
    assert result.coverage.indexed_documents == 0 and result.coverage.pending_documents == 1
    assert not r.lookup_sources(ACCESS, "pending").items and not store.recall(ACCESS, "pending", now_ms=3).candidates
    with pytest.raises(MemoryConflict):
        r.materialize_candidates(ACCESS, [replace(candidate, row_version=999)])
    with pytest.raises(MemoryValidationError):
        r.materialize_candidates(ACCESS, [detail])


def test_lookup_only_revocation_preserves_formation_authorized_pending_candidates(setup):
    _, m, c, r = setup
    candidate = pending(m, c)
    review = r.materialize_candidates(ACCESS, [candidate])[0]
    token = m.lookup_input(ACCESS, "stream", A)
    original = r.materialize_source(ACCESS, token, "first evidence")
    change(m, formation=True, lookup=False)
    assert not r.revalidate_sources(ACCESS, [original]).items
    assert r.revalidate_candidates(ACCESS, [review]).items[0].candidate == candidate
    assert c.detail(ACCESS, candidate.candidate_id).state == "pending"
    change(m, formation=False, lookup=False)
    assert c.detail(ACCESS, candidate.candidate_id).state == "invalidated"
    assert not r.revalidate_candidates(ACCESS, [review]).items


def test_candidate_materialization_rechecks_current_row_after_preparation(setup, monkeypatch):
    from eidema import retrieval as module
    store, m, c, r = setup
    candidate = pending(m, c)
    original = module._terms
    def revoke(text, **kwargs):
        c.exclude_sources(ACCESS, "stream", [A])
        return original(text, **kwargs)
    monkeypatch.setattr(module, "_terms", revoke)
    with pytest.raises(MemoryConflict, match="stale_candidate_reference"):
        r.materialize_candidates(ACCESS, [candidate])
    assert counts(store) == (0, 0) and not c.pending_index(ACCESS)


def test_scopes_reference_kinds_versions_and_dto_bodies_are_not_authority(setup):
    store, m, _, r = setup
    token, ref = cache(m, r, "trusted current original")
    other = replace(ACCESS, character_id="other")
    assert not r.lookup_sources(other, "trusted").items
    for access in (other, replace(ACCESS, user_id="other")):
        with pytest.raises(MemoryNotFound):
            r.materialize_source(access, token, "trusted current original")
        with pytest.raises(MemoryNotFound):
            r.detail(access, ref)
    m.register_stream(ACCESS, "other-stream", SCOPE)
    with pytest.raises(MemoryNotFound):
        m.lookup_input(ACCESS, "other-stream", A)
    with pytest.raises(MemoryValidationError):
        m.lookup_input(ACCESS, "stream", replace(A, start_cp=0, end_cp=1))
    for forged in (replace(ref, target_version=99), replace(ref, target_kind="candidate"), replace(ref, document_key="unknown")):
        with pytest.raises(MemoryNotFound):
            r.detail(ACCESS, forged)
    item = r.detail(ACCESS, ref)
    forged = replace(item, text="caller-injected", condition="injected", semantic_score=1, state="pending")
    actual = r.revalidate_sources(ACCESS, [forged]).items[0]
    assert actual.text == item.text and actual.condition is None and actual.state == "original" and actual.semantic_score is None
    with pytest.raises(MemoryValidationError, match="wrong_retrieval_purpose"):
        r.revalidate_candidates(ACCESS, [ref])
    saved(store, text="unrelated changes global change sequence")
    assert r.revalidate_sources(ACCESS, [ref]).items[0].text == item.text


def test_synthetic_cross_language_synonyms_history_and_semantic_first_ranking(setup):
    store, m, _, r = setup
    model = SyntheticEmbedder()
    store.configure_embedder(model)
    _, wanted = cache(m, r, "日本語の面接を練習したい")
    for number in range(25):
        cache(m, r, f"面试 distractor-{number}", SourceSpan("synthetic-host", f"noise-{number}", 1))
    assert r.run_index_batch(limit=100).indexed == 26
    result = r.lookup_sources(ACCESS, "面试", limit=1, candidate_limit=2, recent_context=("prior context",))
    assert result.items[0].reference == wanted and result.items[0].semantic_score == pytest.approx(1)
    assert not result.items[0].lexical_match
    assert model.prepared == ("面试", ("prior context",))
    assert result.coverage.semantic == "ready" and result.coverage.lexical_pool_omitted == 23
    assert result.coverage.semantic_pool_omitted == 24 and result.coverage.budget_omitted == 2
    assert r.lookup_sources(ACCESS, "hiring rehearsal", limit=1).items[0].reference == wanted
    # Existing M1 threshold/ranking is an independent contract.
    assert not store.recall(ACCESS, "面试", now_ms=3).candidates


def test_best_chunk_aggregation_matrix_batches_and_stable_order(setup):
    store, m, _, r = setup
    class Chunks(SyntheticEmbedder):
        def split_passage(self, text):
            return [text[i:i+4] for i in range(0, len(text), 4)]
        def vector(self, text):
            return [1, 0, 0] if "面接" in text or text == "query" else [0, 1, 0]
    store.configure_embedder(Chunks())
    _, first = cache(m, r, "面接xx" + "zzzz" * 259)
    _, second = cache(m, r, "面接xx", B)
    assert r.run_index_batch(max_chunks=300).indexed == 2
    result = r.lookup_sources(ACCESS, "query", max_chars=2000)
    assert [item.reference for item in result.items] == [first, second]
    assert [item.semantic_score for item in result.items] == pytest.approx([1, 1])
    assert result.coverage.scanned_vectors == 261


def test_coverage_missing_materialization_pending_failed_busy_empty_and_no_results(setup):
    store, m, _, r = setup
    change(m)
    coverage = r.lookup_sources(ACCESS, "x").coverage
    assert coverage.eligible_targets == coverage.unmaterialized_targets == 1
    assert coverage.materialized_documents == 0 and coverage.semantic == "unavailable"
    token = m.lookup_input(ACCESS, "stream", A)
    r.materialize_source(ACCESS, token, "known lexical")
    store.configure_embedder(SyntheticEmbedder())
    assert r.lookup_sources(ACCESS, "known").coverage.semantic == "partial"
    assert r.run_index_batch().indexed == 1
    assert not r.lookup_sources(ACCESS, "   ").items
    assert r.lookup_sources(ACCESS, "   ").coverage.semantic == "empty_query"
    # Busy semantic resources retain lexical results without blocking SQLite.
    assert store._embedding_lock.acquire()
    try:
        result = r.lookup_sources(ACCESS, "known", query_wait_ms=0)
        assert result.items[0].lexical_match and result.coverage.semantic == "busy"
    finally:
        store._embedding_lock.release()
    store.configure_embedder(None)
    assert not r.lookup_sources(ACCESS, "absentword").items
    assert r.lookup_sources(ACCESS, "absentword").coverage.semantic == "unavailable"


def test_query_failure_is_sanitized_and_does_not_drop_lexical_results(setup):
    store, m, _, r = setup
    class Broken(SyntheticEmbedder):
        def embed_query(self, query):
            raise RuntimeError("secret text must not persist")
    cache(m, r, "known lexical")
    store.configure_embedder(Broken())
    r.run_index_batch()
    result = r.lookup_sources(ACCESS, "known")
    assert result.coverage.semantic == "failed" and result.items[0].lexical_match
    assert "secret" not in repr(result) and "secret" not in str(list(store._db.iterdump()))


def test_explicit_vector_pool_and_whole_payload_budgets_are_observable(setup):
    store, m, _, r = setup
    store.configure_embedder(SyntheticEmbedder())
    _, large = cache(m, r, "known " * 20)
    _, small = cache(m, r, "known", B)
    r.run_index_batch()
    result = r.lookup_sources(ACCESS, "known", max_vectors=0, max_chars=5)
    assert [item.reference for item in result.items] == [small]
    assert result.coverage.scan_limited and result.coverage.scanned_vectors == 0 and result.coverage.vectors_omitted == 3
    assert result.coverage.semantic == "partial" and result.coverage.budget_omitted == 1
    limited = r.lookup_sources(ACCESS, "known", max_vectors=1, candidate_limit=1)
    assert limited.coverage.scanned_vectors == 1 and limited.coverage.vectors_omitted == 2
    assert limited.coverage.lexical_pool_omitted == 1
    full = r.revalidate_sources(ACCESS, [large, small], max_chars=0)
    assert not full.items and full.coverage.budget_omitted == 2
    assert r.detail(ACCESS, large).text == "known " * 20


def test_long_original_is_complete_and_oversized_input_is_rejected(setup):
    store, m, _, r = setup
    body = "long original " * 3000
    token, ref = cache(m, r, body)
    assert len(body) > store._max_text_chars and r.detail(ACCESS, ref).text == body
    assert not r.lookup_sources(ACCESS, "original", max_chars=4096).items
    assert r.lookup_sources(ACCESS, "original", max_chars=len(body)).items[0].text == body
    with pytest.raises(MemoryValidationError, match="invalid_source_text"):
        r.materialize_source(ACCESS, token, "x" * (MAX_SOURCE_CHARS+1))


@pytest.mark.parametrize("fault", ["empty-chunks", "lost-text", "empty-chunk", "dimensions", "nan", "zero", "count"])
def test_index_validation_is_atomic_sanitized_and_requires_explicit_retry(setup, fault):
    store, m, _, r = setup
    class Invalid(SyntheticEmbedder):
        def split_passage(self, text):
            if fault == "empty-chunks": return []
            if fault == "lost-text": return [text[:-1]]
            if fault == "empty-chunk": return [text, ""]
            return super().split_passage(text)
        def embed_passages(self, texts):
            if fault == "dimensions": return [[1, 2]]
            if fault == "nan": return [[float("nan"), 0, 0]]
            if fault == "zero": return [[0, 0, 0]]
            if fault == "count": return [[1, 0, 0], [1, 0, 0]]
            return super().embed_passages(texts)
    cache(m, r, "known synthetic original")
    store.configure_embedder(Invalid())
    result = r.run_index_batch()
    assert result.failed == 1 and counts(store) == (1, 0)
    assert r.coverage(ACCESS, target_kind="source").failed_documents == 1
    assert store._db.execute("SELECT index_error FROM retrieval_documents").fetchone()[0] == "embedding_failed"
    assert r.lookup_sources(ACCESS, "known").items[0].lexical_match
    assert r.run_index_batch().attempted == 0
    assert r.run_index_batch(retry_failed=True).attempted == 1


def test_index_document_and_chunk_limits_are_strict_without_partial_vectors(setup):
    store, m, _, r = setup
    store.configure_embedder(SyntheticEmbedder())
    cache(m, r, "short")
    cache(m, r, "x" * 130, B)
    result = r.run_index_batch(limit=1, max_chunks=4)
    assert result.indexed == 1 and result.documents_omitted == 1
    result = r.run_index_batch(max_chunks=1)
    assert result.failed == 1 and result.chunk_limited and counts(store) == (2, 1)
    # A later document that does not fit the remaining invocation stays pending.
    replacement = SyntheticEmbedder()
    replacement.version = "synthetic-chunk-rebuild-v2"
    store.configure_embedder(replacement)
    result = r.run_index_batch(max_chunks=3)
    assert result.indexed == 1 and result.attempted == 1 and result.documents_omitted == 1 and result.chunk_limited
    assert r.run_index_batch(max_chunks=3).indexed == 1
    assert store._index_lock.acquire(blocking=False)
    try:
        assert r.run_index_batch().busy and store.run_index_batch().busy
    finally:
        store._index_lock.release()


@pytest.mark.parametrize("options", [dict(limit=True), dict(max_chars=-1), dict(candidate_limit=0), dict(max_vectors=-1), dict(max_vectors=True), dict(query_wait_ms=-1), dict(recent_context="bad"), dict(recent_context=(1,))])
def test_query_options_are_bounded_and_typed(setup, options):
    _, _, _, r = setup
    with pytest.raises(MemoryValidationError):
        r.lookup_sources(ACCESS, "query", **options)


def test_model_configuration_invalidates_only_projection_semantic_state(setup):
    store, m, c, r = setup
    candidate = pending(m, c)
    ref = r.materialize_candidates(ACCESS, [candidate])[0]
    r.materialize_source(ACCESS, m.lookup_input(ACCESS, "stream", A), "first evidence")
    store.configure_embedder(SyntheticEmbedder())
    assert r.run_index_batch().indexed == 2
    class NewDimensions(SyntheticEmbedder):
        dimensions = 4
        def vector(self, text): return [1, 0, 0, 0]
    # Even the same version label cannot mix dimensions or model instances.
    store.configure_embedder(NewDimensions())
    assert counts(store) == (2, 0)
    assert r.coverage(ACCESS, target_kind="candidate").pending_documents == 1
    assert c.detail(ACCESS, candidate.candidate_id).index_state == "ready" and not c.pending_index(ACCESS)
    assert r.detail(ACCESS, ref).state == "pending" and r.run_index_batch().indexed == 2
    assert {row[0] for row in store._db.execute("SELECT dimensions FROM retrieval_embeddings")} == {4}
    store.configure_embedder(None)
    assert counts(store) == (2, 2) and r.review_candidates(ACCESS, "pending").items
    assert r.coverage(ACCESS, target_kind="candidate").semantic == "unavailable"


def test_model_changed_after_query_embedding_cannot_claim_ready(setup, monkeypatch):
    store, m, _, r = setup
    cache(m, r, "日本語の面接")
    store.configure_embedder(SyntheticEmbedder())
    r.run_index_batch()
    release = store._embedding_lock.release
    switched = False
    def switch():
        nonlocal switched
        release()
        if not switched:
            switched = True
            store.configure_embedder(SyntheticEmbedder())
    monkeypatch.setattr(store._embedding_lock, "release", switch)
    result = r.lookup_sources(ACCESS, "面试")
    assert result.coverage.semantic == "changed" and not result.items


@pytest.mark.parametrize("mutation", ["withdraw", "lookup-aba", "forget", "candidate-exclusion", "model-change"])
def test_late_embedding_cannot_revive_deleted_or_reconfigured_projection(setup, mutation):
    store, m, c, r = setup
    started, release = threading.Event(), threading.Event()
    class Slow(SyntheticEmbedder):
        def embed_passages(self, texts):
            assert not store._db.in_transaction
            started.set()
            assert release.wait(5)
            return super().embed_passages(texts)
    if mutation == "candidate-exclusion":
        candidate = pending(m, c)
        old = r.materialize_candidates(ACCESS, [candidate])[0]
    else:
        _, old = cache(m, r, "first evidence")
    memory = saved(store, source=A) if mutation == "forget" else None
    store.configure_embedder(Slow())
    outcomes = []
    thread = threading.Thread(target=lambda: outcomes.append(r.run_index_batch()))
    thread.start()
    assert started.wait(5)
    # The model owns no database lock/transaction; public operations can commit.
    assert store.status(ACCESS).active_memories == int(memory is not None)
    config_thread = None
    if mutation == "withdraw": change(m, action="withdraw")
    elif mutation == "lookup-aba":
        change(m, lookup=False)
        change(m, lookup=True)
        r.materialize_source(ACCESS, m.lookup_input(ACCESS, "stream", A), "fresh original")
    elif mutation == "forget":
        store.forget(ACCESS, memory.memory_id, 1, operation_id="forget", item_id="one", now_ms=3)
    elif mutation == "candidate-exclusion": c.exclude_sources(ACCESS, "stream", [B])
    else:
        new_model = SyntheticEmbedder()
        new_model.version = "synthetic-concepts-v2"
        config_thread = threading.Thread(target=lambda: store.configure_embedder(new_model))
        config_thread.start()
    release.set()
    thread.join(5)
    if config_thread:
        config_thread.join(5)
        assert not config_thread.is_alive()
    assert not thread.is_alive() and not store._db.execute("SELECT 1 FROM retrieval_embeddings").fetchone()
    if mutation != "model-change":
        assert outcomes[0].stale == 1
        assert not r._revalidate(ACCESS, [old], old.target_kind, 100, MAX_SOURCE_CHARS).items
    else:
        assert r.coverage(ACCESS, target_kind="source").pending_documents == 1


def test_m1_query_gets_next_shared_projection_embedding_unit(setup, monkeypatch):
    store, m, _, r = setup
    first, release, query_entered = threading.Event(), threading.Event(), threading.Event()
    order = []
    class Shared(SyntheticEmbedder):
        def embed_passages(self, texts):
            order.append("passage")
            if len(order) == 1:
                first.set()
                assert release.wait(5)
            return super().embed_passages(texts)
        def embed_query(self, query):
            order.append("query")
            query_entered.set()
            return super().embed_query(query)
    cache(m, r, "x" * 130)
    saved(store)
    store.configure_embedder(SyntheticEmbedder())
    assert store.run_index_batch().indexed == 1
    store.configure_embedder(Shared())
    outcomes = []
    index = threading.Thread(target=lambda: outcomes.append(r.run_index_batch()))
    index.start()
    assert first.wait(5)
    query_waiting = threading.Event()
    original_wait = store._embedding_lock._condition.wait
    def observed_wait(timeout=None):
        if threading.current_thread().name == "synthetic-query":
            query_waiting.set()
        return original_wait(timeout)
    monkeypatch.setattr(store._embedding_lock._condition, "wait", observed_wait)
    query = threading.Thread(target=lambda: store.recall(ACCESS, "explicit", now_ms=3), name="synthetic-query")
    query.start()
    # Wait for the shared gate's actual queued query, without a timing guess.
    assert query_waiting.wait(5)
    release.set()
    index.join(5)
    query.join(5)
    assert not index.is_alive() and not query.is_alive() and query_entered.is_set()
    assert order[:2] == ["passage", "query"] and outcomes[0].indexed == 1


def test_retirement_blocks_whole_original_but_preserves_disjoint_pending_evidence(setup):
    store, m, c, r = setup
    body = "old assertion. independent tail."
    support = EvidenceQuote(A, "independent tail.")
    candidate = pending(m, c, sources={A: body}, support=(support,))
    candidate_ref = r.materialize_candidates(ACCESS, [candidate])[0]
    original = r.materialize_source(ACCESS, m.lookup_input(ACCESS, "stream", A), body)
    memory = saved(store, source=replace(A, start_cp=0, end_cp=14))
    new = store.correct(ACCESS, memory.memory_id, 1, operation_id="correct", item_id="one", text="replacement", mode="error", now_ms=3)
    assert not r.revalidate_sources(ACCESS, [original]).items
    with pytest.raises(MemoryNotFound):
        m.lookup_input(ACCESS, "stream", A)
    assert r.revalidate_candidates(ACCESS, [candidate_ref]).items[0].state == "pending"
    assert c.detail(ACCESS, candidate.candidate_id).state == "pending"
    assert store.detail(ACCESS, new.memory_id).memory.state == "active"
    revision2 = replace(A, revision=2)
    change(m, revision2, formation=True)
    fresh = r.materialize_source(ACCESS, m.lookup_input(ACCESS, "stream", revision2), "new revision")
    assert r.detail(ACCESS, fresh).source.revision == 2


def test_privacy_exclusion_uses_full_readset_and_keeps_independent_m1_and_source(setup):
    store, m, c, r = setup
    candidate = pending(m, c, support=(EvidenceQuote(A, "first evidence"),))
    candidate_ref = r.materialize_candidates(ACCESS, [candidate])[0]
    original = r.materialize_source(ACCESS, m.lookup_input(ACCESS, "stream", A), "first evidence")
    b_original = r.materialize_source(ACCESS, m.lookup_input(ACCESS, "stream", B), "independent second evidence")
    explicit = saved(store)
    # B is unused item evidence but remains part of the formation read set.
    c.exclude_sources(ACCESS, "stream", [replace(B, start_cp=0, end_cp=1)])
    assert not r.revalidate_candidates(ACCESS, [candidate_ref]).items
    assert not r.revalidate_sources(ACCESS, [b_original]).items
    assert r.revalidate_sources(ACCESS, [original]).items and store.detail(ACCESS, explicit.memory_id).memory.state == "active"


@pytest.mark.parametrize("mutation", ["source-change", "exclusion", "retirement"])
def test_invalidation_failure_rolls_back_authority_fts_and_vectors_together(setup, mutation):
    store, m, c, r = setup
    candidate = pending(m, c)
    candidate_ref = r.materialize_candidates(ACCESS, [candidate])[0]
    original = r.materialize_source(ACCESS, m.lookup_input(ACCESS, "stream", A), "first evidence")
    memory = saved(store, source=A)
    store.configure_embedder(SyntheticEmbedder())
    r.run_index_batch()
    before = {table: [tuple(row) for row in store._db.execute("SELECT * FROM " + table)] for table in ("retrieval_documents", "retrieval_embeddings", "source_states", "candidates", "exclusions", "memories")}
    store._db.execute("CREATE TRIGGER reject_projection_delete BEFORE DELETE ON retrieval_documents BEGIN SELECT RAISE(ABORT,'synthetic'); END")
    with pytest.raises(sqlite3.IntegrityError):
        if mutation == "source-change": change(m, action="withdraw", formation=True)
        elif mutation == "exclusion": c.exclude_sources(ACCESS, "stream", [A])
        else: store.correct(ACCESS, memory.memory_id, 1, operation_id="correct", item_id="one", text="replacement", mode="error", now_ms=3)
    for table, rows in before.items():
        assert [tuple(row) for row in store._db.execute("SELECT * FROM " + table)] == rows
    assert r.detail(ACCESS, original).text == "first evidence" and r.detail(ACCESS, candidate_ref).state == "pending"
    assert store._db.execute("SELECT count(*) FROM retrieval_fts WHERE retrieval_fts MATCH 'evidence'").fetchone()[0] == 1


def test_physical_purge_removes_original_candidate_terms_and_vector_bytes(setup):
    store, m, c, r = setup
    marker = "uniquesyntheticpurgewordqzx"
    candidate = pending(m, c, sources={A: marker}, text=marker + "pending")
    r.materialize_candidates(ACCESS, [candidate])
    r.materialize_source(ACCESS, m.lookup_input(ACCESS, "stream", A), marker)
    class Unique(SyntheticEmbedder):
        dimensions = 7
        def vector(self, text): return [1, 2, 3, 5, 7, 11, 13]
    store.configure_embedder(Unique())
    r.run_index_batch()
    vector = store._db.execute("SELECT vector FROM retrieval_embeddings LIMIT 1").fetchone()[0]
    db_path = Path(store._db.execute("PRAGMA database_list").fetchone()[2])
    def managed_bytes():
        return b"".join(path.read_bytes() for path in (db_path, Path(str(db_path)+"-wal"), Path(str(db_path)+"-shm")) if path.exists())
    before = managed_bytes()
    assert marker.encode() in before and (marker+"pending").encode() in before and vector in before
    c.exclude_sources(ACCESS, "stream", [A])
    assert counts(store) == (0, 0) and store.cleanup()
    after = managed_bytes()
    assert marker.encode() not in after and (marker+"pending").encode() not in after and vector not in after
    assert not store._db.execute("SELECT 1 FROM retrieval_fts WHERE retrieval_fts MATCH ?", (marker,)).fetchone()
    assert store._db.execute("SELECT fingerprint FROM candidate_submissions").fetchone()[0] is None


def test_cleanup_busy_is_visible_and_recovers_on_reopen(tmp_path):
    path = tmp_path / "busy.sqlite"
    store = MemoryStore(path, embedder=SyntheticEmbedder())
    m, c, r = Maintenance(store), Candidates(store), Retrieval(store)
    m.register_stream(ACCESS, "stream", SCOPE)
    cache(m, r, "unique original before busy")
    r.run_index_batch()
    reader = sqlite3.connect(path)
    reader.execute("BEGIN")
    reader.execute("SELECT * FROM retrieval_documents").fetchall()
    store._db.execute("PRAGMA busy_timeout=10")
    change(m, action="withdraw")
    assert not r.lookup_sources(ACCESS, "unique").items and store.status(ACCESS).cleanup_pending
    assert not store.cleanup()
    store.close()
    reader.close()
    with MemoryStore(path) as reopened:
        assert not reopened.status(ACCESS).cleanup_pending
        assert counts(reopened) == (0, 0)


def schema4_database(path):
    """Populate the exact captured schema4, without current-schema relabeling."""
    sql = (Path(__file__).parent / "fixtures/schema-4.sql").read_text(encoding="utf-8")
    with sqlite3.connect(path) as db:
        db.executescript(sql)
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("INSERT INTO source_streams VALUES('stream','character',?,?,NULL,2)", (ACCESS.user_id, ACCESS.character_id))
        for position, source in enumerate((A, B), 1):
            db.execute("INSERT INTO source_states VALUES(?,?,'stream',1,'upsert',1,'policy',7,?)", (source.namespace, source.record_key, position))
            db.execute("INSERT INTO source_changes VALUES('stream',?,?,?,1,'upsert',1,'policy',7,?)", (position, source.namespace, source.record_key, position))
        db.execute("INSERT INTO maintenance_budgets VALUES('window',0,10000,20,1000,1000,1000)")
        db.execute("UPDATE maintenance_clock SET last_reservation_ms=10")
        db.execute("INSERT INTO formation_tasks VALUES('done','stream','pipeline',0,2,'done',3,'attempt')")
        db.execute("INSERT INTO formation_cursors VALUES('stream','pipeline',2)")
        for ordinal, source in enumerate((A, B)):
            db.execute("INSERT INTO formation_inputs VALUES('done',?,?,?,1,?,'policy',7)", (ordinal, source.namespace, source.record_key, ordinal+1))
            db.execute("INSERT INTO formation_processed_sources VALUES('stream','pipeline',?,?,?)", (source.namespace, source.record_key, ordinal+1))
        db.execute("INSERT INTO formation_attempts VALUES('attempt','done','key','window',10,5,2,7,3,1,'candidates',10)")
        db.execute("INSERT INTO candidate_submissions VALUES('attempt','synthetic-content-fingerprint')")
        db.execute("INSERT INTO candidates VALUES('pending','done','attempt','one','待审 unicode body','hypothesis','condition',11,1,'pending',NULL,'pending')")
        db.execute("INSERT INTO candidates VALUES('invalid','done','attempt','two',NULL,'fact',NULL,11,2,'invalidated','source_excluded','inactive')")
        for name in ("pending", "invalid"):
            db.execute("INSERT INTO candidate_evidence VALUES(?,0,'support',0,?,?,1,0,4)", (name, A.namespace, A.record_key))
        db.execute("INSERT INTO memories VALUES('saved','saved',?,'character',?,NULL,'independent M1','fact',NULL,'active',NULL,NULL,1,1,1,'pending',NULL,NULL)", (ACCESS.user_id, ACCESS.character_id))
        tables = ("source_streams", "source_states", "source_changes", "formation_tasks", "formation_cursors", "formation_inputs", "formation_processed_sources", "maintenance_budgets", "maintenance_clock", "formation_attempts", "candidate_submissions", "candidates", "candidate_evidence", "memories")
        return {table: db.execute("SELECT * FROM " + table).fetchall() for table in tables}


def test_real_schema4_migration_preserves_graph_budgets_bodies_versions_and_defaults_lookup_off(tmp_path):
    path = tmp_path / "schema4.sqlite"
    before = schema4_database(path)
    with MemoryStore(path) as store:
        assert store._db.execute("SELECT schema_version FROM store_state").fetchone()[0] == 20
        for table, rows in before.items():
            expected = [(*row, 0, 0) for row in rows] if table in ("source_states", "source_changes") else [(*row, "explicit", None, 3, None, None) for row in rows] if table == "memories" else rows
            if table == "formation_inputs": expected = [(*row, "incremental") for row in expected]
            if table == "formation_tasks": expected = [(*row, "warm", 0) for row in expected]
            if table == "formation_attempts": expected = [(*row, None) for row in expected]
            assert [tuple(row) for row in store._db.execute("SELECT * FROM " + table)] == schema19_rows(table, expected)
        assert not store._db.execute("PRAGMA foreign_key_check").fetchall()
        assert not store._db.execute("SELECT 1 FROM sqlite_master WHERE name LIKE '%_v4'").fetchall()
        r, c = Retrieval(store), Candidates(store)
        assert r.coverage(ACCESS, target_kind="source").eligible_targets == 0
        ref = r.materialize_candidates(ACCESS, [CandidateReference("pending", 1)])[0]
        assert r.detail(ACCESS, ref).text == "待审 unicode body" and c.detail(ACCESS, "pending").index_state == "ready"
        assert Maintenance(store).budget_status("window").usage == Usage(7, 3, 1)
        assert store.detail(ACCESS, "saved").memory.text == "independent M1"


@pytest.mark.parametrize("version", [1, 2, 3, 4])
@pytest.mark.parametrize("fault", ["schema", "copy"])
def test_real_historical_migration_fault_is_atomic(tmp_path, monkeypatch, version, fault):
    from eidema import store as module
    from test_maintenance import create_old_database, create_real_schema3_ledger
    path = tmp_path / f"schema{version}-fault.sqlite"
    if version == 4: before = schema4_database(path)
    elif version == 3: before = create_real_schema3_ledger(path)
    else: before = create_old_database(path, version)
    real_files = module.files
    class Broken:
        def joinpath(self, name): return self
        def read_text(self, **kwargs):
            schema = real_files("eidema").joinpath("schema.sql").read_text(**kwargs)
            if fault == "copy" and version == 4:
                return schema + "\nCREATE TRIGGER fail_copy BEFORE INSERT ON candidates BEGIN SELECT RAISE(ABORT,'synthetic'); END;"
            if fault == "copy" and version == 3:
                return schema + "\nCREATE TRIGGER fail_copy BEFORE INSERT ON formation_attempts BEGIN SELECT RAISE(ABORT,'synthetic'); END;"
            return schema + "\nINVALID SYNTHETIC SQL;"
    monkeypatch.setattr(module, "files", lambda package: Broken())
    with pytest.raises(sqlite3.DatabaseError):
        MemoryStore(path)
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT schema_version FROM store_state").fetchone()[0] == version
        for table, rows in before.items():
            assert db.execute("SELECT * FROM " + table).fetchall() == rows
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name IN ('retrieval_documents','retrieval_fts','retrieval_embeddings','candidates_v4','candidate_evidence_v4','formation_attempts_v3')").fetchall()
        if version >= 3:
            assert "lookup_allowed" not in {row[1] for row in db.execute("PRAGMA table_info(source_states)")}
        assert not db.execute("PRAGMA foreign_key_check").fetchall()
    monkeypatch.setattr(module, "files", real_files)
    with MemoryStore(path) as store:
        assert store._db.execute("SELECT schema_version FROM store_state").fetchone()[0] == 20
        assert not store._db.execute("SELECT 1 FROM source_states WHERE lookup_allowed<>0").fetchone()
        assert not store._db.execute("PRAGMA foreign_key_check").fetchall()


def test_public_projection_identity_does_not_collide_across_independent_stores():
    refs = []
    stores = [MemoryStore(":memory:"), MemoryStore(":memory:")]
    try:
        for number, store in enumerate(stores):
            m, r = Maintenance(store), Retrieval(store)
            m.register_stream(ACCESS, "stream", SCOPE)
            _, ref = cache(m, r, "alpha" if number == 0 else "beta", A if number == 0 else B)
            refs.append(ref)
            assert store._db.execute("SELECT document_id,target_version FROM retrieval_documents").fetchone()[:] == (1, 1)
        assert refs[0] != refs[1]
        for store, foreign in zip(stores, reversed(refs)):
            r = Retrieval(store)
            with pytest.raises(MemoryNotFound):
                r.detail(ACCESS, foreign)
            assert not r.revalidate_sources(ACCESS, [foreign]).items
    finally:
        for store in stores:
            store.close()


def test_absent_model_reopen_and_same_version_preheat_reuse_persistent_vectors(tmp_path):
    path = tmp_path / "cache.sqlite"
    with MemoryStore(path, embedder=SyntheticEmbedder()) as store:
        m, r = Maintenance(store), Retrieval(store)
        m.register_stream(ACCESS, "stream", SCOPE)
        cache(m, r, "日本語の面接")
        assert r.run_index_batch().indexed == 1
        before = [tuple(row) for row in store._db.execute("SELECT * FROM retrieval_embeddings")]
    class NoReembedding(SyntheticEmbedder):
        def embed_passages(self, texts):
            raise AssertionError("same configuration should reuse cache")
    with MemoryStore(path) as store:
        r = Retrieval(store)
        assert [tuple(row) for row in store._db.execute("SELECT * FROM retrieval_embeddings")] == before
        coverage = r.coverage(ACCESS, target_kind="source")
        assert coverage.semantic == "unavailable" and coverage.indexed_documents == 1 and coverage.pending_documents == 0
        store.configure_embedder(NoReembedding())
        assert r.run_index_batch().attempted == 0
        assert r.lookup_sources(ACCESS, "面试").items[0].semantic_score == pytest.approx(1)
        store.configure_embedder(NoReembedding())
        assert r.run_index_batch().attempted == 0
        assert [tuple(row) for row in store._db.execute("SELECT * FROM retrieval_embeddings")] == before
    with MemoryStore(path, embedder=NoReembedding()) as store:
        r = Retrieval(store)
        assert r.run_index_batch().attempted == 0 and r.lookup_sources(ACCESS, "面试").coverage.semantic == "ready"
        next_model = SyntheticEmbedder()
        next_model.version = "synthetic-real-version-change-v2"
        store.configure_embedder(next_model)
        assert counts(store) == (1, 0) and r.coverage(ACCESS, target_kind="source").pending_documents == 1
        assert r.run_index_batch().indexed == 1


def test_same_version_instance_swap_rejects_inflight_index_commit(setup, monkeypatch):
    store, m, _, r = setup
    cache(m, r)
    store.configure_embedder(SyntheticEmbedder())
    release = store._embedding_lock.release
    released = 0
    def swap_after_computation():
        nonlocal released
        release()
        released += 1
        if released == 2:  # split unit, then the completed passage unit
            store.configure_embedder(SyntheticEmbedder())
    monkeypatch.setattr(store._embedding_lock, "release", swap_after_computation)
    result = r.run_index_batch()
    assert result.stale == 1 and counts(store) == (1, 0)
    assert r.coverage(ACCESS, target_kind="source").pending_documents == 1


def test_failed_projection_does_not_silently_retry_after_same_model_restart(tmp_path):
    path = tmp_path / "failed.sqlite"
    class Fails(SyntheticEmbedder):
        def embed_passages(self, texts): raise RuntimeError("synthetic private body")
    with MemoryStore(path, embedder=Fails()) as store:
        m, r = Maintenance(store), Retrieval(store)
        m.register_stream(ACCESS, "stream", SCOPE)
        cache(m, r)
        assert r.run_index_batch().failed == 1
    with MemoryStore(path, embedder=SyntheticEmbedder()) as store:
        r = Retrieval(store)
        assert r.run_index_batch().attempted == 0
        assert r.coverage(ACCESS, target_kind="source").failed_documents == 1
        assert r.run_index_batch(retry_failed=True).indexed == 1


@pytest.mark.parametrize("kind", ["source", "candidate"])
def test_close_during_lexical_preparation_reports_store_closed(setup, monkeypatch, kind):
    from eidema import retrieval as module
    store, m, c, r = setup
    if kind == "source":
        change(m)
        token = m.lookup_input(ACCESS, "stream", A)
    else:
        candidate = pending(m, c)
    original = module._terms
    def close_during_prepare(text, **kwargs):
        store.close()
        return original(text, **kwargs)
    monkeypatch.setattr(module, "_terms", close_during_prepare)
    with pytest.raises(MemoryValidationError, match="store_closed"):
        if kind == "source": r.materialize_source(ACCESS, token, "synthetic")
        else: r.materialize_candidates(ACCESS, [candidate])


def test_no_scorable_vectors_or_zero_budget_does_not_invoke_query_model(setup):
    store, m, _, r = setup
    class Counting(SyntheticEmbedder):
        calls = 0
        def embed_query(self, query):
            self.calls += 1
            return super().embed_query(query)
    model = Counting()
    store.configure_embedder(model)
    assert not r.lookup_sources(ACCESS, "nonempty").items and model.calls == 0
    cache(m, r, "known lexical")
    pending_result = r.lookup_sources(ACCESS, "known")
    assert pending_result.items and pending_result.coverage.pending_documents == 1 and model.calls == 0
    assert r.run_index_batch().indexed == 1
    zero = r.lookup_sources(ACCESS, "known", max_vectors=0)
    assert zero.items and zero.coverage.vectors_omitted == 1 and zero.coverage.scan_limited and model.calls == 0
    assert not r.review_candidates(ACCESS, "known").items and model.calls == 0
    other = replace(ACCESS, character_id="other")
    assert not r.lookup_sources(other, "known").items and model.calls == 0
    ready = r.lookup_sources(ACCESS, "known")
    assert ready.items[0].semantic_score == pytest.approx(1) and model.calls == 1
