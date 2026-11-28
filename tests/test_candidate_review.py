from schema19_test_support import historical_rows, schema19_rows, reconstruct_historical
"""Explicit review contracts with synthetic data and zero external calls."""
from dataclasses import asdict, replace
from pathlib import Path
import json
import sqlite3
import struct
import threading

import pytest

from eidema import (
    AccessScope, MemoryScope, SourceSpan, MemoryStore, Maintenance, Candidates,
    CandidateDraft, EvidenceQuote, BudgetWindow, Usage, SourceChange, Retrieval,
    RecallReference, MemoryConflict, MemoryNotFound, MemoryValidationError,
)


ACCESS = AccessScope("synthetic-review-user", "character-a", "project-a")
SCOPE = MemoryScope("character", ACCESS.user_id, ACCESS.character_id)
A, B, C = (SourceSpan("synthetic-review", key, 1) for key in ("a", "b", "c"))
TEXTS = {A: "前文。甲は青い。後文。", B: "联合支持：乙喜欢茶。", C: "变化依据：今は日本語。"}
BODY = "他说：我使用蓝色盒子。日本語の条件付き記憶。"
CONDITION = "当且仅当面试前：日本語の場合。"


def open_setup(path, *, scope=SCOPE, access=ACCESS, embedder=None):
    store = MemoryStore(path, embedder=embedder)
    maintenance, candidates, retrieval = Maintenance(store), Candidates(store), Retrieval(store)
    maintenance.register_stream(access, "stream", scope)
    maintenance.configure_budget(BudgetWindow("window", 0, 10000, 100, Usage(100000, 100000, 100000)))
    return store, maintenance, candidates, retrieval


@pytest.fixture
def setup(tmp_path):
    parts = open_setup(tmp_path / "review.sqlite")
    try:
        yield parts
    finally:
        parts[0].close()


def feed(maintenance, source, *, access=ACCESS, action="upsert", allowed=True, policy="policy"):
    position = maintenance.progress(access, "stream", "pipeline").received_position + 1
    maintenance.append_changes(access, "stream", [SourceChange(position, source, action, allowed, policy, None, action == "upsert")])


def form(parts, *, access=ACCESS, joint=True, siblings=False):
    store, maintenance, candidates, retrieval = parts
    for source in TEXTS:
        feed(maintenance, source, access=access)
    task = maintenance.prepare(access, "stream", "pipeline")
    attempt = maintenance.reserve_attempt(access, task.task_id, reservation_key="one", window_id="window", reserved=Usage(10, 5, 2), now_ms=1).attempt
    first = CandidateDraft("one", BODY, "hypothesis", (EvidenceQuote(A, "甲は青い。"),) + ((EvidenceQuote(B, "乙喜欢茶。"),) if joint else ()), CONDITION,
                           (EvidenceQuote(C, "今は日本語。"),) if joint else ())
    drafts = [first]
    if siblings:
        drafts.append(CandidateDraft("two", "独立乙候选", "proposal", (EvidenceQuote(B, "乙喜欢茶。"),)))
    result = candidates.commit(access, attempt.attempt_id, drafts, canonical_texts=TEXTS, now_ms=2)
    return result, candidates.detail(access, result.candidates[0].candidate_id)


def accept(candidates, candidate, *, access=ACCESS, op="review", kind="preference", version=None):
    return candidates.accept(access, candidate.candidate_id, candidate.row_version if version is None else version,
                             operation_id=op, item_id="one", memory_kind=kind, now_ms=3)


def reject(candidates, candidate, *, access=ACCESS, op="review"):
    return candidates.reject(access, candidate.candidate_id, candidate.row_version,
                             operation_id=op, item_id="one", now_ms=3)


def sources(candidate):
    return {edge.source for edge in candidate.evidence}


def test_joint_accept_correct_forget_whole_lifecycle_and_unique_provenance(setup):
    store, maintenance, candidates, retrieval = setup
    submitted, candidate = form(setup)
    refs = retrieval.materialize_candidates(ACCESS, submitted.candidates)
    source_ref = retrieval.materialize_source(ACCESS, maintenance.lookup_input(ACCESS, "stream", A), TEXTS[A])
    before_budget = maintenance.budget_status("window")
    accepted = accept(candidates, candidate)
    assert accepted.status == "accepted" and not accepted.replayed
    assert json.loads(json.dumps(asdict(accepted)))["memory_id"] == accepted.memory_id
    item = store.detail(ACCESS, accepted.memory_id).memory
    assert (item.text, item.condition, item.kind, item.scope, item.source) == (BODY, CONDITION, "preference", SCOPE, None)
    assert item.source_candidate_id == candidate.candidate_id
    assert store.list_memories(ACCESS)[0].source_candidate_id == candidate.candidate_id
    reviewed = candidates.detail(ACCESS, candidate.candidate_id)
    assert (reviewed.state, reviewed.review_state, reviewed.reviewed_at_ms, reviewed.memory_id) == ("accepted", "accepted", 3, accepted.memory_id)
    assert reviewed.text is None and reviewed.condition is None and reviewed.invalid_reason is None
    assert reviewed.row_version == 2 and reviewed.evidence == candidate.evidence
    assert not candidates.list(ACCESS) and not retrieval.review_candidates(ACCESS, "蓝色").items
    assert len(store.recall(ACCESS, "蓝色", now_ms=4).candidates) == 1
    assert store._db.execute("SELECT candidate_id,namespace FROM origins").fetchone()[:] == (candidate.candidate_id, None)
    assert set(store._origin_sources(item.memory_id)) == sources(candidate)
    assert store._db.execute("SELECT fingerprint FROM candidate_submissions").fetchone()[0] is None
    assert candidates.commit(ACCESS, candidate.attempt_id, [], canonical_texts={}, now_ms=5).status == "retired"
    assert not retrieval.revalidate_candidates(ACCESS, refs).items
    assert retrieval.detail(ACCESS, source_ref).text == TEXTS[A]
    assert maintenance.budget_status("window") == before_budget
    preview = store.prepare_mutation(ACCESS, item.memory_id, 1, operation_id="correct", item_id="one", kind="correct")
    assert set(preview.source_spans) == sources(candidate)
    corrected = store.correct(ACCESS, item.memory_id, 1, operation_id="correct", item_id="one", text="用户修正后的独立记忆。", mode="error", now_ms=5)
    detail = store.detail(ACCESS, corrected.memory_id)
    assert detail.memory.source_candidate_id is None and detail.history[0].source_candidate_id == candidate.candidate_id
    assert {r.source for r in store.source_retirements(ACCESS)} == sources(candidate)
    for source in TEXTS:
        with pytest.raises(MemoryNotFound):
            maintenance.lookup_input(ACCESS, "stream", source)
    unrelated = SourceSpan("synthetic-review", "unrelated-after-correction", 1)
    feed(maintenance, unrelated)
    assert maintenance.lookup_input(ACCESS, "stream", unrelated).source == unrelated
    with pytest.raises(MemoryNotFound):
        retrieval.detail(ACCESS, source_ref)
    assert accept(candidates, candidate).memory_id == item.memory_id
    forget = store.preview_forget(ACCESS, corrected.memory_id, 1)
    assert set(forget.source_exclusions) == sources(candidate)
    store.forget(ACCESS, corrected.memory_id, 1, operation_id="forget", item_id="one", now_ms=6)
    assert not store.list_memories(ACCESS, include_history=True)
    assert accept(candidates, candidate).status == "retired"
    assert store.operation_status(ACCESS, operation_id="review", item_id="one").status == "retired"
    with pytest.raises(MemoryConflict):
        accept(candidates, candidate, op="different")
    with pytest.raises(MemoryConflict, match="operation_key_reused"):
        accept(candidates, candidate, kind="fact")


def test_reject_removes_only_one_review_projection_and_new_formation_is_possible(setup):
    store, maintenance, candidates, retrieval = setup
    submitted, candidate = form(setup, joint=False, siblings=True)
    refs = retrieval.materialize_candidates(ACCESS, submitted.candidates)
    original = retrieval.materialize_source(ACCESS, maintenance.lookup_input(ACCESS, "stream", A), TEXTS[A])
    result = reject(candidates, candidate)
    assert result.status == "rejected" and result.memory_id is None
    item = candidates.detail(ACCESS, candidate.candidate_id)
    assert item.state == item.review_state == "rejected" and item.text is None and item.condition is None
    assert reject(candidates, candidate).replayed
    assert store.operation_status(ACCESS, operation_id="review", item_id="one").status == "rejected"
    assert len(retrieval.revalidate_candidates(ACCESS, refs).items) == 1
    assert len(candidates.list(ACCESS)) == 1 and not store.list_memories(ACCESS)
    assert retrieval.detail(ACCESS, original).text == TEXTS[A] and not store.source_exclusions(ACCESS)
    assert candidates.commit(ACCESS, candidate.attempt_id, [], canonical_texts={}, now_ms=4).status == "retired"
    feed(maintenance, replace(A, revision=2))
    task = maintenance.prepare(ACCESS, "stream", "pipeline")
    attempt = maintenance.reserve_attempt(ACCESS, task.task_id, reservation_key="new", window_id="window", reserved=Usage(1, 1, 1), now_ms=4).attempt
    fresh = candidates.commit(ACCESS, attempt.attempt_id, [CandidateDraft("new", BODY, "hypothesis", (EvidenceQuote(replace(A, revision=2), "fresh"),))], canonical_texts={replace(A, revision=2): "fresh"}, now_ms=5)
    assert fresh.status == "committed" and fresh.candidates[0].candidate_id != candidate.candidate_id


@pytest.mark.parametrize("scope,allowed", [(SCOPE, False), (MemoryScope("project", ACCESS.user_id, ACCESS.character_id, ACCESS.project_id), False), (MemoryScope("shared", ACCESS.user_id), True)])
def test_scope_checked_before_and_after_forget(tmp_path, scope, allowed):
    parts = open_setup(tmp_path / "scope.sqlite", scope=scope)
    store, _, candidates, _ = parts
    try:
        _, candidate = form(parts)
        other = replace(ACCESS, character_id="character-b")
        if allowed:
            accepted = accept(candidates, candidate, access=other)
        else:
            with pytest.raises(MemoryNotFound):
                accept(candidates, candidate, access=other)
            accepted = accept(candidates, candidate)
        wrong = replace(ACCESS, user_id="wrong-user")
        assert store.operation_status(wrong, operation_id="review", item_id="one") is None
        with pytest.raises(MemoryNotFound):
            candidates.detail(wrong, candidate.candidate_id)
        store.forget(ACCESS, accepted.memory_id, 1, operation_id="forget", item_id="one", now_ms=5)
        if allowed:
            assert store.operation_status(other, operation_id="review", item_id="one").status == "retired"
        else:
            with pytest.raises(MemoryNotFound):
                store.operation_status(other, operation_id="review", item_id="one")
            with pytest.raises(MemoryNotFound):
                accept(candidates, candidate, access=other)
    finally:
        store.close()


@pytest.mark.parametrize("change", ["revision", "withdraw", "exclude", "privacy-unused"])
def test_source_change_before_accept_blocks_without_memory(setup, change):
    store, maintenance, candidates, _ = setup
    _, candidate = form(setup, joint=False)
    if change == "revision": feed(maintenance, replace(A, revision=2))
    elif change == "withdraw": feed(maintenance, A, action="withdraw", allowed=False)
    elif change == "exclude": candidates.exclude_sources(ACCESS, "stream", [A])
    else: feed(maintenance, B, allowed=False)
    with pytest.raises(MemoryConflict):
        accept(candidates, candidate)
    assert not store.list_memories(ACCESS)
    assert store.operation_status(ACCESS, operation_id="review", item_id="one") is None


def test_unrelated_revision_and_new_source_do_not_invalidate_independent_candidate(setup):
    store, maintenance, candidates, _ = setup
    submitted, first = form(setup, joint=False, siblings=True)
    second = candidates.detail(ACCESS, submitted.candidates[1].candidate_id)
    feed(maintenance, replace(A, revision=2))
    feed(maintenance, SourceSpan("synthetic-review", "unrelated", 1))
    assert candidates.detail(ACCESS, first.candidate_id).state == "invalidated"
    saved = accept(candidates, second)
    assert store.detail(ACCESS, saved.memory_id).memory.text == second.text


@pytest.mark.parametrize("change", ["revision", "withdraw", "revoke", "exclude"])
def test_explicit_save_survives_later_source_change(setup, change):
    store, maintenance, candidates, _ = setup
    submitted, candidate = form(setup, joint=False, siblings=True)
    saved = accept(candidates, candidate)
    if change == "revision": feed(maintenance, replace(A, revision=2))
    elif change == "withdraw": feed(maintenance, A, action="withdraw", allowed=False)
    elif change == "revoke": feed(maintenance, A, allowed=False)
    else: candidates.exclude_sources(ACCESS, "stream", [A])
    assert store.detail(ACCESS, saved.memory_id).memory.text == BODY
    assert len(store.recall(ACCESS, "蓝色", now_ms=4).candidates) == 1
    if change != "revision":
        assert not candidates.list(ACCESS)


def test_versions_keys_and_explicit_kind_have_no_automatic_mapping(setup):
    store, _, candidates, _ = setup
    submitted, candidate = form(setup, joint=False, siblings=True)
    for version in (0, True):
        with pytest.raises(MemoryValidationError): accept(candidates, candidate, version=version)
    with pytest.raises(MemoryConflict): accept(candidates, candidate, version=2)
    with pytest.raises(MemoryValidationError): accept(candidates, candidate, kind="hypothesis")
    accepted = accept(candidates, candidate, kind="event")
    assert store.detail(ACCESS, accepted.memory_id).memory.kind == "event"
    assert accept(candidates, candidate, kind="event").replayed
    second = candidates.detail(ACCESS, submitted.candidates[1].candidate_id)
    for action in (lambda: accept(candidates, candidate, kind="fact"), lambda: accept(candidates, second), lambda: reject(candidates, candidate),
                   lambda: store.remember(ACCESS, SCOPE, operation_id="review", item_id="one", text="other", now_ms=4)):
        with pytest.raises(MemoryConflict, match="operation_key_reused"): action()
    with pytest.raises(MemoryConflict): accept(candidates, candidate, op="new")


@pytest.mark.parametrize("table,event", [("memories", "INSERT"), ("receipts", "INSERT"), ("operations", "INSERT"), ("candidates", "UPDATE")])
def test_review_transaction_fault_rolls_back_everything(setup, table, event):
    store, maintenance, candidates, retrieval = setup
    submitted, candidate = form(setup)
    refs = retrieval.materialize_candidates(ACCESS, submitted.candidates)
    seq = store.status(ACCESS).change_seq
    budget = maintenance.budget_status("window")
    store._db.execute(f"CREATE TRIGGER synthetic_fault BEFORE {event} ON {table} BEGIN SELECT RAISE(ABORT,'synthetic'); END")
    with pytest.raises(sqlite3.IntegrityError): accept(candidates, candidate)
    assert store.status(ACCESS).change_seq == seq
    assert maintenance.budget_status("window") == budget
    assert candidates.detail(ACCESS, candidate.candidate_id).state == "pending"
    assert len(retrieval.revalidate_candidates(ACCESS, refs).items) == 1
    assert not store.list_memories(ACCESS)
    for name in ("memories", "receipts", "origins", "search_documents", "operations"):
        assert store._db.execute("SELECT count(*) FROM " + name).fetchone()[0] == 0
    assert store._db.execute("SELECT fingerprint FROM candidate_submissions").fetchone()[0] is not None


def test_joint_overlap_confirmation_and_hidden_scope_fail_closed(setup):
    store, _, candidates, _ = setup
    _, candidate = form(setup)
    accepted = accept(candidates, candidate)
    source_b = next(edge.source for edge in candidate.evidence if edge.source.record_key == "b")
    other = store.remember(ACCESS, SCOPE, operation_id="other", item_id="one", text="overlapping explicit", now_ms=4, source=source_b)
    independent = store.remember(ACCESS, SCOPE, operation_id="other", item_id="two", text="independent explicit", now_ms=4, source=SourceSpan("synthetic-review", "unrelated", 1))
    preview = store.preview_forget(ACCESS, accepted.memory_id, 1)
    assert {target.memory_id for target in preview.targets} == {accepted.memory_id, other.memory_id}
    with pytest.raises(MemoryConflict, match="confirmation_required"):
        store.forget(ACCESS, accepted.memory_id, 1, operation_id="forget", item_id="one", now_ms=5)
    hidden = replace(ACCESS, character_id="hidden")
    hidden_saved = store.remember(hidden, MemoryScope("character", ACCESS.user_id, "hidden"), operation_id="hidden", item_id="one", text="hidden overlap", now_ms=4, source=source_b)
    with pytest.raises(MemoryConflict, match="scope_unavailable"):
        store.preview_forget(ACCESS, accepted.memory_id, 1)
    assert store.detail(hidden, hidden_saved.memory_id).memory.state == "active"
    assert store.detail(ACCESS, independent.memory_id).memory.state == "active"


def test_outputs_are_directional_and_other_evidence_is_not_inherited(setup):
    store, maintenance, candidates, retrieval = setup
    _, candidate = form(setup, joint=False)
    accepted = accept(candidates, candidate)
    preserved = [retrieval.materialize_source(ACCESS, maintenance.lookup_input(ACCESS, "stream", source), TEXTS[source]) for source in (B, C)]
    independent = store.remember(ACCESS, SCOPE, operation_id="other", item_id="one", text="co-used independent memory", now_ms=4, source=B)
    output = SourceSpan("synthetic-review", "output", 1)
    store.register_recall_use(ACCESS, (RecallReference(accepted.memory_id, 1), RecallReference(independent.memory_id, 1)), source=output, now_ms=5)
    derivative = store.remember(ACCESS, SCOPE, operation_id="other", item_id="two", text="saved from output", now_ms=6, source=output)
    preview = store.preview_forget(ACCESS, accepted.memory_id, 1)
    assert {target.memory_id for target in preview.targets} == {accepted.memory_id, derivative.memory_id}
    assert B not in preview.source_exclusions and C not in preview.source_exclusions
    store.forget(ACCESS, accepted.memory_id, 1, operation_id="forget", item_id="one", now_ms=7, confirmed_targets=preview.targets)
    assert store.detail(ACCESS, independent.memory_id).memory.state == "active"
    assert [retrieval.detail(ACCESS, ref).text for ref in preserved] == [TEXTS[B], TEXTS[C]]


def test_reopen_reconciles_review_and_retired_receipts(tmp_path):
    path = tmp_path / "restart.sqlite"
    parts = open_setup(path)
    _, candidate = form(parts)
    accepted = accept(parts[2], candidate)
    parts[0].close()
    with MemoryStore(path) as store:
        assert store.operation_status(ACCESS, operation_id="review", item_id="one").memory_id == accepted.memory_id
        assert Candidates(store).detail(ACCESS, candidate.candidate_id).review_state == "accepted"
        assert accept(Candidates(store), candidate).replayed
        store.forget(ACCESS, accepted.memory_id, 1, operation_id="forget", item_id="one", now_ms=5)
    with MemoryStore(path) as store:
        assert accept(Candidates(store), candidate).status == "retired"
        assert not store.list_memories(ACCESS)


@pytest.mark.parametrize("decision", ["accept", "reject"])
def test_project_scope_positive_and_negative_and_review_receipt(setup, decision):
    store, maintenance, candidates, _ = setup
    project = MemoryScope("project", ACCESS.user_id, ACCESS.character_id, ACCESS.project_id)
    # A separate registered binding has the same immutable scope semantics.
    maintenance.register_stream(ACCESS, "project-stream", project)
    source = SourceSpan("synthetic-review", "project-source", 1)
    maintenance.append_changes(ACCESS, "project-stream", [SourceChange(1, source, "upsert", True, "policy")])
    task = maintenance.prepare(ACCESS, "project-stream", "pipeline")
    attempt = maintenance.reserve_attempt(ACCESS, task.task_id, reservation_key="one", window_id="window", reserved=Usage(1, 1, 1), now_ms=1).attempt
    ref = candidates.commit(ACCESS, attempt.attempt_id, [CandidateDraft("one", BODY, "proposal", (EvidenceQuote(source, "project evidence"),))], canonical_texts={source: "project evidence"}, now_ms=2).candidates[0]
    candidate = candidates.detail(ACCESS, ref.candidate_id)
    wrong = replace(ACCESS, project_id="other-project")
    with pytest.raises(MemoryNotFound): (accept if decision == "accept" else reject)(candidates, candidate, access=wrong)
    result = (accept if decision == "accept" else reject)(candidates, candidate)
    with pytest.raises(MemoryNotFound): store.operation_status(wrong, operation_id="review", item_id="one")
    assert candidates.detail(ACCESS, candidate.candidate_id).scope == project
    if result.memory_id:
        assert store.detail(ACCESS, result.memory_id).memory.scope == project


@pytest.mark.parametrize("first", ["accept", "withdraw"])
def test_synchronized_accept_withdraw_linearizes_at_single_owner(setup, monkeypatch, first):
    import eidema.candidates as module
    store, maintenance, candidates, _ = setup
    _, candidate = form(setup)
    entered, release, second_started = threading.Event(), threading.Event(), threading.Event()
    results, errors = [], []
    if first == "accept":
        original = candidates._review_eligible
        def pause(*args):
            entered.set()
            assert release.wait(10)
            return original(*args)
        monkeypatch.setattr(candidates, "_review_eligible", pause)
    else:
        original = module._invalidate_source_change
        def pause(*args):
            original(*args)
            entered.set()
            assert release.wait(10)
        monkeypatch.setattr(module, "_invalidate_source_change", pause)
    def review():
        try: results.append(accept(candidates, candidate))
        except BaseException as exc: errors.append(exc)
    def withdraw():
        try: feed(maintenance, A, action="withdraw", allowed=False)
        except BaseException as exc: errors.append(exc)
    initial = threading.Thread(target=review if first == "accept" else withdraw)
    def second():
        second_started.set()
        (withdraw if first == "accept" else review)()
    following = threading.Thread(target=second)
    initial.start()
    assert entered.wait(5)
    following.start()
    assert second_started.wait(5)
    release.set()
    initial.join(10)
    following.join(10)
    assert not initial.is_alive() and not following.is_alive()
    if first == "accept":
        assert len(results) == 1 and not errors
        assert store.detail(ACCESS, results[0].memory_id).memory.text == BODY
        assert candidates.detail(ACCESS, candidate.candidate_id).state == "accepted"
    else:
        assert not results and len(errors) == 1 and isinstance(errors[0], MemoryConflict)
        assert not store.list_memories(ACCESS)


class BlockingEmbedder:
    version = "synthetic-review-vector"
    dimensions = 2
    def __init__(self):
        self.started, self.finish = threading.Event(), threading.Event()
    def split_passage(self, text): return [text]
    def embed_passages(self, texts):
        self.started.set()
        assert self.finish.wait(10)
        return [[1.0, 0.0] for _ in texts]
    def embed_query(self, query): return [1.0, 0.0]


@pytest.mark.parametrize("decision", ["accept", "reject"])
def test_late_review_vector_cannot_revive_terminal_candidate(tmp_path, decision):
    embedder = BlockingEmbedder()
    parts = open_setup(tmp_path / "late.sqlite", embedder=embedder)
    store, _, candidates, retrieval = parts
    try:
        submitted, candidate = form(parts)
        refs = retrieval.materialize_candidates(ACCESS, submitted.candidates)
        result, errors = [], []
        def index():
            try: result.append(retrieval.run_index_batch())
            except BaseException as exc: errors.append(exc)
        thread = threading.Thread(target=index)
        thread.start()
        assert embedder.started.wait(5)
        (accept if decision == "accept" else reject)(candidates, candidate)
        embedder.finish.set()
        thread.join(10)
        assert not thread.is_alive() and not errors and result[0].stale == 1
        assert not retrieval.revalidate_candidates(ACCESS, refs).items
        assert store._db.execute("SELECT count(*) FROM retrieval_embeddings").fetchone()[0] == 0
    finally:
        embedder.finish.set()
        store.close()


@pytest.mark.parametrize("decision", ["accept", "reject"])
def test_two_concurrent_reviews_save_at_most_once(setup, decision):
    store, _, candidates, _ = setup
    _, candidate = form(setup)
    barrier = threading.Barrier(3)
    results, errors = [], []
    def review(op):
        barrier.wait()
        try: results.append((accept if decision == "accept" else reject)(candidates, candidate, op=op))
        except MemoryConflict as exc: errors.append(exc)
    threads = [threading.Thread(target=review, args=(str(index),)) for index in range(2)]
    for thread in threads: thread.start()
    barrier.wait()
    for thread in threads: thread.join(10)
    assert len(results) == len(errors) == 1
    assert len(store.list_memories(ACCESS)) == (1 if decision == "accept" else 0)


def test_managed_cleanup_erases_all_content_and_recovers_busy_checkpoint(tmp_path):
    path = tmp_path / "cleanup.sqlite"
    parts = open_setup(path)
    store, maintenance, candidates, retrieval = parts
    submitted, candidate = form(parts)
    submission_hash = store._db.execute("SELECT fingerprint FROM candidate_submissions").fetchone()[0].encode()
    refs = retrieval.materialize_candidates(ACCESS, submitted.candidates)
    for source, text in TEXTS.items():
        retrieval.materialize_source(ACCESS, maintenance.lookup_input(ACCESS, "stream", source), text)
    # Deterministic vector sentinel, not model quality evidence.
    vector = struct.pack("2f", 0.123456, 0.654321)
    for row in store._db.execute("SELECT document_id FROM retrieval_documents").fetchall():
        store._db.execute("INSERT INTO retrieval_embeddings VALUES(?,'synthetic',0,2,?)", (row[0], vector))
    reader = sqlite3.connect(path)
    reader.execute("BEGIN")
    reader.execute("SELECT * FROM candidates").fetchall()
    try:
        accepted = accept(candidates, candidate)
        store._db.execute("INSERT INTO embeddings VALUES(?,1,'synthetic',0,2,?)", (accepted.memory_id, vector))
        store.forget(ACCESS, accepted.memory_id, 1, operation_id="forget", item_id="one", now_ms=5)
        assert store.status(ACCESS).cleanup_pending and not store.cleanup()
        assert not store.list_memories(ACCESS) and not retrieval.revalidate_candidates(ACCESS, refs).items
        store.close()
    finally:
        reader.close()
    with MemoryStore(path) as reopened:
        assert not reopened.status(ACCESS).cleanup_pending
        assert Candidates(reopened).detail(ACCESS, candidate.candidate_id).review_state == "accepted"
        assert reopened._db.execute("SELECT count(*) FROM retrieval_documents").fetchone()[0] == 0
    payload = path.read_bytes() + (Path(str(path) + "-wal").read_bytes() if Path(str(path) + "-wal").exists() else b"")
    for text in (BODY, CONDITION, *TEXTS.values(), "蓝色", "面试", "日本語"):
        assert text.encode() not in payload
    assert submission_hash not in payload and vector not in payload


def schema5_database(path):
    """The exact captured baseline schema, populated without version relabeling."""
    from test_retrieval import schema4_database
    # Populate common historical rows, then copy into the real schema5's tables.
    old = path.with_suffix(".schema4")
    before = schema4_database(old)
    with sqlite3.connect(path) as db:
        db.executescript((Path(__file__).parent / "fixtures/schema-5.sql").read_text(encoding="utf-8"))
        for table, rows in before.items():
            for row in rows:
                if table in ("source_states", "source_changes"): row = (*row, 1)
                if table == "maintenance_clock":
                    db.execute("UPDATE maintenance_clock SET last_reservation_ms=?", (row[1],))
                else:
                    db.execute("INSERT INTO " + table + " VALUES(" + ",".join("?" for _ in row) + ")", row)
        db.execute("INSERT INTO origins VALUES('saved','synthetic-host','a',1,0,4)")
        db.execute("INSERT INTO receipts VALUES('saved','synthetic independent receipt')")
        db.execute("INSERT INTO operations VALUES('synthetic-user','old','one','remember','saved','saved','synthetic-fingerprint')")
        db.execute("INSERT INTO retrieval_documents(document_id,document_key,target_kind,stream_id,namespace,record_key,revision,target_version,body,lexical_text,index_state,index_version,index_dimensions) VALUES(41,'source-uuid','source','stream','synthetic-host','a',1,1,'old original cache','old original cache','ready','synthetic',2)")
        db.execute("INSERT INTO retrieval_documents(document_id,document_key,target_kind,stream_id,candidate_id,target_version,body,condition_text,lexical_text,index_state,index_version,index_dimensions) VALUES(42,'candidate-uuid','candidate','stream','pending',1,'待审 unicode body','condition','unicode condition','ready','synthetic',2)")
        db.execute("UPDATE candidates SET index_state='ready' WHERE candidate_id='pending'")
        db.execute("INSERT INTO retrieval_embeddings VALUES(42,'synthetic',0,2,?)", (struct.pack("2f", 1, 0),))
        tables = [row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE '%fts%' AND name<>'store_state'")]
        return {table: db.execute("SELECT * FROM " + table).fetchall() for table in tables}


@pytest.mark.parametrize("fault", [None, "ddl", "copy"])
def test_real_schema5_migration_preserves_graph_identity_and_rolls_back_fault(tmp_path, monkeypatch, fault):
    from eidema import store as module
    path = tmp_path / "schema5.sqlite"
    before = schema5_database(path)
    real_files = module.files
    if fault:
        class Broken:
            def joinpath(self, name): return self
            def read_text(self, **kwargs):
                schema = real_files("eidema").joinpath("schema.sql").read_text(**kwargs)
                return schema + ("\nINVALID SYNTHETIC SQL;" if fault == "ddl" else "\nCREATE TRIGGER fail_copy BEFORE INSERT ON candidates BEGIN SELECT RAISE(ABORT,'synthetic'); END;")
        monkeypatch.setattr(module, "files", lambda package: Broken())
        with pytest.raises(sqlite3.DatabaseError): MemoryStore(path)
        with sqlite3.connect(path) as db:
            assert db.execute("SELECT schema_version FROM store_state").fetchone()[0] == 5
            for table, rows in before.items():
                assert db.execute("SELECT * FROM " + table).fetchall() == rows
            assert not db.execute("PRAGMA foreign_key_check").fetchall()
        monkeypatch.setattr(module, "files", real_files)
    with MemoryStore(path) as store:
        assert store._db.execute("SELECT schema_version FROM store_state").fetchone()[0] == 20
        assert store._db.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        for table, rows in before.items():
            expected = [(*row, None) for row in rows] if table == "origins" else [(*row, None, None) for row in rows] if table == "operations" else rows
            if table == "memories": expected = [(*row, "explicit", None, 3, None, None) for row in expected]
            if table in ("source_states", "source_changes"): expected = [(*row, 0) for row in expected]
            if table == "formation_inputs": expected = [(*row, "incremental") for row in expected]
            if table == "formation_tasks": expected = [(*row, "warm", 0) for row in expected]
            if table == "formation_attempts": expected = [(*row, None) for row in expected]
            assert [tuple(row) for row in store._db.execute("SELECT * FROM " + table)] == schema19_rows(table, expected)
        assert not store._db.execute("PRAGMA foreign_key_check").fetchall()
        assert store._db.execute("SELECT count(*) FROM retrieval_fts WHERE retrieval_fts MATCH 'unicode'").fetchone()[0] == 1
        # The rebuilt authority still purges the exact old UUID projection.
        access = AccessScope("synthetic-user", "character-a", "project-a")
        Candidates(store).reject(access, "pending", 1, operation_id="new-review", item_id="one", now_ms=12)
        assert not store._db.execute("SELECT 1 FROM retrieval_documents WHERE document_key='candidate-uuid'").fetchone()
        assert store._db.execute("SELECT 1 FROM retrieval_documents WHERE document_key='source-uuid'").fetchone()
