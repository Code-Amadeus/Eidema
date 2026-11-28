"""Synthetic atomic proposal/purge contracts. No model or real Host data."""
from dataclasses import replace
from pathlib import Path
import sqlite3
import subprocess
import sys
import json
import os

import pytest
import eidema
from eidema import (
    AccessScope, MemoryScope, SourceSpan, MemoryStore, MemoryConflict, MemoryNotFound,
    MemoryValidationError, Maintenance, SourceChange, Usage, BudgetWindow,
    Candidates, CandidateDraft, EvidenceQuote,
)


ACCESS = AccessScope("synthetic-user", "character-a", "project-a")
SCOPE = MemoryScope("character", ACCESS.user_id, ACCESS.character_id)
A = SourceSpan("synthetic-host", "a", 1)
B = SourceSpan("synthetic-host", "b", 1)
C = SourceSpan("synthetic-host", "c", 1)
TEXTS = {A: "前文😀甲は青い。後半は別の話。", B: "中文乙支持第二项。", C: "Only the independent third source."}


@pytest.fixture
def setup(tmp_path):
    with MemoryStore(tmp_path / "memory.sqlite") as store:
        maintenance = Maintenance(store)
        candidates = Candidates(store)
        maintenance.register_stream(ACCESS, "stream", SCOPE)
        maintenance.configure_budget(BudgetWindow("window", 0, 10000, 100, Usage(100000, 10000, 10000)))
        yield store, maintenance, candidates


def feed(position, source, *, action="upsert", allowed=True, policy="policy-1", recorded=None):
    return SourceChange(position, source, action, allowed, policy, recorded)


def prepare(maintenance, *, sources=(A, B), stream="stream", pipeline="pipeline-1", attempts=1):
    maintenance.append_changes(ACCESS, stream, [feed(index + 1, source) for index, source in enumerate(sources)])
    task = maintenance.prepare(ACCESS, stream, pipeline, max_attempts=attempts)
    attempt = maintenance.reserve_attempt(ACCESS, task.task_id, reservation_key="first", window_id="window", reserved=Usage(100, 20, 5), now_ms=100).attempt
    return task, attempt


def drafts():
    return (CandidateDraft("one", "待审：甲は青い😀", "hypothesis", (EvidenceQuote(A, "甲は青い。"),), condition="when relevant"),
            CandidateDraft("two", "待审：乙支持第二项", "proposal", (EvidenceQuote(B, "乙支持第二项"),)))


def commit(candidates, attempt, items=None, *, texts=None, actual=None, now=200):
    return candidates.commit(ACCESS, attempt.attempt_id, drafts() if items is None else items,
                             canonical_texts={A: TEXTS[A], B: TEXTS[B]} if texts is None else texts, now_ms=now, actual=actual)


def body_states(candidates, result):
    return [candidates.detail(ACCESS, reference.candidate_id) for reference in result.candidates]


def test_two_candidate_atomic_commit_is_pending_separate_from_m1(setup):
    store, maintenance, candidates = setup
    task, attempt = prepare(maintenance)
    result = commit(candidates, attempt, texts={A: TEXTS[A], B: TEXTS[B]})
    assert result.status == "committed" and not result.replayed and len(result.candidates) == 2
    assert result.attempt.outcome == "candidates" and result.attempt.actual is None
    assert result.budget.usage == Usage(100, 20, 5)
    assert maintenance.task(ACCESS, task.task_id).state == "done"
    assert maintenance.progress(ACCESS, "stream", "pipeline-1").processed_position == 2
    items = body_states(candidates, result)
    assert [item.text for item in items] == [draft.text for draft in drafts()]
    assert all(item.scope == SCOPE and item.review_state == "pending" and item.index_state == "pending" for item in items)
    assert candidates.pending_index(ACCESS) == tuple(sorted(result.candidates, key=lambda reference: (candidates.detail(ACCESS, reference.candidate_id).created_at_ms, reference.candidate_id)))
    assert store.list_memories(ACCESS) == () and not store.recall(ACCESS, "待审", now_ms=300).candidates
    assert store._db.execute("SELECT count(*) FROM search_documents").fetchone()[0] == 0
    assert store._db.execute("SELECT count(*) FROM embeddings").fetchone()[0] == 0
    edge = items[0].evidence[0]
    assert edge.source.start_cp == 3 and edge.source.end_cp == 8
    assert TEXTS[A][edge.source.start_cp:edge.source.end_cp] == "甲は青い。"


def test_same_quote_can_have_two_roles_and_nested_support_is_legal(setup):
    _, maintenance, candidates = setup
    _, attempt = prepare(maintenance, sources=(A,))
    quotation = EvidenceQuote(A, "甲は青い。")
    draft = CandidateDraft("shared", "pending proposal", "instruction", (quotation, EvidenceQuote(A, "甲は青い")), transitions=(quotation,))
    result = commit(candidates, attempt, (draft,), texts={A: TEXTS[A]})
    item = body_states(candidates, result)[0]
    assert [edge.role for edge in item.evidence] == ["support", "support", "transition"]
    assert item.evidence[0].source == item.evidence[2].source
    assert {edge.group for edge in item.evidence} == {0}


@pytest.mark.parametrize("invalid", ["empty", "duplicate-item", "no-support", "missing-text", "unseen-source", "partial-source", "missing-quote", "nonunique-quote", "overlapping-occurrences", "bad-condition", "bad-kind", "too-many", "total-body", "canonical-limit", "evidence-limit", "quote-limit"])
def test_structural_rejection_is_whole_batch_and_known_usage_still_charged(setup, invalid):
    store, maintenance, candidates = setup
    task, attempt = prepare(maintenance)
    items = drafts()
    texts = {A: TEXTS[A], B: TEXTS[B]}
    if invalid == "empty": items = ()
    elif invalid == "duplicate-item": items = (items[0], replace(items[1], item_key="one"))
    elif invalid == "no-support": items = (items[0], replace(items[1], supports=()))
    elif invalid == "missing-text": del texts[B]
    elif invalid == "unseen-source": items = (items[0], replace(items[1], supports=(EvidenceQuote(C, "third"),)))
    elif invalid == "partial-source": items = (replace(items[0], supports=(EvidenceQuote(replace(A, start_cp=0, end_cp=1), "前"),)),)
    elif invalid == "missing-quote": items = (replace(items[0], supports=(EvidenceQuote(A, "never present"),)),)
    elif invalid == "nonunique-quote": texts[A] = "甲は青い。甲は青い。"
    elif invalid == "overlapping-occurrences":
        texts[A] = "aaa"
        items = (replace(items[0], supports=(EvidenceQuote(A, "aa"),)),)
    elif invalid == "bad-condition": items = (replace(items[0], condition="x" * 4097),)
    elif invalid == "bad-kind": items = (replace(items[0], kind="adopted-fact"),)
    elif invalid == "too-many": items = tuple(replace(items[0], item_key=str(index)) for index in range(65))
    elif invalid == "total-body": items = tuple(replace(items[0], item_key=str(index), text="x" * 30000) for index in range(5))
    elif invalid == "canonical-limit": texts[A] = "x" * 1_000_001
    elif invalid == "evidence-limit":
        texts[A] = " ".join(f"unique-{index:03d}!" for index in range(257))
        items = (replace(items[0], supports=tuple(EvidenceQuote(A, f"unique-{index:03d}!") for index in range(257))),)
    elif invalid == "quote-limit":
        quotes = [str(index) + "x" * 29999 for index in range(5)]
        texts[A] = " ".join(quotes)
        items = (replace(items[0], supports=tuple(EvidenceQuote(A, quote) for quote in quotes)),)
    with pytest.raises(MemoryValidationError) as caught:
        commit(candidates, attempt, items, texts=texts, actual=Usage(7, 3, 1))
    assert "待审" not in str(caught.value) and "never present" not in str(caught.value)
    assert not candidates.list(ACCESS) and not candidates.pending_index(ACCESS)
    assert store._db.execute("SELECT count(*) FROM candidate_submissions").fetchone()[0] == 0
    assert maintenance.progress(ACCESS, "stream", "pipeline-1").processed_position == 0
    assert maintenance.task(ACCESS, task.task_id).state == "reserved"
    assert maintenance.budget_status("window").usage == Usage(7, 3, 1)


def test_candidate_scope_cannot_be_selected_by_draft_or_cross_scope_access(setup):
    _, maintenance, candidates = setup
    _, attempt = prepare(maintenance)
    result = commit(candidates, attempt)
    other = replace(ACCESS, character_id="character-b")
    assert not candidates.list(other) and not candidates.pending_index(other)
    with pytest.raises(MemoryNotFound):
        candidates.detail(other, result.candidates[0].candidate_id)
    with pytest.raises(MemoryValidationError, match="unauthorized_scope"):
        candidates.commit(other, attempt.attempt_id, drafts(), canonical_texts=TEXTS, now_ms=200, actual=Usage())


def test_commit_replay_conflict_and_completion_kinds_stay_distinct(setup):
    store, maintenance, candidates = setup
    _, attempt = prepare(maintenance)
    result = commit(candidates, attempt)
    replay = commit(candidates, attempt, tuple(reversed(drafts())), now=900)
    assert replay.replayed and replay.candidates == result.candidates
    with pytest.raises(MemoryConflict, match="submission_conflict"):
        commit(candidates, attempt, (replace(drafts()[0], text="different pending body"), drafts()[1]), actual=Usage(7, 3, 1))
    assert maintenance.budget_status("window").usage == Usage(7, 3, 1)
    assert store._db.execute("SELECT count(*) FROM candidates").fetchone()[0] == 2
    assert not maintenance.complete_no_candidates(ACCESS, attempt.attempt_id).committed
    maintenance.append_changes(ACCESS, "stream", [feed(3, C)])
    task = maintenance.prepare(ACCESS, "stream", "pipeline-1")
    empty = maintenance.reserve_attempt(ACCESS, task.task_id, reservation_key="empty", window_id="window", reserved=Usage(10, 5, 1), now_ms=200).attempt
    maintenance.complete_no_candidates(ACCESS, empty.attempt_id)
    with pytest.raises(MemoryConflict, match="completion_kind_conflict"):
        commit(candidates, empty, (CandidateDraft("c", "pending", "fact", (EvidenceQuote(C, "third"),)),), texts={C: TEXTS[C]}, actual=Usage(3, 1, 1))
    assert maintenance.attempt(ACCESS, empty.attempt_id).actual == Usage(3, 1, 1)


@pytest.mark.parametrize("change_kind", ["unused-input", "used-input", "withdraw", "policy", "record-time"])
def test_every_readset_member_is_rechecked_before_nonempty_commit(setup, change_kind):
    _, maintenance, candidates = setup
    task, attempt = prepare(maintenance)
    update = {"unused-input": feed(3, replace(B, revision=2)), "used-input": feed(3, replace(A, revision=2)),
              "withdraw": feed(3, B, action="withdraw", allowed=False), "policy": feed(3, B, policy="policy-2"),
              "record-time": feed(3, B, recorded=50)}[change_kind]
    maintenance.append_changes(ACCESS, "stream", [update])
    result = commit(candidates, attempt, (drafts()[0],), texts={A: TEXTS[A]}, actual=Usage(5, 2, 1))
    assert result.status == "stale" and not result.candidates and not candidates.list(ACCESS)
    assert maintenance.progress(ACCESS, "stream", "pipeline-1").processed_position == 0
    assert maintenance.budget_status("window").usage == Usage(5, 2, 1)


def test_unrelated_new_source_does_not_stale_commit(setup):
    _, maintenance, candidates = setup
    _, attempt = prepare(maintenance)
    maintenance.append_changes(ACCESS, "stream", [feed(3, C)])
    assert commit(candidates, attempt).status == "committed"
    assert maintenance.progress(ACCESS, "stream", "pipeline-1").processed_position == 2


@pytest.mark.parametrize("fault", ["candidate", "evidence", "index-state", "cursor"])
def test_any_intermediate_commit_fault_rolls_back_entire_output(setup, fault):
    store, maintenance, candidates = setup
    task, attempt = prepare(maintenance)
    sql = {
        "candidate": "CREATE TRIGGER reject_commit BEFORE INSERT ON candidates WHEN new.item_key='two' BEGIN SELECT RAISE(ABORT,'synthetic-fault'); END",
        "evidence": "CREATE TRIGGER reject_commit BEFORE INSERT ON candidate_evidence WHEN (SELECT count(*) FROM candidate_evidence)>0 BEGIN SELECT RAISE(ABORT,'synthetic-fault'); END",
        "index-state": "CREATE TRIGGER reject_commit BEFORE INSERT ON candidates WHEN new.item_key='two' AND new.index_state='pending' BEGIN SELECT RAISE(ABORT,'synthetic-fault'); END",
        "cursor": "CREATE TRIGGER reject_commit BEFORE INSERT ON formation_cursors BEGIN SELECT RAISE(ABORT,'synthetic-fault'); END",
    }[fault]
    store._db.execute(sql)
    with pytest.raises(sqlite3.IntegrityError, match="synthetic-fault"):
        commit(candidates, attempt)
    for table in ("candidates", "candidate_evidence", "candidate_submissions"):
        assert store._db.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0
    assert maintenance.attempt(ACCESS, attempt.attempt_id).outcome == "reserved"
    assert maintenance.task(ACCESS, task.task_id).state == "reserved"
    assert maintenance.progress(ACCESS, "stream", "pipeline-1").processed_position == 0
    assert maintenance.budget_status("window").usage == Usage(100, 20, 5)
    store._db.execute("DROP TRIGGER reject_commit")
    assert commit(candidates, attempt).status == "committed"


def independent_batch(maintenance, candidates):
    maintenance.append_changes(ACCESS, "stream", [feed(3, C)])
    task = maintenance.prepare(ACCESS, "stream", "pipeline-1")
    attempt = maintenance.reserve_attempt(ACCESS, task.task_id, reservation_key="independent", window_id="window", reserved=Usage(10, 2, 1), now_ms=200).attempt
    result = commit(candidates, attempt, (CandidateDraft("third", "independent pending proposal", "fact", (EvidenceQuote(C, "third source"),)),), texts={C: TEXTS[C]})
    return result


@pytest.mark.parametrize("update", ["revision", "record-time"])
def test_ordinary_source_change_invalidates_only_own_joint_or_transition_evidence(setup, update):
    _, maintenance, candidates = setup
    _, attempt = prepare(maintenance)
    joint = CandidateDraft("joint", "joint proposal", "fact", (EvidenceQuote(A, "甲は青い。"), EvidenceQuote(B, "乙支持第二项")))
    transition = CandidateDraft("transition", "changed proposal", "fact", (EvidenceQuote(B, "乙支持第二项"),), transitions=(EvidenceQuote(A, "甲は青い。"),))
    result = commit(candidates, attempt, (*drafts(), joint, transition))
    maintenance.append_changes(ACCESS, "stream", [feed(3, replace(A, revision=2)) if update == "revision" else feed(3, A, recorded=50)])
    states = {item.item_key: item for item in body_states(candidates, result)}
    assert states["two"].state == "pending" and states["two"].text
    for key in ("one", "joint", "transition"):
        assert states[key].state == "invalidated" and states[key].text is None and states[key].condition is None
    assert {reference.candidate_id for reference in candidates.pending_index(ACCESS)} == {states["two"].candidate_id}


@pytest.mark.parametrize("mutation", ["correct", "forget"])
def test_m1_span_retirement_and_whole_readset_forget_have_distinct_effects(setup, mutation):
    store, maintenance, candidates = setup
    saved = store.remember(ACCESS, SCOPE, operation_id="save", item_id="one", text="independent explicit M1", now_ms=1, source=replace(A, start_cp=3, end_cp=8))
    _, attempt = prepare(maintenance, sources=(A,))
    items = (drafts()[0], CandidateDraft("two", "independent other fragment", "fact", (EvidenceQuote(A, "後半は別の話。"),)))
    result = commit(candidates, attempt, items, texts={A: TEXTS[A]})
    if mutation == "correct":
        store.correct(ACCESS, saved.memory_id, 1, operation_id="correct", item_id="one", text="new explicit M1", mode="error", now_ms=300)
    else:
        store.forget(ACCESS, saved.memory_id, 1, operation_id="forget", item_id="one", now_ms=300)
    one, two = body_states(candidates, result)
    assert one.text is None and one.state == "invalidated"
    assert (two.state == "pending") == (mutation == "correct")
    assert bool(two.text) == (mutation == "correct")
    assert candidates.detail(ACCESS, one.candidate_id).row_version == 2
    assert store._db.execute("SELECT fingerprint FROM candidate_submissions WHERE attempt_id=?", (attempt.attempt_id,)).fetchone()[0] is None
    assert maintenance.progress(ACCESS, "stream", "pipeline-1").processed_position == 1


@pytest.mark.parametrize("privacy", ["withdraw", "revoke", "policy", "withdraw-aba", "policy-aba", "exclude", "forget"])
def test_privacy_changes_purge_full_readset_but_preserve_unexposed_batch_and_m1(setup, privacy):
    store, maintenance, candidates = setup
    saved_a = store.remember(ACCESS, SCOPE, operation_id="save", item_id="a", text="explicit a retained unless forgotten", now_ms=1, source=A)
    saved_b = store.remember(ACCESS, SCOPE, operation_id="save", item_id="b", text="independent explicit b", now_ms=1, source=B)
    _, attempt = prepare(maintenance)
    result = commit(candidates, attempt)
    independent = independent_batch(maintenance, candidates)
    updates = {
        "withdraw": [feed(4, A, action="withdraw", allowed=False)],
        "revoke": [feed(4, A, allowed=False, policy="policy-2")],
        "policy": [feed(4, A, policy="policy-2")],
        "withdraw-aba": [feed(4, A, action="withdraw", allowed=False), feed(5, replace(A, revision=2))],
        "policy-aba": [feed(4, A, allowed=False, policy="policy-2"), feed(5, A)],
    }
    if privacy in updates:
        maintenance.append_changes(ACCESS, "stream", updates[privacy])
        assert not store.source_exclusions(ACCESS)
    elif privacy == "exclude":
        assert candidates.exclude_sources(ACCESS, "stream", [replace(A, start_cp=3, end_cp=8)])
        assert store.source_exclusions(ACCESS) == (replace(A, start_cp=3, end_cp=8),)
    else:
        store.forget(ACCESS, saved_a.memory_id, 1, operation_id="forget", item_id="a", now_ms=300)
    assert all(item.state == "invalidated" and item.text is None and item.condition is None for item in body_states(candidates, result))
    assert body_states(candidates, independent)[0].state == "pending"
    assert store.detail(ACCESS, saved_b.memory_id).memory.text == "independent explicit b"
    if privacy != "forget": assert store.detail(ACCESS, saved_a.memory_id).memory.text
    assert maintenance.progress(ACCESS, "stream", "pipeline-1").processed_position == 3
    retired = commit(candidates, attempt, (), texts={})
    assert retired.status == "retired" and retired.replayed
    assert all(item.text is None for item in body_states(candidates, retired))


def test_privacy_purge_reaches_batch_with_already_invalidated_evidence_history(setup):
    _, maintenance, candidates = setup
    _, attempt = prepare(maintenance)
    result = commit(candidates, attempt)
    maintenance.append_changes(ACCESS, "stream", [feed(3, replace(A, revision=2))])
    assert [item.state for item in body_states(candidates, result)] == ["invalidated", "pending"]
    maintenance.append_changes(ACCESS, "stream", [feed(4, replace(A, revision=2), action="withdraw", allowed=False)])
    assert all(item.state == "invalidated" and item.text is None for item in body_states(candidates, result))


def test_host_exclusion_authority_version_atomicity_replay_and_no_resurrection(setup):
    store, maintenance, candidates = setup
    _, attempt = prepare(maintenance)
    result = commit(candidates, attempt)
    span = replace(A, start_cp=3, end_cp=8)
    for sources in ([span, C], [replace(A, revision=9)]):
        with pytest.raises(MemoryValidationError, match="not_in_stream"):
            candidates.exclude_sources(ACCESS, "stream", sources)
        assert not store.source_exclusions(ACCESS) and all(item.text for item in body_states(candidates, result))
    with pytest.raises(MemoryValidationError, match="unauthorized_scope"):
        candidates.exclude_sources(replace(ACCESS, character_id="other"), "stream", [span])
    assert candidates.exclude_sources(ACCESS, "stream", [span])
    seq = store.status(ACCESS).change_seq
    assert candidates.exclude_sources(ACCESS, "stream", [span, span])
    assert store.status(ACCESS).change_seq == seq and store.source_exclusions(ACCESS) == (span,)
    maintenance.append_changes(ACCESS, "stream", [feed(1, A), feed(2, B)])
    assert commit(candidates, attempt).status == "retired"
    maintenance.append_changes(ACCESS, "stream", [feed(3, replace(A, revision=2))])
    next_task = maintenance.prepare(ACCESS, "stream", "pipeline-1")
    assert next_task.state == "done" and not next_task.inputs


@pytest.mark.parametrize("boundary", ["source", "correct", "forget"])
def test_invalidation_fault_rolls_back_owning_mutation(setup, boundary):
    store, maintenance, candidates = setup
    saved = store.remember(ACCESS, SCOPE, operation_id="save", item_id="a", text="explicit old", now_ms=1, source=A)
    _, attempt = prepare(maintenance)
    result = commit(candidates, attempt)
    store._db.execute("CREATE TRIGGER reject_purge BEFORE UPDATE ON candidates WHEN new.state='invalidated' BEGIN SELECT RAISE(ABORT,'synthetic-purge-fault'); END")
    with pytest.raises(sqlite3.IntegrityError, match="synthetic-purge-fault"):
        if boundary == "source": maintenance.append_changes(ACCESS, "stream", [feed(3, A, action="withdraw", allowed=False)])
        elif boundary == "correct": store.correct(ACCESS, saved.memory_id, 1, operation_id="correct", item_id="a", text="new explicit", mode="error", now_ms=300)
        else: store.forget(ACCESS, saved.memory_id, 1, operation_id="forget", item_id="a", now_ms=300)
    assert all(item.state == "pending" and item.text for item in body_states(candidates, result))
    assert store.detail(ACCESS, saved.memory_id).memory.state == "active"
    assert maintenance.progress(ACCESS, "stream", "pipeline-1").received_position == 2
    assert not store.source_exclusions(ACCESS)


def test_pending_body_purge_reuses_busy_cleanup_and_restart_erases_managed_bytes(tmp_path):
    path = tmp_path / "erasure.sqlite"
    unique = "CANDIDATE-ONLY-UNIQUE-SYNTHETIC-4b7de357-请清理😀"
    condition = "CONDITION-ONLY-UNIQUE-SYNTHETIC-a78642b1"
    with MemoryStore(path) as store:
        maintenance, candidates = Maintenance(store), Candidates(store)
        maintenance.register_stream(ACCESS, "stream", SCOPE)
        maintenance.configure_budget(BudgetWindow("window", 0, 1000, 5, Usage(1000, 1000, 1000)))
        _, attempt = prepare(maintenance, sources=(A,))
        result = commit(candidates, attempt, (replace(drafts()[0], text=unique, condition=condition),), texts={A: TEXTS[A]})
        fingerprint = store._db.execute("SELECT fingerprint FROM candidate_submissions").fetchone()[0]
        reader = sqlite3.connect(path, isolation_level=None)
        reader.execute("BEGIN")
        assert reader.execute("SELECT text FROM candidates").fetchone()[0] == unique
        maintenance.append_changes(ACCESS, "stream", [feed(2, A, action="withdraw", allowed=False)])
        assert candidates.detail(ACCESS, result.candidates[0].candidate_id).text is None
        assert not candidates.pending_index(ACCESS) and store.status(ACCESS).cleanup_pending
        # The old owner closes while the external snapshot still blocks cleanup.
    reader.execute("ROLLBACK")
    reader.close()
    with sqlite3.connect(path) as connection:
        assert connection.execute("SELECT cleanup_pending FROM store_state").fetchone()[0] == 1
    with MemoryStore(path) as restarted:
        assert not restarted.status(ACCESS).cleanup_pending
        assert not Candidates(restarted).list(ACCESS)
    for file in (path, Path(str(path) + "-wal")):
        if file.exists():
            data = file.read_bytes()
            assert unique.encode() not in data and condition.encode() not in data and fingerprint.encode("ascii") not in data


def test_source_revision_does_not_reuse_same_record_old_fragment_coordinates(setup):
    _, maintenance, candidates = setup
    _, attempt = prepare(maintenance, sources=(A,))
    result = commit(candidates, attempt, (drafts()[0], CandidateDraft("two", "other fragment", "fact", (EvidenceQuote(A, "後半は別の話。"),))), texts={A: TEXTS[A]})
    maintenance.append_changes(ACCESS, "stream", [feed(2, replace(A, revision=2))])
    assert all(item.text is None for item in body_states(candidates, result))


@pytest.mark.parametrize("outcome", ["failed", "truncated", "unknown"])
def test_finished_result_cannot_commit_and_unknown_cost_keeps_reservation(setup, outcome):
    store, maintenance, candidates = setup
    task, attempt = prepare(maintenance, attempts=2)
    maintenance.finish_attempt(ACCESS, attempt.attempt_id, outcome=outcome)
    result = commit(candidates, attempt)
    assert result.status == "stale" and not result.candidates
    assert result.attempt.outcome == outcome and result.attempt.actual is None
    assert result.budget.calls == 1 and result.budget.usage == Usage(100, 20, 5)
    assert maintenance.progress(ACCESS, "stream", "pipeline-1").processed_position == 0
    assert maintenance.task(ACCESS, task.task_id).state == outcome
    assert store._db.execute("SELECT count(*) FROM candidate_submissions").fetchone()[0] == 0
    settled = maintenance.settle_usage(ACCESS, attempt.attempt_id, Usage(7, 3, 1))
    assert settled.budget.usage == Usage(7, 3, 1)
    assert maintenance.settle_usage(ACCESS, attempt.attempt_id, Usage(7, 3, 1)).replayed


def test_late_old_nonempty_result_settles_cost_without_superseding_current_attempt(setup):
    store, maintenance, candidates = setup
    task, first = prepare(maintenance, attempts=2)
    maintenance.finish_attempt(ACCESS, first.attempt_id, outcome="unknown")
    current = maintenance.reserve_attempt(ACCESS, task.task_id, reservation_key="explicit-retry",
        window_id="window", reserved=Usage(20, 5, 2), now_ms=200).attempt
    late = commit(candidates, first, actual=Usage(7, 3, 1))
    assert late.status == "stale" and not late.candidates
    assert late.budget.calls == 2 and late.budget.usage == Usage(27, 8, 3)
    assert maintenance.attempt(ACCESS, current.attempt_id).outcome == "reserved"
    assert maintenance.task(ACCESS, task.task_id).state == "reserved"
    assert maintenance.progress(ACCESS, "stream", "pipeline-1").processed_position == 0
    assert store._db.execute("SELECT count(*) FROM candidates").fetchone()[0] == 0
    accepted = commit(candidates, current, actual=Usage(10, 4, 1))
    assert accepted.status == "committed" and accepted.budget.usage == Usage(17, 7, 2)
    assert commit(candidates, first).status == "stale"
    assert len(candidates.list(ACCESS)) == 2


@pytest.mark.parametrize("phase", ["before-commit", "after-commit"])
def test_real_hard_exit_at_nonempty_commit_boundary_is_atomic_and_recoverable(tmp_path, phase):
    path = tmp_path / "hard-exit.sqlite"
    # Exiting from SQLite's COMMIT trace happens after every body/evidence/cursor
    # write, before COMMIT executes. The other exit happens just after it returns.
    code = """
import importlib.util, json, os, sys
paths = json.loads(sys.argv[2])
spec = importlib.util.spec_from_file_location('eidema', paths[0] + '/__init__.py', submodule_search_locations=paths)
package = importlib.util.module_from_spec(spec)
sys.modules['eidema'] = package
spec.loader.exec_module(package)
from eidema import *
store = MemoryStore(sys.argv[1])
m, c = Maintenance(store), Candidates(store)
a = AccessScope('synthetic-user', 'character-a', 'project-a')
s = MemoryScope('character', a.user_id, a.character_id)
sources = (SourceSpan('synthetic-host','a',1), SourceSpan('synthetic-host','b',1))
m.register_stream(a,'stream',s)
m.configure_budget(BudgetWindow('window',0,10000,10,Usage(10000,10000,10000)))
m.append_changes(a,'stream',[SourceChange(i+1,source,'upsert',True,'policy-1') for i,source in enumerate(sources)])
task = m.prepare(a,'stream','pipeline-1',max_attempts=2)
attempt = m.reserve_attempt(a,task.task_id,reservation_key='first',window_id='window',reserved=Usage(100,20,5),now_ms=100).attempt
drafts = [CandidateDraft(str(i),'hard-exit proposal ' + str(i),'fact',(EvidenceQuote(source,'quote ' + str(i)),),condition='synthetic condition') for i,source in enumerate(sources)]
def trace(sql):
    if sql == 'COMMIT':
        os._exit(41)
if sys.argv[3] == 'before-commit':
    store._db.set_trace_callback(trace)
c.commit(a,attempt.attempt_id,drafts,canonical_texts={source:'quote ' + str(i) for i,source in enumerate(sources)},now_ms=200)
os._exit(42)
"""
    child = subprocess.run([sys.executable, "-B", "-c", code, str(path), json.dumps(list(eidema.__path__)), phase],
        env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"}, capture_output=True, text=True, timeout=20)
    assert child.returncode == (41 if phase == "before-commit" else 42), child.stderr
    recovered_drafts = tuple(CandidateDraft(str(i), "hard-exit proposal " + str(i), "fact",
        (EvidenceQuote(source, "quote " + str(i)),), condition="synthetic condition") for i, source in enumerate((A, B)))
    recovered_texts = {A: "quote 0", B: "quote 1"}
    with MemoryStore(path) as store:
        maintenance, candidates = Maintenance(store), Candidates(store)
        attempt_id, task_id = store._db.execute("SELECT attempt_id,task_id FROM formation_attempts").fetchone()
        counts = [store._db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
                  for table in ("candidate_submissions", "candidates", "candidate_evidence")]
        assert maintenance.budget_status("window").calls == 1
        assert maintenance.budget_status("window").usage == Usage(100, 20, 5)
        if phase == "before-commit":
            assert counts == [0, 0, 0]
            assert maintenance.attempt(ACCESS, attempt_id).outcome == "unknown"
            assert maintenance.task(ACCESS, task_id).state == "unknown"
            assert maintenance.progress(ACCESS, "stream", "pipeline-1").processed_position == 0
            late = candidates.commit(ACCESS, attempt_id, recovered_drafts, canonical_texts=recovered_texts, now_ms=300, actual=Usage(7, 3, 1))
            assert late.status == "stale" and not late.candidates and late.budget.usage == Usage(7, 3, 1)
            attempt = maintenance.reserve_attempt(ACCESS, task_id, reservation_key="explicit-retry", window_id="window", reserved=Usage(10, 5, 1), now_ms=300).attempt
            accepted = commit(candidates, attempt, recovered_drafts, texts=recovered_texts, now=400)
            assert accepted.status == "committed" and len(accepted.candidates) == 2
            assert commit(candidates, attempt, recovered_drafts, texts=recovered_texts, now=500).candidates == accepted.candidates
        else:
            assert counts == [1, 2, 2]
            assert maintenance.attempt(ACCESS, attempt_id).outcome == "candidates"
            assert maintenance.task(ACCESS, task_id).state == "done"
            assert maintenance.progress(ACCESS, "stream", "pipeline-1").processed_position == 2
            assert len(candidates.pending_index(ACCESS)) == 2
            original = candidates.list(ACCESS)
            replay = candidates.commit(ACCESS, attempt_id, recovered_drafts, canonical_texts=recovered_texts, now_ms=300)
            assert replay.replayed and replay.status == "committed"
            assert {ref.candidate_id for ref in replay.candidates} == {item.candidate_id for item in original}
        assert store._db.execute("SELECT count(*) FROM candidates").fetchone()[0] == 2
        assert maintenance.progress(ACCESS, "stream", "pipeline-1").processed_position == 2
        assert not store._db.execute("PRAGMA foreign_key_check").fetchall()
