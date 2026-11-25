from schema19_test_support import historical_rows, schema19_rows, reconstruct_historical
"""Dependent lifecycle contracts. Synthetic sources/vectors; no external calls."""
from dataclasses import replace
from pathlib import Path
import hashlib
import sqlite3
import struct
import threading

import pytest

from eidema import (
    AccessScope, MemoryScope, SourceSpan, SourceChange, MemoryStore, Maintenance,
    Candidates, CandidateDraft, CandidateReference, EvidenceQuote, Retrieval, BudgetWindow, Usage,
    RecallReference, MemoryConflict, MemoryNotFound, MemoryValidationError,
)

A = AccessScope("synthetic-dependent-user", "role-a", "project-a")
S = MemoryScope("character", A.user_id, A.character_id)
BODY = "派生本文。蓝色の箱を使用する。unique-derived-sentinel"
COND = "面试前のみ：条件unique-condition-sentinel"


class Harness:
    def __init__(self, path, embedder=None):
        self.store = MemoryStore(path, embedder=embedder)
        self.m = Maintenance(self.store)
        self.c = Candidates(self.store)
        self.r = Retrieval(self.store)
        self.m.configure_budget(BudgetWindow("budget", 0, 100000, 1000, Usage(100000, 100000, 100000)))
        self.clock = 0

    def stream(self, stream="s", scope=S, access=A):
        self.m.register_stream(access, stream, scope)

    def feed(self, key, revision=1, *, stream="s", access=A, action="upsert", formation=True, lookup=True, mask=3, policy="source-policy", recorded=None):
        source = key if isinstance(key, SourceSpan) else SourceSpan("synthetic-derived", key, revision)
        pos = self.m.progress(access, stream, "p").received_position + 1
        change = SourceChange(pos, source, action, formation, policy, recorded, lookup, mask)
        self.m.append_changes(access, stream, [change])
        return source

    def form(self, texts, supports=None, *, stream="s", pipeline="p", access=A, body=BODY, condition=COND, siblings=()):
        task = self.m.prepare(access, stream, pipeline)
        assert task and task.inputs
        self.clock += 1
        attempt = self.m.reserve_attempt(access, task.task_id, reservation_key="attempt", window_id="budget", reserved=Usage(1, 1, 1), now_ms=self.clock).attempt
        supports = tuple(texts) if supports is None else supports
        draft = CandidateDraft("one", body, "hypothesis", tuple(EvidenceQuote(s, texts[s]) for s in supports), condition)
        result = self.c.commit(access, attempt.attempt_id, [draft, *siblings], canonical_texts=texts, now_ms=self.clock)
        return next(self.c.detail(access, ref.candidate_id) for ref in result.candidates if self.c.detail(access, ref.candidate_id).item_key == "one")

    def authorize(self, *, stream="s", pipeline="p", version="v1", access=A, enabled=True):
        auth = self.c.register_derived_policy(access, stream, policy_id="synthetic-only", policy_version=version, pipeline_version=pipeline)
        return self.c.set_derived_policy_enabled(access, auth.authorization_id, auth.generation, enabled=True) if enabled and not auth.enabled else auth

    def publish(self, candidate, auth=None, *, access=A, uses=("lookup", "ordinary"), op="publish", kind="fact", generation=None):
        auth = auth or self.authorize(access=access)
        return self.c.publish_derived(access, candidate.candidate_id, candidate.row_version,
            authorization_id=auth.authorization_id, expected_generation=auth.generation if generation is None else generation,
            operation_id=op, item_id="one", memory_kind=kind, now_ms=100, uses=uses)


@pytest.fixture
def h(tmp_path):
    harness = Harness(tmp_path / "dependent.sqlite")
    harness.stream()
    try:
        yield harness
    finally:
        harness.store.close()


def basic(h, *, mask=3, siblings=()):
    a = h.feed("a", mask=mask)
    b = h.feed("b", mask=mask)
    texts = {a: "甲の原文。", b: "乙原文。"}
    return a, b, h.form(texts, (a,), siblings=siblings)


def memory(h, result):
    return h.store.detail(A, result.memory_id).memory


def test_atomic_publication_single_body_provenance_receipt_and_exact_replay(h):
    a, b, candidate = basic(h)
    auth = h.authorize()
    budget, progress = h.m.budget_status("budget"), h.m.progress(A, "s", "p")
    refs = h.r.materialize_candidates(A, [CandidateReference(candidate.candidate_id, 1)])
    result = h.publish(candidate, auth)
    m = memory(h, result)
    assert (m.text, m.condition, m.retention, m.invalid_reason, m.uses) == (BODY, COND, "dependent", None, ("lookup", "ordinary"))
    assert m.source_candidate_id == candidate.candidate_id and m.source is None
    assert not h.store._db.execute("SELECT 1 FROM receipts WHERE memory_id=?", (m.memory_id,)).fetchone()
    assert set(h.store._origin_sources(m.memory_id)) == {candidate.evidence[0].source}
    assert h.c.detail(A, candidate.candidate_id).state == "published"
    assert not h.r.revalidate_candidates(A, refs).items
    assert h.store._db.execute("SELECT fingerprint FROM candidate_submissions").fetchone()[0] is None
    assert h.publish(candidate, auth).replayed
    assert h.m.budget_status("budget") == budget and h.m.progress(A, "s", "p") == progress
    for keyword in ("蓝色", "面试", "箱を"):
        assert h.store.recall(A, keyword, now_ms=101).candidates[0].text == BODY
    for changed in ({"kind": "preference"}, {"generation": auth.generation + 1}, {"uses": ("lookup",)}):
        with pytest.raises(MemoryConflict, match="operation_key_reused"):
            h.publish(candidate, auth, **changed)
    with pytest.raises(MemoryConflict):
        h.c.accept(A, candidate.candidate_id, 1, operation_id="other", item_id="one", memory_kind="fact", now_ms=101)


@pytest.mark.parametrize("failure", ["missing", "disabled", "generation", "pipeline", "stream", "user", "role", "purpose"])
def test_default_denial_and_authority_bindings(h, failure):
    a, b, candidate = basic(h, mask=1 if failure == "purpose" else 3)
    auth = h.authorize(enabled=failure != "disabled")
    kwargs = {}
    if failure == "missing": auth = replace(auth, authorization_id="no-such-approval")
    if failure == "generation": kwargs["generation"] = auth.generation + 1
    if failure == "pipeline": auth = h.authorize(pipeline="different", version="other")
    if failure == "stream":
        h.stream("other")
        auth = h.authorize(stream="other")
    if failure == "user": kwargs["access"] = replace(A, user_id="wrong-user")
    if failure == "role": kwargs["access"] = replace(A, character_id="wrong-role")
    with pytest.raises((MemoryConflict, MemoryNotFound, MemoryValidationError)):
        h.publish(candidate, auth, **kwargs)
    assert not h.store.list_memories(A)
    assert h.c.detail(A, candidate.candidate_id).state == "pending"


@pytest.mark.parametrize("kind", ["shared", "project"])
def test_legitimate_shared_and_project_publish_and_private_receipts(h, kind):
    scope = MemoryScope(kind, A.user_id, None if kind == "shared" else A.character_id, A.project_id if kind == "project" else None)
    h.stream("scoped", scope)
    a = h.feed("scoped-a", stream="scoped")
    candidate = h.form({a: "scoped source"}, stream="scoped")
    auth = h.authorize(stream="scoped")
    result = h.publish(candidate, auth)
    assert memory(h, result).scope == scope
    wrong = replace(A, user_id="other") if kind == "shared" else replace(A, project_id="other")
    if kind == "shared":
        assert h.store.operation_status(wrong, operation_id="publish", item_id="one") is None
    else:
        with pytest.raises(MemoryNotFound):
            h.store.operation_status(wrong, operation_id="publish", item_id="one")


def test_policy_binding_immutable_versions_independent_and_revoke_reenable(h):
    a, b, candidate = basic(h)
    auth = h.authorize()
    result = h.publish(candidate, auth)
    other = h.authorize(pipeline="p2", version="v2")
    assert h.c.derived_authorization(A, auth.authorization_id) == auth
    with pytest.raises(MemoryConflict, match="binding"):
        h.c.register_derived_policy(A, "s", policy_id="synthetic-only", policy_version="v1", pipeline_version="different")
    revoked = h.c.set_derived_policy_enabled(A, auth.authorization_id, auth.generation, enabled=False)
    assert memory(h, result).text is None and memory(h, result).state == "active"
    assert memory(h, result).invalid_reason == "authorization_revoked"
    renewed = h.c.set_derived_policy_enabled(A, auth.authorization_id, revoked.generation, enabled=True)
    assert renewed.generation > auth.generation and h.c.derived_authorization(A, other.authorization_id) == other
    assert h.publish(candidate, auth).replayed and memory(h, result).text is None
    with pytest.raises(MemoryConflict): h.publish(candidate, renewed, op="new-decision")
    assert h.store.operation_status(A, operation_id="publish", item_id="one").status == "published"


def test_pending_can_receive_new_host_decision_but_old_generation_cannot(h):
    _, _, candidate = basic(h)
    auth = h.authorize()
    revoked = h.c.set_derived_policy_enabled(A, auth.authorization_id, auth.generation, enabled=False)
    renewed = h.c.set_derived_policy_enabled(A, auth.authorization_id, revoked.generation, enabled=True)
    with pytest.raises(MemoryConflict, match="authorization"):
        h.publish(candidate, auth)
    assert h.c.detail(A, candidate.candidate_id).state == "pending"
    assert h.publish(candidate, renewed).status == "published"


def test_revoking_one_policy_preserves_an_independent_published_policy(h):
    a, b, candidate = basic(h)
    first_auth = h.authorize()
    first = h.publish(candidate, first_auth)
    second_candidate = h.form({a: "甲の原文。", b: "乙原文。"}, (b,), pipeline="p2")
    second_auth = h.authorize(pipeline="p2", version="v2")
    second = h.publish(second_candidate, second_auth, op="other-policy")
    h.c.set_derived_policy_enabled(A, first_auth.authorization_id, first_auth.generation, enabled=False)
    assert memory(h, first).text is None and memory(h, second).text == BODY
    assert h.c.derived_authorization(A, second_auth.authorization_id) == second_auth


@pytest.mark.parametrize("change", ["revision", "clock", "formation", "derived", "withdraw", "exclude"])
def test_full_read_set_publish_recheck_and_postpublication_boundary(h, change):
    a, b, candidate = basic(h)
    result = h.publish(candidate)
    explicit = h.store.remember(A, S, operation_id="explicit", item_id="one", text="独立用户保存", source=b, now_ms=2)
    if change == "revision": h.feed("b", 2)
    elif change == "clock": h.feed(b, recorded=1)
    elif change == "formation": h.feed(b, formation=False)
    elif change == "derived": h.feed(b, mask=0)
    elif change == "withdraw": h.feed(b, action="withdraw", formation=False)
    else: h.c.exclude_sources(A, "s", [b])
    assert memory(h, result).text == (BODY if change in ("revision", "clock") else None)
    assert h.store.detail(A, explicit.memory_id).memory.text == "独立用户保存"


@pytest.mark.parametrize("change", ["revision", "clock", "raw", "derived-add"])
def test_nonreferenced_input_snapshot_change_blocks_unpublished_result(h, change):
    a, b, candidate = basic(h, mask=1 if change == "derived-add" else 3)
    if change == "revision": h.feed("b", 2)
    elif change == "clock": h.feed(b, recorded=1)
    elif change == "raw": h.feed(b, lookup=False)
    else: h.feed(b, mask=3)
    assert h.c.detail(A, candidate.candidate_id).state == "pending"
    with pytest.raises(MemoryConflict): h.publish(candidate, uses=("lookup",))


def test_three_permissions_independent_raw_change_retains_derived_and_mask_is_recorded(h):
    a, b, candidate = basic(h)
    result = h.publish(candidate, uses=("lookup",))
    h.feed(a, lookup=False)
    assert memory(h, result).text == BODY
    with pytest.raises(MemoryNotFound): h.m.lookup_input(A, "s", a)
    h.feed(a, lookup=True, mask=1)
    assert memory(h, result).text == BODY  # removing unused ordinary is harmless
    assert h.m.lookup_input(A, "s", a).source == a
    h.feed(a, mask=0)
    assert memory(h, result).text is None
    h.feed(a, mask=3)
    assert memory(h, result).text is None
    assert h.m.lookup_input(A, "s", a).source == a  # raw source stays valid


def test_source_mask_aba_and_exact_feed_replay(h):
    a, _, candidate = basic(h)
    result = h.publish(candidate)
    pos = h.m.progress(A, "s", "p").received_position
    events = [SourceChange(pos + 1, a, "upsert", True, "source-policy", None, True, 0), SourceChange(pos + 2, a, "upsert", True, "source-policy", None, True, 3)]
    h.m.append_changes(A, "s", events)
    assert memory(h, result).text is None
    assert h.m.append_changes(A, "s", events) == pos + 2
    with pytest.raises(MemoryConflict): h.m.append_changes(A, "s", [replace(events[0], derived_use_mask=1)])


def test_unavailable_dependent_tombstone_can_be_forgotten_and_replay_is_private(h):
    a, _, candidate = basic(h)
    result = h.publish(candidate)
    h.feed("a", 2)
    tombstone = memory(h, result)
    assert tombstone.text is None and tombstone.condition is None and tombstone.row_version == 2
    assert not h.store.list_memories(A)
    assert h.store.list_memories(A, include_history=True)[0] == tombstone
    preview = h.store.preview_forget(A, result.memory_id, 2)
    assert preview.targets[0].memory_id == result.memory_id
    h.store.forget(A, result.memory_id, 2, operation_id="forget", item_id="one", now_ms=102)
    assert h.publish(candidate).status == "retired"
    with pytest.raises(MemoryNotFound): h.publish(candidate, h.authorize(), access=replace(A, character_id="wrong"))
    with pytest.raises(MemoryConflict): h.publish(candidate, kind="preference")


def test_lookup_use_cannot_escape_into_ordinary_via_dto_reference_or_output(h):
    _, _, candidate = basic(h)
    result = h.publish(candidate, uses=("lookup",))
    assert not h.store.recall(A, "蓝色", now_ms=101).candidates
    recalled = h.store.recall(A, "蓝色", now_ms=101, purpose="lookup").candidates
    assert len(recalled) == 1
    forged = replace(recalled[0], text="forged", scope=replace(S, user_id="forged"))
    assert not h.store.revalidate(A, [forged], now_ms=101).candidates
    assert h.store.revalidate(A, [forged], now_ms=101, purpose="lookup").candidates[0].text == BODY
    ref = RecallReference(result.memory_id, 1)
    out = SourceSpan("synthetic-derived", "output", 1)
    with pytest.raises(MemoryConflict): h.store.register_recall_use(A, [ref], source=out, now_ms=101)
    h.store.register_recall_use(A, [ref], source=out, now_ms=101, purpose="lookup")
    with pytest.raises(MemoryConflict): h.store.recall_use_dependencies(A, [out], now_ms=101)
    assert h.store.recall_use_dependencies(A, [out], now_ms=101, purpose="lookup") == (ref,)
    with pytest.raises(MemoryValidationError): h.store.recall(A, "蓝色", now_ms=101, purpose="review")


def test_purpose_filter_precedes_fts_top_k_and_final_budget(h):
    a = h.feed("a")
    siblings = tuple(CandidateDraft(str(i), "蓝色 " * 40 + str(i), "proposal", (EvidenceQuote(a, "input"),)) for i in range(30))
    first = h.form({a: "input"}, siblings=siblings)
    auth = h.authorize()
    for candidate in h.c.list(A): h.publish(candidate, auth, uses=("lookup",), op=candidate.candidate_id)
    explicit = h.store.remember(A, S, operation_id="explicit", item_id="one", text="蓝色", now_ms=2)
    assert h.store.recall(A, "蓝色", now_ms=101, limit=1).candidates[0].memory_id == explicit.memory_id


def chain(h, *, independent=False, pending=False):
    a = h.feed("a")
    first = h.publish(h.form({a: "朋友的旧经历"}))
    out = SourceSpan("synthetic-derived", "output-1", 1)
    h.store.register_recall_use(A, [RecallReference(first.memory_id, 1)], source=out, now_ms=101)
    h.stream("downstream")
    h.feed(out, stream="downstream")
    d = h.feed("d", stream="downstream")
    candidate = h.form({out: "output original", d: "independent source"}, (d,) if independent else (out,), stream="downstream")
    second = None if pending else h.publish(candidate, h.authorize(stream="downstream"), op="downstream")
    return a, out, d, first, candidate, second


@pytest.mark.parametrize("privacy", [False, True])
@pytest.mark.parametrize("independent", [False, True])
def test_directed_output_propagation_preserves_normal_vs_privacy(h, privacy, independent):
    a, out, d, first, candidate, second = chain(h, independent=independent)
    raw_ref = h.r.materialize_source(A, h.m.lookup_input(A, "downstream", out), "output original")
    explicit = h.store.remember(A, S, operation_id="co-used", item_id="one", text="独立同用记忆", now_ms=2)
    other_out = SourceSpan("synthetic-derived", "co-use", 1)
    h.store.register_recall_use(A, [RecallReference(first.memory_id, 1), RecallReference(explicit.memory_id, 1)], source=other_out, now_ms=101)
    h.feed(a, action="withdraw", formation=False) if privacy else h.feed("a", 2)
    assert memory(h, first).text is None
    assert (memory(h, second).text is None) == (privacy or not independent)
    assert h.store.detail(A, explicit.memory_id).memory.text == "独立同用记忆"
    with pytest.raises(MemoryNotFound): h.r.detail(A, raw_ref)
    with pytest.raises(MemoryNotFound): h.m.lookup_input(A, "downstream", out)
    assert h.m.lookup_input(A, "downstream", d).source == d
    retired = {r.source for r in h.store.source_retirements(A)}
    assert out in retired and a not in retired and d not in retired
    with pytest.raises(MemoryConflict): h.store.recall_use_dependencies(A, [out], now_ms=102)


def test_privacy_upgrade_traverses_already_unavailable_node(h):
    a, out, d, first, candidate, second = chain(h, independent=True)
    h.feed("a", 2)
    assert memory(h, first).text is None and memory(h, second).text == BODY
    h.feed("a", 2, action="withdraw", formation=False)
    assert memory(h, second).text is None


def test_pending_nonreferenced_output_cannot_publish_old_analysis(h):
    a, out, d, first, candidate, _ = chain(h, independent=True, pending=True)
    h.feed("a", 2)
    assert h.c.detail(A, candidate.candidate_id).state == "pending"
    with pytest.raises(MemoryConflict): h.publish(candidate, h.authorize(stream="downstream"), op="downstream")


@pytest.mark.parametrize("parent_uses,child_uses,allowed", [
    (("lookup",), ("ordinary",), False),
    (("lookup",), ("lookup", "ordinary"), False),
    (("lookup",), ("lookup",), True),
    (("lookup", "ordinary"), ("ordinary",), True),
])
@pytest.mark.parametrize("referenced", [True, False])
def test_known_output_cannot_launder_parent_purpose_even_when_not_cited(h, parent_uses, child_uses, allowed, referenced):
    a = h.feed("a")
    parent = h.publish(h.form({a: "source"}), uses=parent_uses)
    output = SourceSpan("synthetic-derived", "purpose-output", 1)
    h.store.register_recall_use(A, [RecallReference(parent.memory_id, 1)], source=output, now_ms=101, purpose="lookup")
    h.stream("child")
    h.feed(output, stream="child", mask=3)
    other = h.feed("independent-child-input", stream="child")
    candidate = h.form({output: "output", other: "independent"}, (output,) if referenced else (other,), stream="child")
    auth = h.authorize(stream="child")
    if allowed:
        assert h.publish(candidate, auth, uses=child_uses, op="child").status == "published"
    else:
        with pytest.raises(MemoryConflict): h.publish(candidate, auth, uses=child_uses, op="child")
        assert h.c.detail(A, candidate.candidate_id).state == "pending"


@pytest.mark.parametrize("parent_kind,child_kind,allowed", [
    ("character", "shared", False),
    ("project", "character", False),
    ("project", "shared", False),
    ("character", "project", True),
    ("project", "project", True),
    ("shared", "character", True),
    ("shared", "shared", True),
])
def test_known_output_automatic_scope_must_be_within_every_parent_scope(h, parent_kind, child_kind, allowed):
    def scope(kind):
        return MemoryScope(kind, A.user_id, None if kind == "shared" else A.character_id, A.project_id if kind == "project" else None)
    h.stream("parent", scope(parent_kind))
    a = h.feed("private-parent-source", stream="parent")
    parent = h.publish(h.form({a: "parent"}, stream="parent"), h.authorize(stream="parent"), op="parent")
    output = SourceSpan("synthetic-derived", "scope-output", 1)
    h.store.register_recall_use(A, [RecallReference(parent.memory_id, 1)], source=output, now_ms=101)
    h.stream("child", scope(child_kind))
    h.feed(output, stream="child")
    if not allowed:
        with pytest.raises(MemoryConflict, match="derived_output_scope_expansion"):
            h.m.prepare(A, "child", "p")
        assert h.m.progress(A, "child", "p").processed_position == 0
        assert not h.store._db.execute("SELECT 1 FROM candidates c JOIN formation_tasks t ON t.task_id=c.task_id WHERE t.stream_id='child'").fetchone()
    else:
        candidate = h.form({output: "output"}, stream="child")
        auth = h.authorize(stream="child")
        assert h.publish(candidate, auth, op="child").status == "published"
    # A genuine user-controlled independent save retains the old scope contract.
    explicit = h.store.remember(A, scope("shared"), operation_id="explicit", item_id="one", text="explicit shared", source=output, now_ms=102)
    assert h.store.detail(replace(A, character_id="role-b"), explicit.memory_id).memory.text == "explicit shared"


@pytest.mark.parametrize("mask", [-1, 4, True, 1.0])
def test_source_purpose_mask_rejects_unknown_bits_and_nonintegers(h, mask):
    with pytest.raises(MemoryValidationError): h.feed("bad-mask", mask=mask)
    assert h.m.progress(A, "s", "p").received_position == 0


@pytest.mark.parametrize("uses", [(), ("review",), "lookup", (True,)])
def test_publication_rejects_empty_or_unknown_purposes(h, uses):
    _, _, candidate = basic(h)
    with pytest.raises(MemoryValidationError): h.publish(candidate, uses=uses)
    assert not h.store.list_memories(A)


def test_user_corrected_dependent_has_independent_successor_and_does_not_retire_friends_story(h):
    a, out, d, first, candidate, second = chain(h)
    preview = h.store.prepare_mutation(A, first.memory_id, 1, operation_id="correct", item_id="one", kind="correct")
    assert preview.source_spans == (out,)
    corrected = h.store.correct(A, first.memory_id, 1, operation_id="correct", item_id="one", text="这是朋友经历，不是我的。", mode="error", now_ms=102)
    assert memory(h, corrected).retention == "explicit"
    assert h.m.lookup_input(A, "s", a).source == a
    assert memory(h, second).text is None
    assert a not in {r.source for r in h.store.source_retirements(A)}
    h.feed(a, action="withdraw", formation=False)
    assert memory(h, first).text is None and memory(h, corrected).text == "这是朋友经历，不是我的。"


def test_forget_confirms_explicit_assets_once_and_automatically_cascades_dependents(h):
    a = h.feed("a")
    first = h.publish(h.form({a: "source"}))
    explicit = h.store.remember(A, S, operation_id="save", item_id="one", text="explicit related", source=a, now_ms=2)
    preview = h.store.preview_forget(A, explicit.memory_id, 1)
    assert [t.memory_id for t in preview.targets] == [explicit.memory_id]
    assert [t.memory_id for t in preview.dependent_targets] == [first.memory_id]
    prepared = h.store.prepare_mutation(A, explicit.memory_id, 1, operation_id="forget", item_id="one", kind="forget")
    assert set(prepared.memory_ids) == {explicit.memory_id, first.memory_id}
    h.store.forget(A, explicit.memory_id, 1, operation_id="forget", item_id="one", now_ms=102)
    assert not h.store.list_memories(A, include_history=True)


@pytest.mark.parametrize("direct_dependent", [False, True])
@pytest.mark.parametrize("with_output", [False, True])
def test_forget_automatic_cascade_does_not_pull_unrelated_inputs_backwards(h, direct_dependent, with_output):
    a, b = h.feed("a"), h.feed("b")
    dependent = h.publish(h.form({a: "A", b: "B"}))
    ea = h.store.remember(A, S, operation_id="ea", item_id="one", text="explicit A", source=a, now_ms=2)
    eb = h.store.remember(A, S, operation_id="eb", item_id="one", text="explicit B", source=b, now_ms=2)
    ec, output = None, SourceSpan("synthetic-derived", "forget-output", 1)
    if with_output:
        h.store.register_recall_use(A, [RecallReference(dependent.memory_id, 1), RecallReference(eb.memory_id, 1)], source=output, now_ms=101)
        ec = h.store.remember(A, S, operation_id="ec", item_id="one", text="explicit output", source=output, now_ms=2)
    target = dependent if direct_dependent else ea
    preview = h.store.preview_forget(A, target.memory_id, 1)
    required = {t.memory_id for t in preview.targets}
    assert ea.memory_id in required
    assert (eb.memory_id in required) == direct_dependent
    assert (dependent.memory_id in required) == direct_dependent
    assert (b.record_key in {s.record_key for s in preview.source_exclusions}) == direct_dependent
    if ec: assert ec.memory_id in required
    prepared = h.store.prepare_mutation(A, target.memory_id, 1, operation_id="forget", item_id="one", kind="forget", confirmed_targets=preview.targets)
    assert set(prepared.memory_ids) == {m.memory_id for m in preview.memories}
    assert prepared.source_spans == preview.source_exclusions
    h.store.forget(A, target.memory_id, 1, operation_id="forget", item_id="one", now_ms=102, confirmed_targets=preview.targets)
    if direct_dependent:
        assert not h.store.list_memories(A, include_history=True)
    else:
        assert [m.memory_id for m in h.store.list_memories(A, include_history=True)] == [eb.memory_id]
        assert h.m.lookup_input(A, "s", b).source == b
        assert b.record_key not in {s.record_key for s in h.store.source_exclusions(A)}


def test_forget_directed_cascade_cycle_terminates_without_backwards_input_exclusion(h):
    a, b = h.feed("a"), h.feed("b")
    dependent = h.publish(h.form({a: "A", b: "B"}))
    explicit = h.store.remember(A, S, operation_id="ea", item_id="one", text="explicit A", source=a, now_ms=2)
    h.store.register_recall_use(A, [RecallReference(dependent.memory_id, 1)], source=a, now_ms=101)
    preview = h.store.preview_forget(A, explicit.memory_id, 1)
    assert {m.memory_id for m in preview.memories} == {explicit.memory_id, dependent.memory_id}
    assert {s.record_key for s in preview.source_exclusions} == {a.record_key}
    h.store.forget(A, explicit.memory_id, 1, operation_id="forget", item_id="one", now_ms=102)
    assert not h.store.list_memories(A, include_history=True)


@pytest.mark.parametrize("write", ["origin", "operation", "candidate", "invalidation"])
def test_publication_and_source_purge_failures_rollback_atomically(h, write):
    a, b, candidate = basic(h)
    auth = h.authorize()
    if write == "invalidation":
        result = h.publish(candidate, auth)
        h.store._db.execute("CREATE TRIGGER synthetic_failure BEFORE UPDATE OF invalid_reason ON memories BEGIN SELECT RAISE(ABORT,'synthetic'); END")
        before = h.m.progress(A, "s", "p")
        with pytest.raises(sqlite3.IntegrityError): h.feed(a, mask=0)
        assert memory(h, result).text == BODY and h.m.progress(A, "s", "p") == before
        assert h.store.recall(A, "蓝色", now_ms=102).candidates
    else:
        table = {"origin": "origins", "operation": "operations", "candidate": "candidates"}[write]
        action = "UPDATE" if write == "candidate" else "INSERT"
        h.store._db.execute(f"CREATE TRIGGER synthetic_failure BEFORE {action} ON {table} BEGIN SELECT RAISE(ABORT,'synthetic'); END")
        before = h.m.budget_status("budget")
        with pytest.raises(sqlite3.IntegrityError): h.publish(candidate, auth)
        assert not h.store.list_memories(A)
        assert h.c.detail(A, candidate.candidate_id).text == BODY
        assert not h.store.operation_status(A, operation_id="publish", item_id="one")
        assert h.m.budget_status("budget") == before


def test_derived_only_revocation_preserves_pending_explicit_review_and_other_policy(h):
    a = h.feed("a")
    h.form({a: "input"}, siblings=(CandidateDraft("two", "待人工确认", "proposal", (EvidenceQuote(a, "input"),)),))
    pending = next(c for c in h.c.list(A) if c.item_key == "two")
    candidate = next(c for c in h.c.list(A) if c.item_key == "one")
    first = h.publish(candidate, uses=("ordinary",))
    h.feed(a, mask=1)
    assert memory(h, first).text is None
    assert h.c.detail(A, pending.candidate_id).text == "待人工确认"
    reviewed = h.c.accept(A, pending.candidate_id, 1, operation_id="review", item_id="one", memory_kind="fact", now_ms=102)
    assert memory(h, reviewed).retention == "explicit"


@pytest.mark.parametrize("first", ["publish", "revoke"])
@pytest.mark.parametrize("authority", ["policy", "source"])
def test_racing_publication_and_revocation_linearize_in_one_transaction(h, monkeypatch, first, authority):
    _, _, candidate = basic(h)
    auth = h.authorize()
    entered, release, following_started = threading.Event(), threading.Event(), threading.Event()
    results, errors = [], []
    if first == "publish":
        original = h.c._publish_eligible
        def pause(*args, **kwargs):
            entered.set()
            assert release.wait(10)
            return original(*args, **kwargs)
        monkeypatch.setattr(h.c, "_publish_eligible", pause)
    else:
        original = h.c.derived_authorization if authority == "policy" else __import__("eidema.candidates", fromlist=["_invalidate_source_change"])._invalidate_source_change
        def pause(*args, **kwargs):
            result = original(*args, **kwargs)
            entered.set()
            assert release.wait(10)
            return result
        if authority == "policy": monkeypatch.setattr(h.c, "derived_authorization", pause)
        else: monkeypatch.setattr(__import__("eidema.candidates", fromlist=["_invalidate_source_change"]), "_invalidate_source_change", pause)
    def publish():
        try: results.append(h.publish(candidate, auth))
        except BaseException as exc: errors.append(exc)
    def revoke():
        try:
            if authority == "policy": h.c.set_derived_policy_enabled(A, auth.authorization_id, auth.generation, enabled=False)
            else: h.feed("a", mask=0)
        except BaseException as exc: errors.append(exc)
    starter = threading.Thread(target=publish if first == "publish" else revoke)
    def second():
        following_started.set()
        (revoke if first == "publish" else publish)()
    follower = threading.Thread(target=second)
    starter.start()
    assert entered.wait(5)
    follower.start()
    assert following_started.wait(5)
    release.set()
    starter.join(10)
    follower.join(10)
    assert not starter.is_alive() and not follower.is_alive()
    if first == "publish":
        assert len(results) == 1 and not errors
        assert memory(h, results[0]).text is None
    else:
        assert not results and len(errors) == 1 and isinstance(errors[0], MemoryConflict)
        assert h.c.detail(A, candidate.candidate_id).state == "pending"


class VectorEmbedder:
    version = "synthetic-dependent-vectors"
    dimensions = 2
    def split_passage(self, text): return [text]
    def embed_passages(self, texts): return [[1.0, 0.0] for _ in texts]
    def embed_query(self, query): return [1.0, 0.0]


@pytest.mark.parametrize("during", ["index", "query"])
def test_late_vector_work_and_query_delivery_cannot_revive_unavailable_item(tmp_path, during):
    embedder = VectorEmbedder()
    h = Harness(tmp_path / "late.sqlite", embedder)
    h.stream()
    entered, release = threading.Event(), threading.Event()
    try:
        a, _, candidate = basic(h)
        result = h.publish(candidate)
        if during == "query": assert h.store.run_index_batch().indexed == 1
        original = embedder.embed_passages if during == "index" else embedder.embed_query
        def block(value):
            entered.set()
            assert release.wait(10)
            return original(value)
        if during == "index": embedder.embed_passages = block
        else: embedder.embed_query = block
        results, errors = [], []
        def work():
            try: results.append(h.store.run_index_batch() if during == "index" else h.store.recall(A, "unmatched", now_ms=101))
            except BaseException as exc: errors.append(exc)
        worker = threading.Thread(target=work)
        worker.start()
        assert entered.wait(5)
        h.feed(a, mask=0)
        release.set()
        worker.join(10)
        assert not worker.is_alive() and not errors
        assert results[0].stale == 1 if during == "index" else not results[0].candidates
        assert not h.store._db.execute("SELECT 1 FROM embeddings").fetchone()
        assert memory(h, result).text is None
    finally:
        release.set()
        h.store.close()


def test_semantic_top_k_filters_purpose_before_vector_scan(h):
    embedder = VectorEmbedder()
    h.store.configure_embedder(embedder)
    a = h.feed("a")
    h.form({a: "input"}, siblings=tuple(CandidateDraft(str(i), "hidden", "proposal", (EvidenceQuote(a, "input"),)) for i in range(24)))
    auth = h.authorize()
    for candidate in h.c.list(A): h.publish(candidate, auth, uses=("lookup",), op=candidate.candidate_id)
    explicit = h.store.remember(A, S, operation_id="explicit", item_id="one", text="visible", now_ms=2)
    while h.store.run_index_batch(limit=100).attempted: pass
    result = h.store.recall(A, "unmatched", now_ms=102, limit=1)
    assert result.candidates[0].memory_id == explicit.memory_id
    assert result.coverage.scanned_vectors == 1


def test_inflight_output_task_is_stale_and_fresh_output_revision_can_form(h):
    a = h.feed("a")
    first = h.publish(h.form({a: "source"}))
    output = SourceSpan("synthetic-derived", "inflight-output", 1)
    h.store.register_recall_use(A, [RecallReference(first.memory_id, 1)], source=output, now_ms=101)
    h.stream("next")
    h.feed(output, stream="next")
    task = h.m.prepare(A, "next", "p")
    attempt = h.m.reserve_attempt(A, task.task_id, reservation_key="one", window_id="budget", reserved=Usage(2, 2, 2), now_ms=2).attempt
    before = h.m.budget_status("budget")
    h.feed("a", 2)
    result = h.c.commit(A, attempt.attempt_id, [CandidateDraft("one", "stale result", "proposal", (EvidenceQuote(output, "output"),))], canonical_texts={output: "output"}, now_ms=3)
    assert result.status == "stale" and not result.candidates
    assert h.m.budget_status("budget") == before
    fresh = h.feed("inflight-output", 2, stream="next")
    candidate = h.form({fresh: "genuinely new output"}, stream="next", pipeline="p2")
    assert h.publish(candidate, h.authorize(stream="next", pipeline="p2", version="v2"), op="new-output").status == "published"


def test_policy_revoke_rolls_back_with_all_content_if_purge_fails(h):
    _, _, candidate = basic(h)
    auth = h.authorize()
    result = h.publish(candidate, auth)
    h.store._db.execute("CREATE TRIGGER synthetic_failure BEFORE DELETE ON search_documents BEGIN SELECT RAISE(ABORT,'synthetic'); END")
    with pytest.raises(sqlite3.IntegrityError): h.c.set_derived_policy_enabled(A, auth.authorization_id, auth.generation, enabled=False)
    assert h.c.derived_authorization(A, auth.authorization_id) == auth and memory(h, result).text == BODY


def test_multisource_invalidity_never_retires_other_necessary_input(h):
    a, b = h.feed("a"), h.feed("b")
    candidate = h.form({a: "A", b: "B"})
    result = h.publish(candidate)
    h.feed("a", 2)
    assert memory(h, result).text is None
    assert h.m.lookup_input(A, "s", b).source == b
    assert b not in {r.source for r in h.store.source_retirements(A)}


def test_diamond_and_cycle_reach_all_outputs_without_co_use_deletion(h):
    a = h.feed("a")
    first = h.publish(h.form({a: "A"}))
    left, right = (SourceSpan("synthetic-derived", name, 1) for name in ("left", "right"))
    for output in (left, right): h.store.register_recall_use(A, [RecallReference(first.memory_id, 1)], source=output, now_ms=101)
    h.stream("diamond")
    for output in (left, right): h.feed(output, stream="diamond")
    candidate = h.form({left: "left", right: "right"}, stream="diamond")
    second = h.publish(candidate, h.authorize(stream="diamond"), op="diamond")
    # A directed cycle is possible when the Host records a prior synthetic
    # output's dependency after formation. Its identity/version is still fixed.
    h.store.register_recall_use(A, [RecallReference(second.memory_id, 1)], source=a, now_ms=101)
    h.feed(a, mask=0)
    assert memory(h, first).text is None and memory(h, second).text is None
    assert memory(h, first).row_version == 2 and memory(h, second).row_version == 2


def test_busy_cleanup_and_restart_erase_managed_content_terms_vectors_and_hashes(tmp_path):
    path = tmp_path / "cleanup.sqlite"
    h = Harness(path, VectorEmbedder())
    h.stream()
    a, _, candidate = basic(h)
    fingerprint = h.store._db.execute("SELECT fingerprint FROM candidate_submissions").fetchone()[0].encode()
    reader = sqlite3.connect(path)
    reader.execute("BEGIN")
    reader.execute("SELECT * FROM candidates").fetchall()
    result = h.publish(candidate)
    h.store.run_index_batch()
    sentinel = struct.pack("2f", 0.123456, 0.654321)
    h.store._db.execute("UPDATE embeddings SET vector=?", (sentinel,))
    h.feed(a, mask=0)
    assert h.store.status(A).cleanup_pending and not h.store.cleanup()
    assert memory(h, result).text is None
    h.store.close()
    reader.close()
    with MemoryStore(path) as reopened:
        assert not reopened.status(A).cleanup_pending
        assert reopened.detail(A, result.memory_id).memory.text is None
    data = path.read_bytes() + (Path(str(path) + "-wal").read_bytes() if Path(str(path) + "-wal").exists() else b"")
    for value in (BODY.encode(), COND.encode(), "蓝色".encode(), "面试".encode(), fingerprint, sentinel): assert value not in data


def schema6_database(path):
    from test_candidate_review import schema5_database
    old = path.with_suffix(".schema5")
    before = schema5_database(old)
    fixture = Path(__file__).parent / "fixtures/schema-6.sql"
    assert hashlib.sha256(fixture.read_bytes()).hexdigest() == "b35c817fa2b4de51bc21e9db9d0b63e74053dced2553bba7667e6e7d70c3604f"
    with sqlite3.connect(path) as db:
        db.executescript(fixture.read_text(encoding="utf-8"))
        for table, rows in before.items():
            if table == "sqlite_sequence": continue
            for row in rows:
                if table == "origins": row = (*row, None)
                if table == "operations": row = (*row, None, None)
                if table == "maintenance_clock": db.execute("UPDATE maintenance_clock SET last_reservation_ms=?", (row[1],))
                else: db.execute("INSERT INTO " + table + " VALUES(" + ",".join("?" for _ in row) + ")", row)
        original = db.execute("SELECT * FROM memories WHERE memory_id='saved'").fetchone()
        reviewed_memory = ("reviewed-memory", "reviewed-memory", *original[2:])
        db.execute("INSERT INTO memories VALUES(" + ",".join("?" for _ in reviewed_memory) + ")", reviewed_memory)
        pending = db.execute("SELECT * FROM candidates WHERE candidate_id='pending'").fetchone()
        reviewed_candidate = ("reviewed", *pending[1:3], "reviewed", None, pending[5], None, pending[7], 2, "accepted", None, "inactive")
        db.execute("INSERT INTO candidates VALUES(" + ",".join("?" for _ in reviewed_candidate) + ")", reviewed_candidate)
        for edge in db.execute("SELECT * FROM candidate_evidence WHERE candidate_id='pending'").fetchall():
            db.execute("INSERT INTO candidate_evidence VALUES(" + ",".join("?" for _ in edge) + ")", ("reviewed", *edge[1:]))
        db.execute("INSERT INTO origins(memory_id,candidate_id) VALUES('reviewed-memory','reviewed')")
        db.execute("INSERT INTO receipts VALUES('reviewed-memory','synthetic reviewed receipt')")
        db.execute("INSERT INTO operations VALUES('synthetic-user','review','one','candidate_accept','reviewed-memory','accepted','synthetic-id-only-fingerprint','reviewed',10)")
        db.execute("INSERT INTO embeddings VALUES('saved',1,'synthetic',0,2,?)", (struct.pack("2f", 1, 0),))
        db.execute("UPDATE store_state SET change_seq=42")
        assert not db.execute("PRAGMA foreign_key_check").fetchall()
        tables = [r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE '%fts%' AND name<>'sqlite_sequence'")]
        return {table: db.execute("SELECT * FROM " + table).fetchall() for table in tables}


@pytest.mark.parametrize("fault", [None, "ddl", "memory-copy", "candidate-copy"])
def test_real_schema6_migration_preserves_every_authority_cache_and_rolls_back(tmp_path, monkeypatch, fault):
    from eidema import store as module
    path = tmp_path / "schema6.sqlite"
    before = schema6_database(path)
    real_files = module.files
    if fault:
        class Broken:
            def joinpath(self, name): return self
            def read_text(self, **kwargs):
                schema = real_files("eidema").joinpath("schema.sql").read_text(**kwargs)
                table = "memories" if fault == "memory-copy" else "candidates"
                return schema + ("\nINVALID SYNTHETIC SQL;" if fault == "ddl" else f"\nCREATE TRIGGER fail_copy BEFORE INSERT ON {table} BEGIN SELECT RAISE(ABORT,'synthetic'); END;")
        monkeypatch.setattr(module, "files", lambda package: Broken())
        with pytest.raises(sqlite3.DatabaseError): MemoryStore(path)
        with sqlite3.connect(path) as db:
            for table, rows in before.items(): assert db.execute("SELECT * FROM " + table).fetchall() == rows
            assert not db.execute("PRAGMA foreign_key_check").fetchall()
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name IN ('memories_previous','candidates_previous','derived_authorizations')").fetchone()
        monkeypatch.setattr(module, "files", real_files)
    with MemoryStore(path) as store:
        assert store._db.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        assert not store._db.execute("PRAGMA foreign_key_check").fetchall()
        for table, rows in before.items():
            expected = rows
            if table == "memories": expected = [(*r, "explicit", None, 3, None, None) for r in rows]
            if table in ("source_states", "source_changes"): expected = [(*r, 0) for r in rows]
            if table == "store_state": expected = [(r[0], 19, *r[2:]) for r in rows]
            if table == "formation_inputs": expected = [(*r, "incremental") for r in rows]
            if table == "formation_tasks": expected = [(*r, "warm", 0) for r in rows]
            if table == "formation_attempts": expected = [(*r, None) for r in rows]
            assert [tuple(r) for r in store._db.execute("SELECT * FROM " + table)] == schema19_rows(table, expected)
        assert not store._db.execute("SELECT 1 FROM derived_authorizations").fetchone()
        assert store._db.execute("SELECT count(*) FROM retrieval_fts WHERE retrieval_fts MATCH 'unicode'").fetchone()[0] == 1
        assert store._db.execute("SELECT document_key FROM retrieval_documents WHERE document_id=42").fetchone()[0] == "candidate-uuid"
