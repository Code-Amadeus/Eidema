"""Local source comparisons. Synthetic records/adapters, zero external calls."""
from dataclasses import asdict, replace
import json

import pytest

from eidema import (
    AccessScope, MemoryScope, SourceSpan, SourceChange, SourceInput, MemoryStore,
    Maintenance, Candidates, Retrieval, CandidateDraft, EvidenceQuote, CandidateReference,
    ComparisonDraft, Comparison, Comparisons, ComparisonExecutor, ComparisonView, ComparisonResult,
    FormationExecutor, SourceContent, PreparedCall, ProviderResult, AdoptionDecision, ExecutorLimits,
    RecallReference, BudgetWindow, Usage, MemoryConflict, MemoryNotFound, MemoryValidationError,
    parse_comparison_v1, parse_formation_v2,
)

A = AccessScope("synthetic-comparison-user", "comparison-role", "comparison-project")
PRIVATE = MemoryScope("character", A.user_id, A.character_id)
SHARED = MemoryScope("shared", A.user_id)
PROJECT = MemoryScope("project", A.user_id, A.character_id, A.project_id)
OLD = "条件：展示用のみ。弟の銀色クリップは幅18ミリ😀。"
NEW = "展示用的银色夹子，刚才报错了：宽度应为21毫米。"
LQUOTE = "幅18ミリ😀"
RQUOTE = "宽度应为21毫米"
CONDITION = "条件：展示用のみ"
STATEMENT = "合成比较报告：展示用银色夹子的两次尺寸报告不同，后者明确报告更正。"
KINDS = ("reported_change", "reported_correction", "coexisting", "unresolved")


def item(kind="reported_correction", *, left="s1", right="s0", support=True, statement=STATEMENT):
    result = {"statement": statement, "comparison_kind": kind,
        "left": {"source_id": left, "quote": LQUOTE}, "right": {"source_id": right, "quote": RQUOTE}}
    if support: result["support"] = [{"source_id": left, "quote": CONDITION}]
    return result


def response(items=None, complete=True):
    return json.dumps({"complete": complete, "items": [item()] if items is None else items}, ensure_ascii=False)


class Reader:
    def __init__(self, store, texts): self.store, self.texts, self.calls, self.hook = store, texts, [], None
    def read(self, source, **limits):
        assert not self.store._db.in_transaction
        self.calls.append(source)
        if self.hook: self.hook(source)
        return SourceContent(source.source, self.texts[source.source], "user", "synthetic-reporter")


class Provider:
    pipeline_version = "synthetic-comparison-v1"
    def __init__(self, store):
        self.store, self.prepares, self.calls, self.hook = store, [], [], None
        self.content, self.finish = response(), "stop"
        self.actual = Usage(9, 5, 1)
    def prepare(self, sources, **limits):
        assert not self.store._db.in_transaction
        payload = json.dumps([asdict(source) for source in sources], ensure_ascii=False).encode()
        self.prepares.append((sources, payload))
        return PreparedCall(self.pipeline_version, payload, Usage(40, 20, 3))
    def generate(self, payload, **limits):
        assert not self.store._db.in_transaction and payload is self.prepares[-1][1]
        self.calls.append(payload)
        if self.hook: self.hook()
        return ProviderResult(self.content, self.finish, self.actual)


class Embedder:
    version, dimensions = "synthetic-comparison-vectors", 2
    def split_passage(self, text): return [text]
    def embed_passages(self, texts): return [[1.0, 0.0] for _ in texts]
    def embed_query(self, text): return [1.0, 0.0]


class Harness:
    def __init__(self, path, scope=PRIVATE, access=A, embedder=None):
        self.path, self.access, self.scope = path, access, scope
        self.store = MemoryStore(path, embedder=embedder)
        self.m, self.c, self.r, self.views = Maintenance(self.store), Candidates(self.store), Retrieval(self.store), Comparisons(self.store)
        self.m.register_stream(access, "comparison-stream", scope)
        self.m.configure_budget(BudgetWindow("comparison-budget", 0, 10000, 100, Usage(10000, 10000, 10000)))
        self.texts = {}
        self.reader, self.provider = Reader(self.store, self.texts), Provider(self.store)
        self.executor = ComparisonExecutor(self.store, self.reader, self.provider, authorized=lambda: True, clock=lambda: 10)
        self.clock = 100
    def feed(self, key, *, text=NEW, stream="comparison-stream", scope=None, access=None, revision=1, formation=True, lookup=True, mask=3, policy="comparison-source-policy"):
        access = self.access if access is None else access
        if scope is not None: self.m.register_stream(access, stream, scope)
        source = key if isinstance(key, SourceSpan) else SourceSpan("synthetic-comparison", key, revision)
        position = self.m.progress(access, stream, self.provider.pipeline_version).received_position + 1
        self.m.append_changes(access, stream, [SourceChange(position, source, "upsert", formation, policy, 7, lookup, mask)])
        self.texts[source] = text
        return source
    def sources(self):
        old = self.feed("earlier-report", text=OLD, stream="earlier-session", scope=self.scope)
        new = self.feed("later-report")
        return old, new, self.m.formation_input(self.access, old)
    def run(self, **options):
        return self.executor.step(self.access, "comparison-stream", self.provider.pipeline_version, window_id="comparison-budget", **options)
    def authorize(self, uses=("lookup", "ordinary"), *, selector=True):
        auth = self.c.register_derived_policy(self.access, "comparison-stream", policy_id="synthetic-comparison-policy", policy_version="1", pipeline_version=self.provider.pipeline_version)
        if not auth.enabled: auth = self.c.set_derived_policy_enabled(self.access, auth.authorization_id, auth.generation, enabled=True)
        if selector: self.executor.selector = lambda candidate: AdoptionDecision(auth.authorization_id, auth.generation, "fact", uses)
        return auth
    def publish(self, ref, auth, uses=("lookup", "ordinary"), operation="synthetic-comparison-publish"):
        return self.c.publish_derived(self.access, ref.candidate_id, ref.row_version,
            authorization_id=auth.authorization_id, expected_generation=auth.generation,
            operation_id=operation, item_id=ref.candidate_id, memory_kind="fact", uses=uses, now_ms=11)


@pytest.fixture
def h(tmp_path):
    value = Harness(tmp_path / "comparisons.sqlite")
    try: yield value
    finally: value.store.close()


def test_new_facades_and_executor_construction_perform_no_io():
    class Store:
        def __getattribute__(self, _): raise AssertionError("constructor touched store")
    class Adapter:
        def __getattribute__(self, _): raise AssertionError("constructor touched adapter")
    Comparisons(Store())
    ComparisonExecutor(Store(), Adapter(), Adapter())


@pytest.mark.parametrize("kind", KINDS)
def test_comparison_endpoints_and_condition_are_joint_support_without_changing_sources(h, kind):
    old, new, context = h.sources()
    h.provider.content = response([item(kind)])
    report = h.run(context_inputs=[context], materialize_raw=True)
    assert len(h.provider.calls) == 1 and len(report.candidates) == 1 and not report.published
    candidate = h.c.detail(A, report.candidates[0].candidate_id)
    assert candidate.kind == "proposal" and candidate.comparison.kind == kind
    assert candidate.comparison.left == replace(old, start_cp=OLD.index(LQUOTE), end_cp=OLD.index(LQUOTE)+len(LQUOTE))
    assert candidate.comparison.right == replace(new, start_cp=NEW.index(RQUOTE), end_cp=NEW.index(RQUOTE)+len(RQUOTE))
    assert len(candidate.evidence) == 3 and all(edge.role == "support" for edge in candidate.evidence)
    assert h.m.progress(A, "earlier-session", h.provider.pipeline_version).processed_position == 0
    assert h.m.progress(A, "comparison-stream", h.provider.pipeline_version).processed_position == 1
    assert [source.input_role for source in h.provider.prepares[0][0]] == ["incremental", "context"]
    assert h.views.find(A, [old, new]) == ComparisonResult(())
    assert not h.store.list_memories(A)
    assert h.m.formation_input(A, old) == context


def test_fixed_comparison_pipeline_publishes_indexes_queries_and_recovers_twice(tmp_path):
    h = Harness(tmp_path / "comparison-resume.sqlite", embedder=Embedder())
    try:
        old, new, context = h.sources()
        h.authorize()
        report = h.run(context_inputs=[context], materialize_raw=True)
        assert len(report.published) == 1
        ref = report.published[0]
        view = h.views.detail(A, ref)
        assert view.memory.text == STATEMENT and view.memory.retention == "dependent"
        assert view.comparison.kind == "reported_correction"
        assert h.views.find(A, [old, new]).items == (view,)
        h.store.close()
        for _ in range(2):
            with MemoryStore(h.path, embedder=Embedder()) as store:
                restored = Comparisons(store).detail(A, ref)
                assert restored.comparison == view.comparison and restored.memory.text == STATEMENT
                assert (restored.memory.memory_id, restored.memory.row_version, restored.memory.retention) == (ref.memory_id, ref.row_version, "dependent")
                resumed = ComparisonExecutor(store, None, None, authorized=lambda: True, clock=lambda: 30).resume(A, report.task_id)
                assert not resumed.generated
                assert Comparisons(store).find(A, [old]).items[0].comparison == view.comparison
                assert any(c.memory_id == ref.memory_id for c in store.recall(A, "クリップの寸法", now_ms=31).candidates)
        assert len(h.provider.calls) == 1 and len(h.reader.calls) == 2
    finally: h.store.close()


def test_same_source_two_distinct_fragments_are_valid_targets(h):
    source = h.feed("one-record", text=OLD + "\n" + NEW)
    h.provider.content = response([item(left="s0", support=False)])
    report = h.run()
    comparison = h.c.detail(A, report.candidates[0].candidate_id).comparison
    assert comparison.left.record_key == comparison.right.record_key == source.record_key
    assert comparison.left != comparison.right


@pytest.mark.parametrize("contract", ["ordinary", "comparison"])
def test_fixed_codecs_do_not_fallback_to_each_others_output(h, contract):
    h.sources()
    if contract == "ordinary":
        h.executor = FormationExecutor(h.store, h.reader, h.provider, authorized=lambda: True, clock=lambda: 10)
    else:
        h.provider.content = json.dumps({"complete": True, "items": [{"statement": "合成普通报告", "kind": "fact", "support": [{"source_id": "s0", "quote": RQUOTE}]}]})
    report = h.run()
    assert not report.candidates and len(h.provider.calls) == 1
    assert h.m.progress(A, "comparison-stream", h.provider.pipeline_version).processed_position == 0
    assert h.m.budget_status("comparison-budget").usage == Usage(9, 5, 1)


@pytest.mark.parametrize("shape", ["same-endpoint", "ambiguous", "unknown-alias", "coordinate", "enum", "partial", "truncated", "duplicate-json", "nan", "missing", "support-null"])
def test_malformed_or_incomplete_comparisons_reject_whole_batch_and_keep_charge(h, shape):
    old, _, context = h.sources()
    value = item()
    if shape == "same-endpoint": value["right"] = dict(value["left"])
    if shape == "ambiguous": h.texts[old] = OLD + LQUOTE
    if shape == "unknown-alias": value["left"]["source_id"] = "outside-batch"
    if shape == "coordinate": value["left"]["start_cp"] = 1
    if shape == "enum": value["comparison_kind"] = "replace_old_memory"
    if shape == "missing": del value["right"]
    if shape == "support-null": value["support"] = None
    h.provider.content = response([item(), value], complete=shape != "partial")
    if shape == "truncated": h.provider.finish = "length"
    if shape == "duplicate-json": h.provider.content = '{"complete":true,"complete":true,"items":[]}'
    if shape == "nan": h.provider.content = '{"complete":true,"items":[],"n":NaN}'
    report = h.run(context_inputs=[context])
    assert not report.candidates and not h.c.list(A)
    assert h.m.progress(A, "comparison-stream", h.provider.pipeline_version).processed_position == 0
    assert len(h.provider.calls) == 1 and h.m.budget_status("comparison-budget").usage == Usage(9, 5, 1)


def test_complete_empty_comparison_advances_once_without_creating_view(h):
    old, _, context = h.sources()
    h.provider.content = response([])
    report = h.run(context_inputs=[context])
    assert report.attempt.outcome == "no_candidates" and h.m.progress(A, "comparison-stream", h.provider.pipeline_version).processed_position == 1
    assert h.views.find(A, [old]) == ComparisonResult(())
    assert h.run().stage == "idle" and len(h.provider.calls) == 1


def create(h, key, *, scope=PRIVATE, access=A, uses=("lookup", "ordinary"), explicit=False,
           kind="coexisting", statement=STATEMENT, extra=()):
    stream, pipeline = "comparison-" + key, "direct-comparison-v1"
    left = h.feed(key + "-left", stream=stream, scope=scope, access=access, text=OLD)
    right = h.feed(key + "-right", stream=stream, access=access)
    task = h.m.prepare(access, stream, pipeline)
    h.clock += 1
    attempt = h.m.reserve_attempt(access, task.task_id, reservation_key="first", window_id="comparison-budget", reserved=Usage(2, 2, 1), now_ms=h.clock).attempt
    draft = CandidateDraft("one", statement, "proposal", tuple(extra), comparison=ComparisonDraft(kind, EvidenceQuote(left, LQUOTE), EvidenceQuote(right, RQUOTE)))
    submitted = h.c.commit(access, attempt.attempt_id, [draft], canonical_texts={left: OLD, right: NEW}, now_ms=h.clock, actual=Usage(1, 1, 0))
    candidate = submitted.candidates[0]
    if explicit:
        saved = h.c.accept(access, candidate.candidate_id, candidate.row_version, operation_id=key+"-accept", item_id="one", memory_kind="fact", now_ms=h.clock)
    else:
        auth = h.c.register_derived_policy(access, stream, policy_id=key, policy_version="1", pipeline_version=pipeline)
        auth = h.c.set_derived_policy_enabled(access, auth.authorization_id, auth.generation, enabled=True)
        saved = h.c.publish_derived(access, candidate.candidate_id, candidate.row_version,
            authorization_id=auth.authorization_id, expected_generation=auth.generation,
            operation_id=key+"-publish", item_id="one", memory_kind="fact", uses=uses, now_ms=h.clock)
    return RecallReference(saved.memory_id, saved.row_version), left, right, candidate


def change(h, source, stream, *, privacy=False):
    if privacy:
        position = h.m.progress(A, stream, "direct-comparison-v1").received_position + 1
        h.m.append_changes(A, stream, [SourceChange(position, source, "withdraw", False, "comparison-source-policy", 7, True, 3)])
    else:
        h.feed(replace(source, revision=source.revision+1), stream=stream, text="合成新修订。")


def test_find_half_open_targets_versions_duplicates_and_thousand_limit(h):
    ref, left, _, _ = create(h, "find-target")
    view = h.views.detail(A, ref)
    target = view.comparison.left
    for query in (left, target, replace(target, end_cp=target.start_cp+1)):
        assert len(h.views.find(A, [query]).items) == 1
    for query in (replace(left, revision=2), replace(left, namespace="another-namespace"),
                  replace(target, start_cp=target.end_cp, end_cp=target.end_cp+1),
                  replace(target, start_cp=target.start_cp-1, end_cp=target.start_cp)):
        assert h.views.find(A, [query]) == ComparisonResult(())
    assert len(h.views.find(A, [left]*1000).items) == 1
    targets = [SourceSpan("synthetic-comparison", "unmatched-"+str(i), 1) for i in range(999)] + [left]
    assert len(h.views.find(A, targets).items) == 1
    assert h.views.find(A, [left, target, left]).budget_omitted == 0
    with pytest.raises(MemoryValidationError): h.views.find(A, [left]*1001)


def test_find_budget_counts_only_available_matching_items_and_never_truncates(h):
    small, left, _, _ = create(h, "small", statement="短")
    large, other, _, _ = create(h, "large", statement="长"*50)
    result = h.views.find(A, [left, other], max_chars=1)
    assert [v.memory.memory_id for v in result.items] == [small.memory_id] and result.budget_omitted == 1
    assert result.items[0].memory.text == "短"
    assert h.views.find(A, [left, other], max_chars=0) == ComparisonResult((), 2)
    limited = h.views.find(A, [left, other], limit=1)
    assert [v.memory.memory_id for v in limited.items] == [large.memory_id] and limited.budget_omitted == 1


def test_scope_purpose_and_unavailable_filter_before_limit_and_omitted_count(h):
    legal, left, _, _ = create(h, "legal-shared", scope=SHARED)
    _, hidden, _, _ = create(h, "hidden-private")
    ordinary, ordinary_source, _, _ = create(h, "ordinary-shared", scope=SHARED, uses=("ordinary",))
    unavailable, stale, _, _ = create(h, "unavailable-shared", scope=SHARED)
    change(h, stale, "comparison-unavailable-shared")
    other = replace(A, character_id="other-comparison-role")
    result = h.views.find(other, [left, hidden, ordinary_source, stale], limit=1)
    assert [v.memory.memory_id for v in result.items] == [legal.memory_id] and result.budget_omitted == 0
    with pytest.raises(MemoryNotFound): h.views.detail(A, ordinary)
    assert h.views.detail(other, ordinary, purpose="ordinary").memory.memory_id == ordinary.memory_id
    with pytest.raises((MemoryConflict, MemoryNotFound)): h.views.detail(other, unavailable)
    with pytest.raises(MemoryNotFound): h.views.detail(replace(A, user_id="another-user"), legal)


@pytest.mark.parametrize("explicit", [False, True])
def test_chat_withdrawal_keeps_only_independently_saved_comparison_note(h, explicit):
    ref, left, _, _ = create(h, "chat-retention", explicit=explicit)
    before = h.views.detail(A, ref)
    change(h, left, "comparison-chat-retention", privacy=True)
    if explicit:
        view = h.views.detail(A, ref)
        assert view.memory.text == STATEMENT and view.memory.retention == "explicit"
        assert view.comparison == before.comparison
        assert h.views.find(A, [left]).items == (view,)
        with pytest.raises(MemoryValidationError, match="explicit_comparison_not_discardable"):
            h.views.discard(A, ref, operation_id="no-explicit-discard", item_id="one", now_ms=200)
    else:
        assert h.views.find(A, [left]) == ComparisonResult(())
        with pytest.raises((MemoryConflict, MemoryNotFound)): h.views.detail(A, ref)
    with pytest.raises(MemoryNotFound): h.m.lookup_input(A, "comparison-chat-retention", left)


def test_correct_new_head_does_not_inherit_old_comparison_binding(h):
    ref, left, _, _ = create(h, "user-correct", explicit=True)
    successor = h.store.correct(A, ref.memory_id, ref.row_version, operation_id="user-correct-note", item_id="one", mode="change", text="用户独立改写的新笔记。", now_ms=200)
    assert h.store.detail(A, successor.memory_id).memory.text == "用户独立改写的新笔记。"
    with pytest.raises(MemoryNotFound): h.views.detail(A, RecallReference(successor.memory_id, 1))
    assert h.views.find(A, [left]) == ComparisonResult(())


@pytest.mark.parametrize("which", ["left", "right"])
def test_normal_revision_of_either_necessary_target_withdraws_dependent_view(h, which):
    ref, left, right, _ = create(h, "target-revision")
    change(h, left if which == "left" else right, "comparison-target-revision")
    assert h.views.find(A, [left, right]) == ComparisonResult(())
    assert h.store.detail(A, ref.memory_id).memory.invalid_reason is not None
    with pytest.raises((MemoryConflict, MemoryNotFound)): h.views.detail(A, ref)


@pytest.mark.parametrize("privacy", [False, True])
def test_unrelated_context_ordinary_edit_vs_full_readset_privacy(h, privacy):
    old, new, context = h.sources()
    unrelated = h.feed("unrelated-comparison-context", stream="unrelated-session", scope=PRIVATE, text="合成无关背景。")
    extra_context = h.m.formation_input(A, unrelated)
    h.authorize()
    report = h.run(context_inputs=[context, extra_context])
    ref = report.published[0]
    change(h, unrelated, "unrelated-session", privacy=privacy)
    if privacy:
        assert h.views.find(A, [old, new]) == ComparisonResult(())
    else:
        assert h.views.detail(A, ref).memory.text == STATEMENT
        assert len(h.views.find(A, [old, new]).items) == 1


@pytest.mark.parametrize("phase", ["before", "generate"])
def test_changed_target_snapshot_never_commits_and_real_late_usage_is_retained(h, phase):
    old, _, context = h.sources()
    if phase == "before":
        h.m.prepare(A, "comparison-stream", h.provider.pipeline_version, context_inputs=[context])
        change(h, old, "earlier-session")
        report = h.run()
    else:
        h.provider.hook = lambda: change(h, old, "earlier-session")
        report = h.run(context_inputs=[context])
    assert not report.candidates and not h.c.list(A)
    assert len(h.provider.calls) == (0 if phase == "before" else 1)
    assert h.m.progress(A, "comparison-stream", h.provider.pipeline_version).processed_position == 0
    assert h.m.budget_status("comparison-budget").usage == (Usage() if phase == "before" else Usage(9, 5, 1))


def test_discard_is_versioned_idempotent_preserves_adoption_receipt_and_inputs(h):
    ref, left, right, candidate = create(h, "discard-main")
    independent = h.store.remember(A, PRIVATE, operation_id="keep-independent", item_id="one", text="合成独立记忆。", now_ms=150)
    original_receipt = tuple(h.store._db.execute("SELECT * FROM operations WHERE candidate_id=?", (candidate.candidate_id,)).fetchone())
    source_rows = [tuple(row) for row in h.store._db.execute("SELECT * FROM source_states")]
    result = h.views.discard(A, ref, operation_id="discard-view", item_id="one", now_ms=200)
    assert result.status == "discarded" and result.row_version == ref.row_version+1 and not result.replayed
    row = h.store.detail(A, ref.memory_id).memory
    assert row.text is None and row.invalid_reason == "comparison_discarded" and row.updated_at_ms == 200
    assert [tuple(r) for r in h.store._db.execute("SELECT * FROM source_states")] == source_rows
    assert h.m.formation_input(A, left) and h.m.formation_input(A, right)
    assert h.store.source_exclusions(A) == ()
    assert h.store.detail(A, independent.memory_id).memory.text == "合成独立记忆。"
    assert tuple(h.store._db.execute("SELECT * FROM operations WHERE candidate_id=?", (candidate.candidate_id,)).fetchone()) == original_receipt
    op = h.store._db.execute("SELECT candidate_id,memory_id FROM operations WHERE operation_id='discard-view'").fetchone()
    assert op[0] is None and op[1] == ref.memory_id
    replay = h.views.discard(A, ref, operation_id="discard-view", item_id="one", now_ms=999)
    assert replay.status == "discarded" and replay.row_version == 2 and replay.replayed
    assert h.store.detail(A, ref.memory_id).memory.updated_at_ms == 200
    for changed in (replace(ref, row_version=2), RecallReference(independent.memory_id, 1)):
        with pytest.raises(MemoryConflict, match="operation_key_reused"):
            h.views.discard(A, changed, operation_id="discard-view", item_id="one", now_ms=201)
    with pytest.raises(MemoryConflict, match="stale_comparison_reference"):
        h.views.discard(A, ref, operation_id="stale-discard", item_id="one", now_ms=201)
    with pytest.raises(MemoryConflict, match="comparison_unavailable"):
        h.views.discard(A, replace(ref, row_version=2), operation_id="new-unavailable-discard", item_id="one", now_ms=201)
    assert h.views.find(A, [left, right]) == ComparisonResult(())


def test_discard_replay_keeps_original_post_version_after_later_user_correction(h):
    ref, left, _, _ = create(h, "discard-receipt")
    first = h.views.discard(A, ref, operation_id="discard-receipt", item_id="one", now_ms=200)
    corrected = h.store.correct(A, ref.memory_id, first.row_version, operation_id="correct-after-discard", item_id="one", text="用户明确写入的新事实。", mode="change", now_ms=300)
    assert h.store.detail(A, ref.memory_id).memory.row_version > first.row_version
    replay = h.views.discard(A, ref, operation_id="discard-receipt", item_id="one", now_ms=400)
    assert replay.row_version == first.row_version == 2
    assert h.store.operation_status(A, operation_id="discard-receipt", item_id="one").row_version is None
    with pytest.raises(MemoryNotFound): h.views.detail(A, RecallReference(corrected.memory_id, 1))
    assert h.views.find(A, [left]) == ComparisonResult(())


def test_discard_needs_scope_and_version_but_not_lookup_use(h):
    ref, left, _, _ = create(h, "ordinary-discard", uses=("ordinary",))
    with pytest.raises(MemoryNotFound): h.views.detail(A, ref)
    with pytest.raises(MemoryNotFound):
        h.views.discard(replace(A, character_id="unrelated-role"), ref, operation_id="deny-scope", item_id="one", now_ms=200)
    assert h.views.discard(A, ref, operation_id="ordinary-discard", item_id="one", now_ms=200).status == "discarded"
    assert h.m.formation_input(A, left)


def test_true_forget_after_discard_retires_keys_without_resurrection(h):
    ref, left, _, _ = create(h, "forget-discard")
    h.views.discard(A, ref, operation_id="discard-then-forget", item_id="one", now_ms=200)
    h.store.forget(A, ref.memory_id, 2, operation_id="real-forget-comparison", item_id="one", now_ms=300)
    retired = h.views.discard(A, ref, operation_id="discard-then-forget", item_id="one", now_ms=400)
    assert retired.status == "retired" and retired.row_version is None
    with pytest.raises(MemoryConflict, match="operation_key_reused"):
        h.views.discard(A, replace(ref, row_version=2), operation_id="discard-then-forget", item_id="one", now_ms=401)
    assert h.views.find(A, [left]) == ComparisonResult(())
    with pytest.raises(MemoryNotFound): h.store.detail(A, ref.memory_id)


@pytest.mark.parametrize("action", ["discard", "forget"])
def test_cleared_candidate_never_redelivers_comparison_relation_after_memory_erasure(h, action):
    ref, _, _, candidate = create(h, "erased-candidate-binding")
    assert h.views.detail(A, ref).comparison.kind == "coexisting"
    if action == "discard":
        h.views.discard(A, ref, operation_id="erase-view", item_id="one", now_ms=200)
    else:
        h.store.forget(A, ref.memory_id, 1, operation_id="forget-view", item_id="one", now_ms=200)
    metadata = h.c.detail(A, candidate.candidate_id)
    assert metadata.text is None and metadata.comparison is None
    assert metadata.task_id and metadata.attempt_id


def test_comparison_fingerprint_ignores_support_order_but_binds_direction_and_kind(h):
    old, new, context = h.sources()
    task = h.m.prepare(A, "comparison-stream", h.provider.pipeline_version, context_inputs=[context])
    attempt = h.m.reserve_attempt(A, task.task_id, reservation_key="direct", window_id="comparison-budget", reserved=Usage(4, 4, 1), now_ms=10).attempt
    left, right = EvidenceQuote(old, LQUOTE), EvidenceQuote(new, RQUOTE)
    extras = (EvidenceQuote(old, CONDITION), EvidenceQuote(new, "展示用的银色夹子"), left)
    draft = CandidateDraft("semantic-binding", STATEMENT, "event", extras,
        comparison=ComparisonDraft("reported_change", left, right))
    first = h.c.commit(A, attempt.attempt_id, [draft], canonical_texts={old: OLD, new: NEW}, now_ms=10)
    candidate = h.c.detail(A, first.candidates[0].candidate_id)
    assert candidate.kind == "event" and len(candidate.evidence) == 4
    replay = h.c.commit(A, attempt.attempt_id, [replace(draft, supports=tuple(reversed(extras)))], canonical_texts={old: OLD, new: NEW}, now_ms=10)
    assert replay.replayed and replay.candidates == first.candidates
    for changed in (replace(draft, comparison=ComparisonDraft("reported_change", right, left)),
                    replace(draft, comparison=replace(draft.comparison, kind="reported_correction"))):
        with pytest.raises(MemoryConflict, match="candidate_submission_conflict"):
            h.c.commit(A, attempt.attempt_id, [changed], canonical_texts={old: OLD, new: NEW}, now_ms=10)
    assert h.c.detail(A, candidate.candidate_id).comparison == candidate.comparison
    row = h.store._db.execute("SELECT * FROM candidate_comparisons").fetchone()
    assert row["left_ordinal"] != row["right_ordinal"]
    assert candidate.evidence[row["left_ordinal"]].source == candidate.comparison.left
    assert candidate.evidence[row["right_ordinal"]].source == candidate.comparison.right


def test_comparison_table_only_binds_existing_evidence_and_enforces_composite_foreign_keys(h):
    import sqlite3
    old, _, context = h.sources()
    report = h.run(context_inputs=[context])
    cid = report.candidates[0].candidate_id
    assert [row[1] for row in h.store._db.execute("PRAGMA table_info(candidate_comparisons)")] == ["candidate_id", "comparison_kind", "left_ordinal", "right_ordinal"]
    keys = h.store._db.execute("PRAGMA foreign_key_list(candidate_comparisons)").fetchall()
    assert sum(row[2] == "candidate_evidence" for row in keys) == 4
    for update in ("left_ordinal=9999", "right_ordinal=left_ordinal", "comparison_kind='force_replace'"):
        with pytest.raises(sqlite3.IntegrityError):
            h.store._db.execute("UPDATE candidate_comparisons SET " + update + " WHERE candidate_id=?", (cid,))
    assert not h.store._db.execute("PRAGMA foreign_key_check").fetchall()
    assert h.m.formation_input(A, old)


@pytest.mark.parametrize("privacy", [False, True])
def test_extra_necessary_support_and_independent_comparison_share_correct_lifecycle(h, privacy):
    sources = [h.feed("joint-"+str(i), text=text) for i,text in enumerate((OLD, NEW, "独立左项6毫米。", "独立右项9毫米。", "先行条件：同一展架。"))]
    texts = {source: text for source,text in zip(sources,(OLD,NEW,"独立左项6毫米。","独立右项9毫米。","先行条件：同一展架。"))}
    task = h.m.prepare(A, "comparison-stream", h.provider.pipeline_version)
    attempt = h.m.reserve_attempt(A, task.task_id, reservation_key="joint", window_id="comparison-budget", reserved=Usage(5, 5, 1), now_ms=10).attempt
    drafts = [
        CandidateDraft("root", STATEMENT, "proposal", (EvidenceQuote(sources[4], texts[sources[4]]),), comparison=ComparisonDraft("reported_correction", EvidenceQuote(sources[0],LQUOTE), EvidenceQuote(sources[1],RQUOTE))),
        CandidateDraft("independent", "独立的两项并存报告。", "proposal", (), comparison=ComparisonDraft("coexisting", EvidenceQuote(sources[2],texts[sources[2]]), EvidenceQuote(sources[3],texts[sources[3]]))),
    ]
    result = h.c.commit(A, attempt.attempt_id, drafts, canonical_texts=texts, now_ms=10)
    auth = h.authorize(selector=False)
    published = {h.c.detail(A, ref.candidate_id).item_key: h.publish(ref, auth) for ref in result.candidates}
    root = RecallReference(published["root"].memory_id, 1)
    independent = RecallReference(published["independent"].memory_id, 1)
    # Extra necessary context is not falsely presented as one of the two targets.
    assert h.views.find(A, [sources[4]]) == ComparisonResult(())
    change(h, sources[4], "comparison-stream", privacy=privacy)
    with pytest.raises((MemoryConflict, MemoryNotFound)): h.views.detail(A, root)
    if privacy:
        with pytest.raises((MemoryConflict, MemoryNotFound)): h.views.detail(A, independent)
    else:
        assert h.views.detail(A, independent).memory.text == "独立的两项并存报告。"


@pytest.mark.parametrize("action", ["discard", "forget"])
def test_discard_directed_outputs_vs_true_forget_full_readset(h, action):
    root, left, right, _ = create(h, "cascade-root")
    output = SourceSpan("synthetic-comparison", "comparison-output", 1)
    h.store.register_recall_use(A, [root], source=output, now_ms=150)
    out = h.feed(output, stream="downstream-comparison", scope=PRIVATE, text="已引用比较的合成输出。")
    other = h.feed("downstream-independent-source", stream="downstream-comparison", text="独立原文仍有效。")
    task = h.m.prepare(A, "downstream-comparison", "downstream-v1")
    attempt = h.m.reserve_attempt(A, task.task_id, reservation_key="child", window_id="comparison-budget", reserved=Usage(3, 3, 1), now_ms=151).attempt
    result = h.c.commit(A, attempt.attempt_id, [
        CandidateDraft("dependent", "合成依赖输出。", "hypothesis", (EvidenceQuote(out,h.texts[out]),)),
        CandidateDraft("independent", "合成独立输出。", "hypothesis", (EvidenceQuote(other,h.texts[other]),)),
    ], canonical_texts={out:h.texts[out],other:h.texts[other]}, now_ms=151)
    auth = h.c.register_derived_policy(A,"downstream-comparison",policy_id="downstream",policy_version="1",pipeline_version="downstream-v1")
    auth = h.c.set_derived_policy_enabled(A,auth.authorization_id,auth.generation,enabled=True)
    children = {}
    for ref in result.candidates:
        key = h.c.detail(A,ref.candidate_id).item_key
        children[key] = h.c.publish_derived(A,ref.candidate_id,ref.row_version,authorization_id=auth.authorization_id,expected_generation=auth.generation,operation_id="child-publish",item_id=key,memory_kind="fact",uses=("lookup","ordinary"),now_ms=152)
    if action == "discard": h.views.discard(A,root,operation_id="discard-root",item_id="one",now_ms=200)
    else: h.store.forget(A,root.memory_id,1,operation_id="forget-root",item_id="one",now_ms=200)
    def available(child):
        try:
            memory = h.store.detail(A,child.memory_id).memory
            return memory.text is not None and memory.invalid_reason is None and memory.state == "active"
        except MemoryNotFound:
            return False
    assert not available(children["dependent"])
    assert available(children["independent"]) is (action == "discard")
    if action == "discard":
        assert h.store.source_exclusions(A) == ()
        assert h.m.formation_input(A,left) and h.m.formation_input(A,right) and h.m.formation_input(A,other)


@pytest.mark.parametrize("target", [None, "bad", SourceSpan("s","k",True), SourceSpan("s","k",1.0), SourceSpan("s","k",2**64), SourceSpan("s","k",1,0,2**64)])
def test_target_query_rejects_bad_shapes_before_sql(h, target):
    with pytest.raises(MemoryValidationError): h.views.find(A, [target])


@pytest.mark.parametrize("option,value", [("limit",True),("limit",0),("limit",1001),("max_chars",True),("max_chars",-1),("max_chars",131073),("purpose","formation")])
def test_comparison_query_budget_and_purpose_bounds(h, option, value):
    with pytest.raises(MemoryValidationError): h.views.find(A, [], **{option:value})


@pytest.mark.parametrize("version", [True,1.0,0,None])
def test_read_and_discard_references_reject_numeric_aliases(h, version):
    reference = RecallReference("synthetic-id", version)
    with pytest.raises(MemoryValidationError): h.views.detail(A,reference)
    with pytest.raises(MemoryValidationError): h.views.discard(A,reference,operation_id="bad-ref",item_id="one",now_ms=1)


@pytest.mark.parametrize("field", ["memory_id","record_key","revision","start_cp","scope","operation_id"])
def test_comparison_codec_cannot_delegate_target_identity_or_authority(field):
    value = item(support=False)
    value["left"][field] = "model-value"
    with pytest.raises(MemoryValidationError):
        parse_comparison_v1(response([value]), {"s0":SourceSpan("s","new",1),"s1":SourceSpan("s","old",1)})


@pytest.mark.parametrize("payload", [
    '{"complete":1,"items":[]}', '{"complete":true,"items":null}',
    '{"complete":true,"items":[],"extra":1}', '[]', 'true',
    '{"complete":true,"items":[]} trailing', '{"complete":true,"items":[Infinity]}',
    '{"complete":true,"items":[],"items":[]}',
])
def test_comparison_codec_rejects_nonexact_json_envelope(payload):
    with pytest.raises(MemoryValidationError): parse_comparison_v1(payload,{})


def test_comparison_item_limit_and_v2_shape_remain_separate():
    aliases = {"s0":SourceSpan("s","new",1),"s1":SourceSpan("s","old",1)}
    assert len(parse_comparison_v1(response([item()]*64),aliases)) == 64
    with pytest.raises(MemoryValidationError): parse_comparison_v1(response([item()]*65),aliases)
    with pytest.raises(MemoryValidationError): parse_formation_v2(response(),aliases)


@pytest.mark.parametrize("actual", [None, Usage()])
def test_unknown_and_actual_zero_comparison_failures_keep_distinct_accounting(h, actual):
    _, _, context = h.sources()
    h.provider.content, h.provider.actual = "invalid synthetic JSON", actual
    first = h.run(context_inputs=[context])
    assert not first.candidates and len(h.provider.calls) == 1
    assert h.m.budget_status("comparison-budget").usage == (Usage(40,20,3) if actual is None else Usage())
    assert h.run().stage == "replayed" and len(h.provider.calls) == 1
    assert h.m.budget_status("comparison-budget").calls == 1


def test_metadata_write_fault_rolls_back_whole_candidate_commit_but_keeps_fee(h):
    _, _, context = h.sources()
    h.store._db.execute("CREATE TRIGGER fail_comparison BEFORE INSERT ON candidate_comparisons BEGIN SELECT RAISE(ABORT,'synthetic'); END")
    report = h.run(context_inputs=[context])
    assert not report.candidates and not h.c.list(A)
    assert not h.store._db.execute("SELECT 1 FROM candidates").fetchone()
    assert not h.store._db.execute("SELECT 1 FROM candidate_submissions").fetchone()
    assert h.m.progress(A,"comparison-stream",h.provider.pipeline_version).processed_position == 0
    assert h.m.budget_status("comparison-budget").usage == Usage(9,5,1)


def test_discard_transaction_failure_restores_body_index_version_and_time(h, monkeypatch):
    ref, left, _, _ = create(h,"discard-atomic")
    before = h.store.detail(A,ref.memory_id).memory
    def fail(*args, **kwargs): raise RuntimeError("synthetic operation failure")
    with monkeypatch.context() as injected:
        injected.setattr(h.store,"_record",fail)
        with pytest.raises(RuntimeError):
            h.views.discard(A,ref,operation_id="discard-atomic",item_id="one",now_ms=200)
    assert h.views.detail(A,ref).memory == before
    assert not h.store.operation_status(A,operation_id="discard-atomic",item_id="one")
    assert h.m.formation_input(A,left) and h.store.source_exclusions(A) == ()


@pytest.mark.parametrize("fault", [False, True])
def test_schema8_migration_preserves_ordinary_fp_roles_content_fees_fts_and_rolls_back(tmp_path, monkeypatch, fault):
    import sqlite3
    from eidema import store as module
    path = tmp_path / "historical-schema8.sqlite"
    h = Harness(path,embedder=Embedder())
    old, new, context = h.sources()
    h.provider.content = json.dumps({"complete":True,"items":[{"statement":"legacy ordinary candidate","kind":"hypothesis","support":[{"source_id":"s0","quote":RQUOTE}]}]})
    h.executor = FormationExecutor(h.store,h.reader,h.provider,authorized=lambda:True,clock=lambda:10)
    formed = h.run(context_inputs=[context])
    pending = h.c.detail(A,formed.candidates[0].candidate_id)
    assert pending.comparison is None
    old_fp = "cf8dfded07a589498ec1a78b89fd832cdf85771a5255db461a45952d86e2c354"
    assert h.store._db.execute("SELECT fingerprint FROM candidate_submissions").fetchone()[0] == old_fp
    saved = h.store.remember(A,PRIVATE,operation_id="legacy-independent",item_id="one",text="synthetic legacy migration sentinel",now_ms=11)
    h.store.run_index_batch(access=A,references=[RecallReference(saved.memory_id,1)])
    for state in ("pending","reserved","unknown"):
        h.feed("legacy-"+state,stream=state,scope=PRIVATE,text="合成历史来源。")
        task = h.m.prepare(A,state,"legacy-pipeline",context_inputs=[context],max_attempts=2)
        if state != "pending":
            attempt = h.m.reserve_attempt(A,task.task_id,reservation_key="first",window_id="comparison-budget",reserved=Usage(2,2,1),now_ms=20 if state=="reserved" else 21).attempt
            if state=="unknown": h.m.finish_attempt(A,attempt.attempt_id,outcome="unknown")
    h.store.close()
    with sqlite3.connect(path) as db:
        # Remove schema9/10/11 additions to preserve the historical schema8 layout.
        assert db.execute("SELECT count(*) FROM candidate_comparisons").fetchone()[0] == 0
        db.execute("DROP VIEW memory_retirement_sources")
        db.execute("DROP TABLE candidate_comparisons")
        db.execute("DROP INDEX formation_one_active")
        db.execute("ALTER TABLE formation_tasks DROP COLUMN target_use_mask")
        db.execute("ALTER TABLE formation_tasks DROP COLUMN work_class")
        db.execute("CREATE UNIQUE INDEX formation_one_active ON formation_tasks(stream_id) WHERE state NOT IN ('done','stale')")
        db.execute("ALTER TABLE formation_attempts DROP COLUMN cold_dispatched_at_ms")
        db.execute("UPDATE store_state SET schema_version=8")
        names = [r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE '%fts%'")]
        before = {name:db.execute("SELECT * FROM "+name).fetchall() for name in names}
        columns = {name:[r[1] for r in db.execute("PRAGMA table_info("+name+")")] for name in names}
    real_files = module.files
    if fault:
        class Broken:
            def joinpath(self, name): return self
            def read_text(self, **options): return real_files("eidema").joinpath("schema.sql").read_text(**options)+"\nINVALID SYNTHETIC SQL;"
        monkeypatch.setattr(module,"files",lambda package:Broken())
        with pytest.raises(sqlite3.DatabaseError): MemoryStore(path)
        with sqlite3.connect(path) as db:
            assert all(db.execute("SELECT * FROM "+name).fetchall()==rows for name,rows in before.items())
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='candidate_comparisons'").fetchone()
        monkeypatch.setattr(module,"files",real_files)
    for _ in range(2):
        with MemoryStore(path) as store:
            for name,rows in before.items():
                expected=[]
                for row in rows:
                    data=list(row)
                    if name=="store_state":data[columns[name].index("schema_version")]=13
                    if name=="formation_tasks" and data[columns[name].index("state")]=="reserved":data[columns[name].index("state")]="unknown"
                    if name=="formation_attempts" and data[columns[name].index("outcome")]=="reserved":data[columns[name].index("outcome")]="unknown"
                    if name=="formation_tasks":data.extend(("warm",0))
                    if name=="formation_attempts":data.append(None)
                    expected.append(tuple(data))
                assert [tuple(r) for r in store._db.execute("SELECT * FROM "+name)] == expected
            assert not store._db.execute("SELECT 1 FROM candidate_comparisons").fetchone()
            assert not store._db.execute("PRAGMA foreign_key_check").fetchall()
            restored = Maintenance(store).task(A,formed.task_id)
            assert restored.input_roles == ("incremental","context")
            replay = Candidates(store).commit(A,formed.attempt.attempt_id,
                [CandidateDraft("0","legacy ordinary candidate","hypothesis",(EvidenceQuote(new,RQUOTE),))],canonical_texts={new:NEW},now_ms=10)
            assert replay.replayed and replay.candidates[0].candidate_id == pending.candidate_id
            assert Candidates(store).detail(A,pending.candidate_id).comparison is None
            assert store.detail(A,saved.memory_id).memory.text == "synthetic legacy migration sentinel"
            assert store.recall(A,"legacy",now_ms=30).candidates


def ordinary_derived(h, source, text, stream, key):
    pipeline = "ordinary-" + key
    task = h.m.prepare(A,stream,pipeline)
    h.clock += 1
    attempt = h.m.reserve_attempt(A,task.task_id,reservation_key="first",window_id="comparison-budget",reserved=Usage(2,2,1),now_ms=h.clock).attempt
    result = h.c.commit(A,attempt.attempt_id,[CandidateDraft("one","合成独立派生："+key,"hypothesis",(EvidenceQuote(source,text),))],canonical_texts={source:h.texts[source]},now_ms=h.clock)
    ref = result.candidates[0]
    auth = h.c.register_derived_policy(A,stream,policy_id=key,policy_version="1",pipeline_version=pipeline)
    auth = h.c.set_derived_policy_enabled(A,auth.authorization_id,auth.generation,enabled=True)
    saved = h.c.publish_derived(A,ref.candidate_id,ref.row_version,authorization_id=auth.authorization_id,expected_generation=auth.generation,operation_id="publish-"+key,item_id="one",memory_kind="fact",uses=("lookup","ordinary"),now_ms=h.clock)
    return RecallReference(saved.memory_id,1)


def accepted_with_originals_and_output(h):
    old,new,context = h.sources()
    formed = h.run(context_inputs=[context],materialize_raw=True)
    candidate = formed.candidates[0]
    saved = h.c.accept(A,candidate.candidate_id,candidate.row_version,operation_id="accept-interpretation",item_id="one",memory_kind="fact",now_ms=20)
    reference = RecallReference(saved.memory_id,1)
    originals = {h.r.detail(A,ref).source:ref for ref in formed.raw}
    independent = ordinary_derived(h,old,LQUOTE,"earlier-session","independent-original-assertion")
    output = SourceSpan("synthetic-comparison","interpretation-output",1)
    h.store.register_recall_use(A,[reference],source=output,now_ms=150)
    h.feed(output,stream="interpretation-output-stream",scope=PRIVATE,text="合成：此前引用了比较解释。")
    raw_output = h.r.materialize_source(A,h.m.lookup_input(A,"interpretation-output-stream",output),h.texts[output])
    dependent_output = ordinary_derived(h,output,h.texts[output],"interpretation-output-stream","dependent-on-interpretation")
    return reference,old,new,originals,independent,output,raw_output,dependent_output


@pytest.mark.parametrize("mode", ["change","error"])
def test_correcting_comparison_interpretation_preserves_originals_and_independent_assertions(h, mode):
    ref,old,new,raw,independent,output,raw_output,dependent = accepted_with_originals_and_output(h)
    source_rows = [tuple(row) for row in h.store._db.execute("SELECT * FROM source_states")]
    preview = h.store.prepare_mutation(A,ref.memory_id,1,operation_id="correct-interpretation",item_id="one",kind="correct")
    assert set(preview.source_spans) == {output}
    corrected = h.store.correct(A,ref.memory_id,1,operation_id="correct-interpretation",item_id="one",text="合成用户更正：这两条属于不同物件，以前的比较解释错了。",mode=mode,now_ms=200)
    for source in (old,new):
        assert h.r.detail(A,raw[source]).source == source
        assert h.m.formation_input(A,source).source == source
    assert h.store.detail(A,independent.memory_id).memory.text is not None
    assert h.store.detail(A,dependent.memory_id).memory.text is None
    with pytest.raises(MemoryNotFound): h.r.detail(A,raw_output)
    assert {retired.source for retired in h.store.source_retirements(A)} == {output}
    assert h.store.source_exclusions(A) == ()
    assert [tuple(row) for row in h.store._db.execute("SELECT * FROM source_states")] == source_rows
    with pytest.raises(MemoryNotFound): h.views.detail(A,RecallReference(corrected.memory_id,1))
    # A later real source revision still retires assertions that depend on it.
    change(h,old,"earlier-session")
    assert h.store.detail(A,independent.memory_id).memory.text is None
    with pytest.raises(MemoryNotFound): h.r.detail(A,raw[old])
    assert h.m.formation_input(A,replace(old,revision=2)).source.revision == 2


def test_true_forget_of_comparison_keeps_full_provenance_and_privacy_scope(h):
    ref,old,new,raw,independent,output,_,_ = accepted_with_originals_and_output(h)
    provenance = set(h.store._origin_sources(ref.memory_id))
    assert len(provenance) == 3
    preview = h.store.prepare_mutation(A,ref.memory_id,1,operation_id="forget-interpretation",item_id="one",kind="forget")
    assert provenance <= set(preview.source_spans) and output in preview.source_spans
    h.store.forget(A,ref.memory_id,1,operation_id="forget-interpretation",item_id="one",now_ms=200)
    assert provenance <= set(h.store.source_exclusions(A))
    for source in (old,new):
        with pytest.raises(MemoryNotFound): h.r.detail(A,raw[source])
        with pytest.raises(MemoryNotFound): h.m.formation_input(A,source)
    try: memory = h.store.detail(A,independent.memory_id).memory
    except MemoryNotFound: memory = None
    assert memory is None or memory.text is None


@pytest.mark.parametrize("origin", ["direct","candidate"])
def test_noncomparison_fact_correction_still_retires_assertion_source(h, origin):
    old,new,_ = h.sources()
    raw = h.r.materialize_source(A,h.m.lookup_input(A,"earlier-session",old),OLD)
    if origin == "direct":
        saved = h.store.remember(A,PRIVATE,operation_id="ordinary-explicit",item_id="one",text="包含比较字样的普通事实。",source=replace(old,start_cp=OLD.index(LQUOTE),end_cp=OLD.index(LQUOTE)+len(LQUOTE)),now_ms=1)
    else:
        task = h.m.prepare(A,"earlier-session","ordinary-explicit")
        attempt = h.m.reserve_attempt(A,task.task_id,reservation_key="first",window_id="comparison-budget",reserved=Usage(2,2,1),now_ms=10).attempt
        result = h.c.commit(A,attempt.attempt_id,[CandidateDraft("one","包含比较字样的普通事实。","proposal",(EvidenceQuote(old,LQUOTE),))],canonical_texts={old:OLD},now_ms=10)
        saved = h.c.accept(A,result.candidates[0].candidate_id,1,operation_id="ordinary-explicit",item_id="one",memory_kind="fact",now_ms=11)
    expected = set(h.store._origin_sources(saved.memory_id))
    preview = h.store.prepare_mutation(A,saved.memory_id,1,operation_id="correct-ordinary",item_id="one",kind="correct")
    assert set(preview.source_spans) == expected
    h.store.correct(A,saved.memory_id,1,operation_id="correct-ordinary",item_id="one",text="合成正常事实更正。",mode="error",now_ms=200)
    assert {retired.source for retired in h.store.source_retirements(A)} == expected
    with pytest.raises(MemoryNotFound): h.r.detail(A,raw)
    assert h.m.formation_input(A,new).source == new
