from schema19_test_support import historical_rows, schema19_rows, reconstruct_historical
"""Fixed auxiliary read sets. Fresh synthetic sources; zero external calls."""
from dataclasses import asdict, replace
import json

import pytest

from eidema import (
    AccessScope, MemoryScope, SourceSpan, SourceChange, SourceInput, MemoryStore,
    Maintenance, Candidates, Retrieval, BudgetWindow, Usage, RecallReference,
    FormationExecutor, SourceContent, PreparedCall, ProviderResult, AdoptionDecision,
    MemoryConflict, MemoryNotFound, MemoryValidationError,
)

A = AccessScope("synthetic-context-user", "context-role", "context-project")
PRIVATE = MemoryScope("character", A.user_id, A.character_id)
SHARED = MemoryScope("shared", A.user_id)
PROJECT = MemoryScope("project", A.user_id, A.character_id, A.project_id)
OLD = "弟の角形かごは、持ち手を含めて27センチ。"
NEW = "刚才那个尺寸说错了，应为29厘米。"


class Reader:
    def __init__(self, store, texts):
        self.store, self.texts, self.calls, self.hook = store, texts, [], None
    def read(self, item, **limits):
        assert not self.store._db.in_transaction
        self.calls.append(item)
        if self.hook: return self.hook(item)
        return SourceContent(item.source, self.texts[item.source], "user", "synthetic-reporter")


class Provider:
    pipeline_version = "context-pipeline"
    def __init__(self, store):
        self.store, self.prepares, self.calls, self.hook = store, [], [], None
        self.items = None
    def prepare(self, sources, **limits):
        assert not self.store._db.in_transaction
        payload = json.dumps([asdict(s) for s in sources], ensure_ascii=False).encode()
        self.prepares.append((sources, payload))
        return PreparedCall(self.pipeline_version, payload, Usage(30, 20, 2))
    def generate(self, payload, **limits):
        assert not self.store._db.in_transaction and payload is self.prepares[-1][1]
        self.calls.append(payload)
        if self.hook: self.hook()
        sources = self.prepares[-1][0]
        items = self.items if self.items is not None else [{"statement": "合成的有来源报告。", "kind": "hypothesis", "support": [{"source_id": s.source_id, "quote": s.text} for s in sources]}]
        return ProviderResult(json.dumps({"complete": True, "items": items}, ensure_ascii=False), actual=Usage(8, 4, 1))


class Harness:
    def __init__(self, path, scope=PRIVATE, embedder=None):
        self.path, self.scope = path, scope
        self.store = MemoryStore(path, embedder=embedder)
        self.m, self.c, self.r = Maintenance(self.store), Candidates(self.store), Retrieval(self.store)
        self.m.register_stream(A, "new-stream", scope)
        self.m.configure_budget(BudgetWindow("context-window", 0, 10000, 100, Usage(10000, 10000, 10000)))
        self.texts = {}
        self.reader, self.provider = Reader(self.store, self.texts), Provider(self.store)
        self.executor = FormationExecutor(self.store, self.reader, self.provider, authorized=lambda: True, clock=lambda: 10)
    def feed(self, key, *, stream="new-stream", scope=None, access=A, text=NEW, revision=1, formation=True, lookup=True, mask=3, policy="context-policy", recorded=7):
        if scope is not None: self.m.register_stream(access, stream, scope)
        source = key if isinstance(key, SourceSpan) else SourceSpan("synthetic-context", key, revision)
        pos = self.m.progress(access, stream, "context-pipeline").received_position + 1
        self.m.append_changes(access, stream, [SourceChange(pos, source, "upsert", formation, policy, recorded, lookup, mask)])
        self.texts[source] = text
        return source
    def run(self, *, stream="new-stream", **options):
        return self.executor.step(A, stream, "context-pipeline", window_id="context-window", **options)


class Embedder:
    version, dimensions = "synthetic-context-vectors", 2
    def split_passage(self, text): return [text]
    def embed_passages(self, texts): return [[1.0, 0.0] for _ in texts]
    def embed_query(self, text): return [1.0, 0.0]


def context(h, key="antecedent", **options):
    source = h.feed(key, stream="old-stream", scope=PRIVATE, text=OLD, **options)
    return h.m.formation_input(A, source)


def authorize(h, uses=("lookup", "ordinary"), selector=True):
    auth = h.c.register_derived_policy(A, "new-stream", policy_id="synthetic-context-policy", policy_version="1", pipeline_version="context-pipeline")
    if not auth.enabled: auth = h.c.set_derived_policy_enabled(A, auth.authorization_id, auth.generation, enabled=True)
    if selector: h.executor.selector = lambda item: AdoptionDecision(auth.authorization_id, auth.generation, "fact", uses)
    return auth


def publish(h, candidate, auth, uses=("lookup", "ordinary"), operation="synthetic-context-publish"):
    return h.c.publish_derived(A, candidate.candidate_id, candidate.row_version,
        authorization_id=auth.authorization_id, expected_generation=auth.generation,
        operation_id=operation, item_id=candidate.candidate_id, memory_kind="fact", uses=uses, now_ms=11)


@pytest.fixture
def h(tmp_path):
    item = Harness(tmp_path / "formation-context.sqlite")
    try: yield item
    finally: item.store.close()


def test_known_output_private_parent_cannot_form_shared_pending(tmp_path):
    h = Harness(tmp_path / "scope-parent.sqlite", SHARED)
    try:
        saved = h.store.remember(A, PRIVATE, operation_id="save-private", item_id="one", text="合成的私有父依据。", now_ms=1)
        output = SourceSpan("synthetic-context", "surface-shared-output", 1)
        h.store.register_recall_use(A, [RecallReference(saved.memory_id, saved.row_version)], source=output, now_ms=2, purpose="lookup")
        h.feed(output, text="合成的Host输出。", lookup=False)
        report = h.run()
        assert not h.reader.calls and not h.provider.prepares and not h.provider.calls
        assert not h.c.list(A)
        assert h.m.progress(A, "new-stream", "context-pipeline").processed_position == 0
    finally:
        h.store.close()


@pytest.mark.parametrize("cross_stream", [False, True])
@pytest.mark.parametrize("with_context", [False, True])
def test_two_increments_use_only_explicit_fixed_antecedent(h, cross_stream, with_context):
    stream = "old-stream" if cross_stream else "new-stream"
    old = h.feed("prior-session-object", stream=stream, scope=PRIVATE if cross_stream else None, text=OLD)
    first = h.run(stream=stream)
    assert first.candidates and len(h.provider.calls) == 1
    pinned = h.m.formation_input(A, old)
    old_progress = h.m.progress(A, stream, "context-pipeline")
    processed = [tuple(r) for r in h.store._db.execute("SELECT * FROM formation_processed_sources")]
    new = h.feed("later-session-reference")
    second = h.run(context_inputs=[pinned] if with_context else None)
    assert second.candidates and len(h.provider.calls) == 2
    sources = h.provider.prepares[-1][0]
    assert [s.input_role for s in sources] == (["incremental", "context"] if with_context else ["incremental"])
    assert [s.text for s in sources] == ([NEW, OLD] if with_context else [NEW])
    task = h.m.task(A, second.task_id)
    assert [i.source for i in task.inputs] == ([new, old] if with_context else [new])
    if cross_stream:
        assert h.m.progress(A, stream, "context-pipeline") == old_progress
        assert all(tuple(r) in processed for r in h.store._db.execute("SELECT * FROM formation_processed_sources WHERE stream_id='old-stream'"))
        assert not h.store._db.execute("SELECT 1 FROM formation_processed_sources WHERE stream_id='new-stream' AND record_key=?", (old.record_key,)).fetchone()


def test_unprocessed_context_never_advances_its_own_stream_or_pipeline(h):
    old = context(h)
    h.feed("new-event")
    report = h.run(context_inputs=[old])
    assert report.candidates
    assert h.m.progress(A, "old-stream", "context-pipeline").processed_position == 0
    assert h.m.progress(A, "old-stream", "another-pipeline").processed_position == 0
    assert not h.store._db.execute("SELECT 1 FROM formation_processed_sources WHERE record_key=?", (old.source.record_key,)).fetchone()
    task = h.m.prepare(A, "old-stream", "context-pipeline")
    assert task.inputs == (old,) and task.input_roles == ("incremental",)


def test_context_canonical_order_overlap_and_frozen_active_set(h):
    b, a = context(h, "z-context"), context(h, "a-context")
    delta = h.feed("delta-overlap")
    pinned_delta = h.m.formation_input(A, delta)
    task = h.m.prepare(A, "new-stream", "context-pipeline", context_inputs=[b, a, b, pinned_delta], max_sources=3, max_attempts=2)
    assert task.inputs == (pinned_delta, a, b)
    assert task.input_roles == ("incremental", "context", "context")
    assert h.m.prepare(A, "new-stream", "context-pipeline") == task
    assert h.m.prepare(A, "new-stream", "context-pipeline", context_inputs=[a, pinned_delta, b]) == task
    for changed in ([], [a], [a, b, context(h, "extra-context")]):
        with pytest.raises(MemoryConflict, match="context_inputs_conflict"):
            h.m.prepare(A, "new-stream", "context-pipeline", context_inputs=changed)
    with pytest.raises(MemoryValidationError, match="source_limit_exceeded"):
        h.m.prepare(A, "new-stream", "context-pipeline", max_sources=2)
    assert h.m.task(A, task.task_id) == task
    assert h.m.progress(A, "new-stream", "context-pipeline").processed_position == 0


@pytest.mark.parametrize("limit,allowed", [(1, False), (2, True)])
def test_final_unique_capacity_is_atomic_and_explicit_context_is_not_dropped(h, limit, allowed):
    old = context(h)
    h.feed("capacity-delta")
    report = h.run(context_inputs=[old, old], max_sources=limit)
    assert bool(h.provider.calls) is allowed
    assert len(h.reader.calls) == (2 if allowed else 0)
    assert h.m.progress(A, "new-stream", "context-pipeline").processed_position == int(allowed)
    assert h.store._db.execute("SELECT count(*) FROM formation_tasks").fetchone()[0] == int(allowed)
    if not allowed: assert report.code == "source_limit_exceeded"


@pytest.mark.parametrize("overlap", [False, True])
def test_snapshot_conflict_never_uses_a_newer_or_different_context(h, overlap):
    old = context(h)
    delta = h.feed("conflicting-delta")
    item = h.m.formation_input(A, delta) if overlap else old
    conflict = replace(item, source=replace(item.source, revision=2))
    values = [item, conflict] if not overlap else [conflict]
    report = h.run(context_inputs=values)
    assert report.code == "context_snapshot_conflict"
    assert not h.reader.calls and not h.provider.calls
    assert not h.store._db.execute("SELECT 1 FROM formation_tasks").fetchone()


@pytest.mark.parametrize("field,value", [
    ("source", None), ("source", "not-a-source"), ("revision", True), ("revision", 1.0),
    ("revision", None), ("fragment", 1), ("state_version", True), ("state_version", 1.0),
    ("state_version", None), ("policy_revision", None), ("recorded_at_ms", True),
    ("recorded_at_ms", 7.0), ("recorded_at_ms", -1),
])
def test_context_snapshot_shape_is_validated_before_python_equality(h, field, value):
    old = context(h)
    h.feed("shape-delta")
    if field == "revision": bad = replace(old, source=replace(old.source, revision=value))
    elif field == "fragment": bad = replace(old, source=replace(old.source, start_cp=0, end_cp=1))
    else: bad = replace(old, **{field: value})
    report = h.run(context_inputs=[bad])
    assert report.stage == "failed" and not h.reader.calls and not h.provider.calls
    assert not h.store._db.execute("SELECT 1 FROM formation_tasks").fetchone()


@pytest.mark.parametrize("bad", ["sequence", {"source": "object"}, [None], [True]])
def test_invalid_context_container_or_item_has_no_work(h, bad):
    h.feed("container-delta")
    assert h.run(context_inputs=bad).stage == "failed"
    assert not h.reader.calls and not h.provider.calls


def test_context_sequence_has_existing_batch_hard_limit(h):
    old = context(h)
    h.feed("hard-limit-delta")
    assert h.run(context_inputs=[old] * 1001).code == "invalid_context_inputs"
    assert not h.reader.calls


@pytest.mark.parametrize("events", ["none", "lookup-only", "already-processed"])
def test_context_alone_never_creates_model_work(h, events):
    old = context(h)
    if events == "lookup-only": h.feed("lookup-event", formation=False)
    elif events == "already-processed":
        h.feed("processed-event")
        h.provider.items = []
        h.run()
        h.feed("processed-event")
        h.reader.calls.clear(); h.provider.calls.clear(); h.provider.prepares.clear()
    report = h.run(context_inputs=[old])
    assert not h.reader.calls and not h.provider.calls
    if report.task_id:
        task = h.m.task(A, report.task_id)
        assert task.inputs == () and task.input_roles == ()
    assert h.m.progress(A, "new-stream", "context-pipeline").processed_position == (0 if events == "none" else 1 if events == "lookup-only" else 2)


@pytest.mark.parametrize("source_scope,target_scope,source_access,allowed", [
    (SHARED, PRIVATE, A, True), (PRIVATE, SHARED, A, False),
    (PROJECT, PRIVATE, A, False), (PRIVATE, PROJECT, A, True),
    (PROJECT, PROJECT, A, True),
    (MemoryScope("character", A.user_id, "other-context-role"), PRIVATE, AccessScope(A.user_id, "other-context-role"), False),
    (MemoryScope("project", A.user_id, A.character_id, "other-project"), PROJECT, AccessScope(A.user_id, A.character_id, "other-project"), False),
    (MemoryScope("shared", "another-context-user"), PRIVATE, AccessScope("another-context-user", "other-role"), False),
])
def test_context_scope_containment_before_reader(tmp_path, source_scope, target_scope, source_access, allowed):
    h = Harness(tmp_path / "scope-matrix.sqlite", target_scope)
    try:
        old = h.feed("scope-antecedent", stream="context-stream", scope=source_scope, access=source_access, text=OLD)
        item = SourceInput(old, 1, "context-policy", 7)
        h.feed("scope-delta")
        report = h.run(context_inputs=[item])
        assert bool(h.provider.calls) is allowed
        assert len(h.reader.calls) == (2 if allowed else 0)
        assert h.m.progress(A, "new-stream", "context-pipeline").processed_position == int(allowed)
    finally: h.store.close()


@pytest.mark.parametrize("formation,lookup,allowed", [(True, True, True), (True, False, True), (False, True, False), (False, False, False)])
def test_formation_and_raw_lookup_are_independent_for_context(h, formation, lookup, allowed):
    old = h.feed("permission-context", stream="old-stream", scope=PRIVATE, text=OLD, formation=formation, lookup=lookup)
    h.feed("permission-delta")
    item = SourceInput(old, 1, "context-policy", 7)
    if allowed: assert h.m.formation_input(A, old) == item
    else:
        with pytest.raises(MemoryNotFound): h.m.formation_input(A, old)
    report = h.run(context_inputs=[item], materialize_raw=True)
    assert bool(h.provider.calls) is allowed
    assert len(report.raw) == (1 + int(lookup) if allowed else 0)


@pytest.mark.parametrize("uses,allowed", [(("lookup",), True), (("ordinary",), False), (("lookup", "ordinary"), False)])
def test_context_limits_derived_uses_without_becoming_formation_permission(h, uses, allowed):
    old = context(h, mask=1, lookup=False)
    h.feed("purpose-delta")
    authorize(h, uses)
    report = h.run(context_inputs=[old])
    assert len(h.provider.calls) == 1 and report.candidates
    assert bool(report.published) is allowed
    assert h.m.progress(A, "new-stream", "context-pipeline").processed_position == 1


@pytest.mark.parametrize("necessary", [False, True])
@pytest.mark.parametrize("change", ["ordinary", "privacy"])
def test_explicit_review_unreferenced_output_ordinary_change_vs_privacy(h, necessary, change):
    saved = h.store.remember(A, PRIVATE, operation_id="review-parent", item_id="one", text="合成父报告。", now_ms=1)
    output = SourceSpan("synthetic-context", "review-context-output", 1)
    h.store.register_recall_use(A, [RecallReference(saved.memory_id, saved.row_version)], source=output, now_ms=2)
    h.feed(output, stream="old-stream", scope=PRIVATE, text=OLD)
    item = h.m.formation_input(A, output)
    h.feed("review-independent-delta")
    h.provider.items = [{"statement": "合成的独立新报告。", "kind": "hypothesis", "support": [{"source_id": "s1" if necessary else "s0", "quote": OLD if necessary else NEW}]}]
    report = h.run(context_inputs=[item])
    ref = report.candidates[0]
    if change == "ordinary":
        h.store.correct(A, saved.memory_id, saved.row_version, operation_id="change-parent", item_id="one", text="合成更新的父报告。", mode="change", now_ms=20)
    else:
        h.store.forget(A, saved.memory_id, saved.row_version, operation_id="forget-parent", item_id="one", now_ms=20)
    if not necessary and change == "ordinary":
        accepted = h.c.accept(A, ref.candidate_id, ref.row_version, operation_id="review-independent", item_id="one", memory_kind="fact", now_ms=21)
        assert accepted.status == "accepted"
    else:
        with pytest.raises((MemoryConflict, MemoryValidationError, MemoryNotFound)):
            h.c.accept(A, ref.candidate_id, ref.row_version, operation_id="review-dependent", item_id="one", memory_kind="fact", now_ms=21)


@pytest.mark.parametrize("scope", [PRIVATE, SHARED])
def test_known_output_parent_scope_can_narrow_for_context(h, scope):
    parent = h.store.remember(A, scope, operation_id="scoped-parent", item_id="one", text="合成父项。", now_ms=1)
    output = SourceSpan("synthetic-context", "permitted-output", 1)
    h.store.register_recall_use(A, [RecallReference(parent.memory_id, parent.row_version)], source=output, now_ms=2)
    h.feed(output, stream="old-stream", scope=SHARED, text=OLD)
    item = h.m.formation_input(A, output)
    h.feed("permitted-output-delta")
    assert h.run(context_inputs=[item]).candidates
    assert len(h.reader.calls) == 2 and len(h.provider.calls) == 1


@pytest.mark.parametrize("change", ["version", "inactive"])
@pytest.mark.parametrize("phase", ["before", "generate"])
def test_known_output_parent_must_be_current_before_read_and_commit(h, change, phase):
    parent = h.store.remember(A, PRIVATE, operation_id="current-parent", item_id="one", text="合成父项。", now_ms=1)
    output = SourceSpan("synthetic-context", "drifting-parent-output", 1)
    h.store.register_recall_use(A, [RecallReference(parent.memory_id, parent.row_version)], source=output, now_ms=2)
    h.feed(output, stream="old-stream", scope=SHARED, text=OLD)
    item = h.m.formation_input(A, output)
    h.feed("drifting-parent-delta")
    def mutate():
        # Independently exercise version and availability checks without also
        # invoking source retirement propagation, which has separate tests.
        h.store._db.execute("UPDATE memories SET " + ("row_version=row_version+1" if change == "version" else "state='superseded'") + " WHERE memory_id=?", (parent.memory_id,))
    if phase == "before": mutate()
    else: h.provider.hook = mutate
    report = h.run(context_inputs=[item])
    assert not report.candidates and not h.c.list(A)
    assert len(h.reader.calls) == (0 if phase == "before" else 2)
    assert len(h.provider.calls) == int(phase == "generate")
    assert h.m.progress(A, "new-stream", "context-pipeline").processed_position == 0
    if phase == "generate": assert h.m.budget_status("context-window").usage == Usage(8, 4, 1)


def test_parent_ordinary_only_use_does_not_become_a_formation_denial(h):
    source = h.feed("ordinary-parent-input", mask=2, lookup=False)
    first = h.run()
    candidate = h.c.detail(A, first.candidates[0].candidate_id)
    auth = authorize(h, selector=False)
    parent = publish(h, candidate, auth, uses=("ordinary",), operation="ordinary-parent-publish")
    output = SourceSpan("synthetic-context", "ordinary-only-output", 1)
    h.store.register_recall_use(A, [RecallReference(parent.memory_id, 1)], source=output, now_ms=12, purpose="ordinary")
    h.feed(output, stream="old-stream", scope=PRIVATE, text=OLD, lookup=False)
    item = h.m.formation_input(A, output)
    h.feed("ordinary-parent-followup")
    second = h.run(context_inputs=[item])
    assert second.candidates and len(h.provider.calls) == 2
    followup = h.c.detail(A, second.candidates[0].candidate_id)
    with pytest.raises((MemoryConflict, MemoryValidationError)):
        publish(h, followup, auth, uses=("lookup",), operation="forbidden-parent-lookup")
    assert publish(h, followup, auth, uses=("ordinary",), operation="permitted-parent-ordinary").status == "published"


def mutate_context(h, item, change):
    source = item.source
    position = h.m.progress(A, "old-stream", "context-pipeline").received_position + 1
    if change == "revision":
        h.feed(replace(source, revision=source.revision+1), stream="old-stream", text=OLD + " 新修订。")
    elif change == "withdraw":
        h.m.append_changes(A, "old-stream", [SourceChange(position, source, "withdraw", False, "context-policy", 7, True, 3)])
    elif change == "aba":
        h.m.append_changes(A, "old-stream", [SourceChange(position, source, "upsert", False, "temporary-policy", 7, True, 3), SourceChange(position+1, source, "upsert", True, "context-policy", 7, True, 3)])
    else:
        h.c.exclude_sources(A, "old-stream", [source])


@pytest.mark.parametrize("change", ["revision", "withdraw", "aba", "forget"])
def test_context_change_during_generation_discards_result_but_keeps_actual_cost(h, change):
    item = context(h)
    h.feed("late-context-delta")
    h.provider.hook = lambda: mutate_context(h, item, change)
    report = h.run(context_inputs=[item])
    assert len(h.provider.calls) == 1 and not report.candidates
    assert not h.c.list(A) and h.m.progress(A, "new-stream", "context-pipeline").processed_position == 0
    assert h.m.budget_status("context-window").usage == Usage(8, 4, 1)


@pytest.mark.parametrize("change", ["revision", "aba", "forget"])
@pytest.mark.parametrize("necessary", [False, True])
def test_published_context_ordinary_support_and_privacy_readset_remain_distinct(h, change, necessary):
    item = context(h)
    h.feed("published-delta")
    h.provider.items = [{"statement": "合成的局部报告。", "kind": "hypothesis", "support": [{"source_id": "s1" if necessary else "s0", "quote": OLD if necessary else NEW}]}]
    authorize(h)
    report = h.run(context_inputs=[item])
    assert len(report.published) == 1
    published = report.published[0]
    mutate_context(h, item, change)
    memory = h.store.detail(A, published.memory_id).memory
    retained = change == "revision" and not necessary
    assert (memory.text is not None) is retained
    assert (memory.invalid_reason is None) is retained
    assert h.store.source_exclusions(A) == (() if change != "forget" else (item.source,))
    assert h.m.progress(A, "new-stream", "context-pipeline").processed_position == 1


def test_character_and_byte_limits_include_all_context(h):
    from eidema import ExecutorLimits
    old = context(h)
    h.feed("bounded-body-delta")
    h.executor.limits = ExecutorLimits(source_chars=len(NEW)+len(OLD)-1)
    report = h.run(context_inputs=[old])
    assert report.code == "source_limit_exceeded" and not h.provider.prepares
    assert h.m.progress(A, "new-stream", "context-pipeline").processed_position == 0
    h.executor.limits = ExecutorLimits(source_chars=len(NEW)+len(OLD), source_bytes=len((NEW+OLD).encode())-1)
    report = h.run()
    assert report.code == "source_limit_exceeded" and not h.provider.calls


def test_full_context_pipeline_and_two_restarts_preserve_roles_without_generation(tmp_path):
    h = Harness(tmp_path / "context-resume.sqlite", embedder=Embedder())
    try:
        old = context(h)
        h.feed("resume-delta")
        first = h.run(context_inputs=[old], materialize_raw=True)
        assert len(first.raw) == 2 and first.candidates and not first.published
        task = h.m.task(A, first.task_id)
        h.store.close()
        for index in range(2):
            with MemoryStore(h.path, embedder=Embedder()) as store:
                m, c = Maintenance(store), Candidates(store)
                assert m.task(A, task.task_id).inputs == task.inputs
                assert m.task(A, task.task_id).input_roles == ("incremental", "context")
                auth = c.register_derived_policy(A, "new-stream", policy_id="restart-qualified-synthetic", policy_version="1", pipeline_version="context-pipeline")
                if not auth.enabled: auth = c.set_derived_policy_enabled(A, auth.authorization_id, auth.generation, enabled=True)
                executor = FormationExecutor(store, None, None, authorized=lambda: True, clock=lambda: 30,
                    selector=lambda candidate: AdoptionDecision(auth.authorization_id, auth.generation, "fact"))
                recovered = executor.resume(A, task.task_id)
                assert not recovered.post_pending and len(recovered.raw) == 2
                found = store.recall(A, "篮子の寸法", now_ms=31, purpose="lookup")
                assert len(found.candidates) == 1
                assert m.progress(A, "old-stream", "context-pipeline").processed_position == 0
        assert len(h.provider.calls) == 1 and len(h.reader.calls) == 2
    finally: h.store.close()


def reopen(h):
    h.store.close()
    h.store = MemoryStore(h.path)
    h.m, h.c, h.r = Maintenance(h.store), Candidates(h.store), Retrieval(h.store)
    h.reader.store = h.provider.store = h.store
    h.executor = FormationExecutor(h.store, h.reader, h.provider, authorized=lambda: True, clock=lambda: 10)


@pytest.mark.parametrize("plan", ["omitted", "new", "empty"])
@pytest.mark.parametrize("restart", [False, True])
def test_stale_context_replan_never_silently_drops_or_refreshes_it(h, plan, restart):
    old = context(h)
    h.feed("replan-delta")
    task = h.m.prepare(A, "new-stream", "context-pipeline", context_inputs=[old])
    mutate_context(h, old, "revision")
    current = h.m.formation_input(A, replace(old.source, revision=2))
    if restart: reopen(h)
    options = {} if plan == "omitted" else {"context_inputs": [current] if plan == "new" else []}
    report = h.run(**options)
    assert h.m.task(A, task.task_id).attempts == 0
    if plan == "omitted":
        assert report.stage == "stale" and report.code == "context_snapshot_stale"
        assert not h.reader.calls and not h.provider.calls
        assert h.m.progress(A, "new-stream", "context-pipeline").processed_position == 0
    else:
        assert report.candidates and len(h.provider.calls) == 1
        assert [s.input_role for s in h.provider.prepares[-1][0]] == (["incremental", "context"] if plan == "new" else ["incremental"])
        if plan == "new": assert h.reader.calls[-1] == current


@pytest.mark.parametrize("release", [False, True])
@pytest.mark.parametrize("explicit_empty", [False, True])
def test_valid_context_is_inherited_when_delta_changes_or_unattempted_released(h, release, explicit_empty):
    old = context(h)
    delta = h.feed("delta-change")
    task = h.m.prepare(A, "new-stream", "context-pipeline", context_inputs=[old])
    if release: h.m.release_unattempted(A, task.task_id)
    else: h.feed(replace(delta, revision=2), text=NEW + "新修订。")
    report = h.run(**({"context_inputs": []} if explicit_empty else {}))
    assert report.candidates and report.task_id != task.task_id
    assert len(h.reader.calls) == (1 if explicit_empty else 2)
    assert h.m.task(A, report.task_id).input_roles == (("incremental",) if explicit_empty else ("incremental", "context"))


@pytest.mark.parametrize("plan", ["omitted", "new", "empty"])
def test_pre_marked_stale_known_output_parent_preserves_plan_across_restart(h, plan):
    h.feed("stale-output-parent-input")
    formed = h.run()
    auth = authorize(h, selector=False)
    parent = publish(h, h.c.detail(A, formed.candidates[0].candidate_id), auth)
    output = SourceSpan("synthetic-context", "stale-parent-output", 1)
    h.store.register_recall_use(A, [RecallReference(parent.memory_id, 1)], source=output, now_ms=2)
    h.feed(output, stream="old-stream", scope=SHARED, text=OLD)
    old = h.m.formation_input(A, output)
    h.feed("pre-stale-output-delta")
    task = h.m.prepare(A, "new-stream", "context-pipeline", context_inputs=[old])
    h.c.set_derived_policy_enabled(A, auth.authorization_id, auth.generation, enabled=False)
    assert h.m.task(A, task.task_id).state == "stale"
    if plan == "new":
        successor = h.store.remember(A, PRIVATE, operation_id="replace-stale-parent", item_id="one", text="合成新父项。", now_ms=12)
        next_output = replace(output, revision=2)
        h.store.register_recall_use(A, [RecallReference(successor.memory_id, 1)], source=next_output, now_ms=13)
        h.feed(next_output, stream="old-stream", text=OLD + "新父依据。")
        item = h.m.formation_input(A, next_output)
    reopen(h)
    h.reader.calls.clear(); h.provider.calls.clear(); h.provider.prepares.clear()
    report = h.run(**({} if plan == "omitted" else {"context_inputs": [item] if plan == "new" else []}))
    if plan == "omitted":
        assert report.code == "context_snapshot_stale" and not h.reader.calls and not h.provider.calls
    else:
        assert report.candidates and len(h.reader.calls) == (2 if plan == "new" else 1)


def test_completed_batch_and_different_pipeline_do_not_inherit_context(h):
    old = context(h)
    h.feed("first-context-batch")
    first = h.run(context_inputs=[old])
    h.feed("next-context-batch")
    second = h.run()
    assert first.candidates and second.candidates
    assert len(h.provider.prepares[-1][0]) == 1
    pending = h.m.prepare(A, "new-stream", "other-pipeline", context_inputs=[old])
    h.m.release_unattempted(A, pending.task_id)
    task = h.m.prepare(A, "new-stream", "third-pipeline")
    assert task.input_roles == ("incremental", "incremental")


def test_retry_freezes_context_replay_and_preserves_old_charges(h):
    old = context(h)
    h.feed("retry-with-context")
    def fail(): raise RuntimeError("synthetic transport failed")
    h.provider.hook = fail
    first = h.run(context_inputs=[old], max_attempts=2)
    task = h.m.task(A, first.task_id)
    assert task.input_roles == ("incremental", "context") and task.attempts == 1
    replay = h.run()
    assert replay.stage == "replayed" and len(h.provider.calls) == 1 and len(h.reader.calls) == 2
    changed = h.run(context_inputs=[], retry=True, reservation_key="changed-plan")
    assert changed.code == "context_inputs_conflict" and len(h.provider.calls) == 1
    h.provider.hook = None
    second = h.run(retry=True, reservation_key="explicit-context-retry")
    assert second.candidates and len(h.provider.calls) == 2 and len(h.reader.calls) == 4
    assert h.m.task(A, first.task_id).attempts == 2
    assert h.m.budget_status("context-window").usage == Usage(38, 24, 3)


def test_stale_replanning_keeps_old_attempt_and_fee(h):
    old = context(h)
    h.feed("charged-replan-delta")
    def fail(): raise RuntimeError("synthetic transport failed")
    h.provider.hook = fail
    first = h.run(context_inputs=[old], max_attempts=2)
    charged = h.m.attempt(A, first.attempt.attempt_id)
    mutate_context(h, old, "revision")
    assert h.run().code == "context_snapshot_stale"
    assert h.m.attempt(A, charged.attempt_id) == charged
    h.provider.hook = None
    new = h.m.formation_input(A, replace(old.source, revision=2))
    second = h.run(context_inputs=[new])
    assert second.candidates and second.task_id != first.task_id
    assert h.m.attempt(A, charged.attempt_id) == charged
    assert h.m.task(A, first.task_id).max_attempts == 2 and h.m.task(A, first.task_id).attempts == 1
    assert h.m.budget_status("context-window").calls == 2


def test_repeated_notification_inside_cursor_window_does_not_infer_input_role(h):
    old_source = h.feed("same-stream-antecedent", text=OLD)
    h.run()
    old = h.m.formation_input(A, old_source)
    h.feed("new-same-stream-event")
    h.feed(old_source, text=OLD)
    task = h.m.prepare(A, "new-stream", "context-pipeline", context_inputs=[old])
    assert task.cursor_before == 1 and task.cursor_after == 3
    assert task.input_roles == ("incremental", "context")
    for _ in range(2):
        reopen(h)
        restored = h.m.prepare(A, "new-stream", "context-pipeline")
        assert restored.inputs == task.inputs and restored.input_roles == task.input_roles
    h.run()
    assert h.store._db.execute("SELECT state_version FROM formation_processed_sources WHERE record_key=?", (old.source.record_key,)).fetchone()[0] == 1


@pytest.mark.parametrize("fault", [False, True])
def test_schema7_migration_roles_and_existing_pending_reserved_done_unknown(tmp_path, monkeypatch, fault):
    import hashlib
    from importlib.resources import files
    import sqlite3
    from eidema import store as module
    # Reconstruct the exact frozen historical schema, and verify its identity.
    import re
    schema7 = (__import__("pathlib").Path(__file__).parent / "fixtures/schema-11.sql").read_text(encoding="utf-8").replace(
        "    input_role TEXT NOT NULL DEFAULT 'incremental' CHECK(input_role IN ('incremental','context')),\n", "").replace("VALUES(1,11);", "VALUES(1,7);")
    schema7 = schema7.replace("    work_class TEXT NOT NULL DEFAULT 'warm' CHECK(work_class IN ('warm','cold')),\n    target_use_mask INTEGER NOT NULL DEFAULT 0 CHECK(target_use_mask BETWEEN 0 AND 3)\n", "    work_class TEXT NOT NULL DEFAULT 'warm' CHECK(work_class IN ('warm','cold'))\n")
    schema7 = schema7.replace("    current_attempt_id TEXT,\n    work_class TEXT NOT NULL DEFAULT 'warm' CHECK(work_class IN ('warm','cold'))\n", "    current_attempt_id TEXT\n")
    schema7 = schema7.replace("formation_tasks(stream_id,work_class)", "formation_tasks(stream_id)").replace("    cold_dispatched_at_ms INTEGER,\n", "")
    schema7 = re.sub(r"\nCREATE TABLE IF NOT EXISTS candidate_comparisons \([\s\S]*?\n\);\n", "", schema7)
    schema7 = re.sub(r"\n-- Comparison inputs are provenance,[\s\S]*?\nCREATE VIEW IF NOT EXISTS memory_retirement_sources AS[\s\S]*?\n    \);\n", "", schema7)
    assert hashlib.sha256(schema7.encode()).hexdigest() == "837f541d8ee15be7626709c172027ca5c6cd92ae1b4283c508190762306a109b"
    path = tmp_path / "historical-schema7.sqlite"
    with sqlite3.connect(path) as db:
        db.executescript(schema7)
        db.execute("INSERT INTO maintenance_budgets VALUES('migration-budget',0,1000,10,1000,1000,1000)")
        db.execute("UPDATE maintenance_clock SET last_reservation_ms=10")
        for state in ("pending", "reserved", "done", "unknown"):
            db.execute("INSERT INTO source_streams(stream_id,scope_kind,user_id,character_id,received_position) VALUES(?,'character',?,?,1)", (state,A.user_id,A.character_id))
            db.execute("INSERT INTO source_states VALUES('migration-context',?,?,1,'upsert',1,'policy',7,1,1,3)", (state,state))
            db.execute("INSERT INTO source_changes VALUES(?,1,'migration-context',?,1,'upsert',1,'policy',7,1,1,3)", (state,state))
            attempt_id = state + "-attempt" if state != "pending" else None
            db.execute("INSERT INTO formation_tasks VALUES(?,?, 'context-pipeline',0,1,?,2,?)", (state,state,state,attempt_id))
            db.execute("INSERT INTO formation_inputs VALUES(?,0,'migration-context',?,1,1,'policy',7)", (state,state))
            if attempt_id:
                db.execute("INSERT INTO formation_attempts VALUES(?,?, 'first','migration-budget',5,3,1,NULL,NULL,NULL,?,10)", (attempt_id,state,"no_candidates" if state == "done" else state))
            if state == "done":
                db.execute("INSERT INTO formation_cursors VALUES(?,'context-pipeline',1)", (state,))
                db.execute("INSERT INTO formation_processed_sources VALUES(?,'context-pipeline','migration-context',?,1)", (state,state))
        tables = [r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE '%fts%' AND name<>'sqlite_sequence'")]
        before = {name:db.execute("SELECT * FROM " + name).fetchall() for name in tables}
    real_files = module.files
    if fault:
        class Broken:
            def joinpath(self, name): return self
            def read_text(self, **options): return real_files("eidema").joinpath("schema.sql").read_text(**options) + "\nINVALID SYNTHETIC SQL;"
        monkeypatch.setattr(module, "files", lambda package: Broken())
        with pytest.raises(sqlite3.DatabaseError): MemoryStore(path)
        with sqlite3.connect(path) as db:
            assert all(db.execute("SELECT * FROM " + name).fetchall() == rows for name,rows in before.items())
            assert "input_role" not in [r[1] for r in db.execute("PRAGMA table_info(formation_inputs)")]
        monkeypatch.setattr(module, "files", real_files)
    for _ in range(2):
        with MemoryStore(path) as store:
            m = Maintenance(store)
            assert store._db.execute("SELECT schema_version FROM store_state").fetchone()[0] == 19
            assert not store._db.execute("PRAGMA foreign_key_check").fetchall()
            for state in ("pending", "reserved", "done", "unknown"):
                task = m.task(A, state)
                assert task.input_roles == ("incremental",) and len(task.inputs) == 1
                assert task.state == ("unknown" if state == "reserved" else state)
                assert task.attempts == (0 if state == "pending" else 1) and task.max_attempts == 2
            assert m.budget_status("migration-budget").calls == 3
            executor = FormationExecutor(store, None, None, authorized=lambda: True, clock=lambda: 20)
            assert executor.resume(A, "done").stage == "done"
            assert m.prepare(A, "done", "context-pipeline") is None


@pytest.mark.parametrize("parent_scope,source_scope,raw_allowed", [
    (PRIVATE, SHARED, False), (PRIVATE, PRIVATE, True), (SHARED, SHARED, True),
])
def test_raw_output_parent_scope_cannot_be_washed_by_source_flags(h, parent_scope, source_scope, raw_allowed):
    parent = h.store.remember(A, parent_scope, operation_id="raw-scope-parent", item_id="one", text="合成私有父信息。", now_ms=1)
    output = SourceSpan("synthetic-context", "raw-scoped-output", 1)
    h.store.register_recall_use(A, [RecallReference(parent.memory_id, 1)], source=output, now_ms=2)
    h.feed(output, stream="old-stream", scope=source_scope, text=OLD)
    pinned = h.m.formation_input(A, output)
    h.feed("raw-scoped-delta")
    report = h.run(context_inputs=[pinned], materialize_raw=True)
    assert report.candidates and len(h.provider.calls) == 1
    assert len(report.raw) == (2 if raw_allowed else 1)
    if not raw_allowed:
        with pytest.raises(MemoryNotFound, match="lookup_source_not_found"):
            h.m.lookup_input(A, "old-stream", output)
        for ref in report.raw:
            with pytest.raises(MemoryNotFound):
                h.r.detail(replace(A, character_id="other-context-role"), ref)


def test_raw_lookup_does_not_wash_ordinary_only_parent_and_formation_still_works(h):
    h.feed("raw-ordinary-parent-source", mask=2, lookup=False)
    first = h.run()
    auth = authorize(h, selector=False)
    parent = publish(h, h.c.detail(A, first.candidates[0].candidate_id), auth, uses=("ordinary",))
    output = SourceSpan("synthetic-context", "raw-ordinary-only-output", 1)
    h.store.register_recall_use(A, [RecallReference(parent.memory_id, 1)], source=output, now_ms=12, purpose="ordinary")
    h.feed(output, stream="old-stream", scope=PRIVATE, text=OLD, lookup=True)
    pinned = h.m.formation_input(A, output)
    h.feed("raw-ordinary-followup")
    report = h.run(context_inputs=[pinned], materialize_raw=True)
    assert report.candidates and len(report.raw) == 1 and len(h.provider.calls) == 2
    with pytest.raises(MemoryNotFound): h.m.lookup_input(A, "old-stream", output)


@pytest.mark.parametrize("targeted", [False, True])
def test_unsafe_historical_raw_cache_is_not_delivered_or_indexed_after_restart(h, monkeypatch, targeted):
    parent = h.store.remember(A, PRIVATE, operation_id="unsafe-raw-parent", item_id="one", text="合成私有父信息。", now_ms=1)
    output = SourceSpan("synthetic-context", "historical-unsafe-output", 1)
    h.store.register_recall_use(A, [RecallReference(parent.memory_id, 1)], source=output, now_ms=2)
    h.feed(output, stream="old-stream", scope=SHARED, text=OLD)
    pinned = h.m.formation_input(A, output)
    with monkeypatch.context() as unsafe:
        # Reproduce a cache made by schema7's previous permissive lookup path.
        unsafe.setattr(Maintenance, "_source_scope", lambda *args, **kwargs: None)
        ref = h.r.materialize_source(A, pinned, OLD)
    for _ in range(2):
        reopen(h)
        for access in (A, replace(A, character_id="other-context-role")):
            with pytest.raises(MemoryNotFound): h.r.detail(access, ref)
        assert h.r.source_references(A, [pinned]) == ()
        class NoPassages(Embedder):
            def __init__(self): self.calls = []
            def embed_passages(self, texts):
                self.calls.append(len(texts))
                raise AssertionError("unsafe body reached embedder")
        embedder = NoPassages()
        h.store.configure_embedder(embedder)
        result = h.r.run_index_batch(access=A, references=[ref] if targeted else None)
        assert not embedder.calls and result.indexed == 0


@pytest.mark.parametrize("change", ["revision", "forget"])
def test_raw_parent_change_invalidates_cached_output_across_restart(h, change):
    parent = h.store.remember(A, PRIVATE, operation_id="cached-output-parent", item_id="one", text="合成父信息。", now_ms=1)
    output = SourceSpan("synthetic-context", "cached-parent-output", 1)
    h.store.register_recall_use(A, [RecallReference(parent.memory_id, 1)], source=output, now_ms=2)
    h.feed(output, stream="old-stream", scope=PRIVATE, text=OLD)
    pinned = h.m.formation_input(A, output)
    ref = h.r.materialize_source(A, pinned, OLD)
    if change == "revision":
        h.store.correct(A, parent.memory_id, 1, operation_id="cached-output-change", item_id="one", mode="change", text="合成父项新值。", now_ms=12)
    else:
        h.store.forget(A, parent.memory_id, 1, operation_id="cached-output-forget", item_id="one", now_ms=12)
    for _ in range(2):
        reopen(h)
        with pytest.raises(MemoryNotFound): h.r.detail(A, ref)
        assert h.r.source_references(A, [pinned]) == ()


def historical_pending(h, monkeypatch):
    parent = h.store.remember(A, PRIVATE, operation_id="historical-candidate-parent", item_id="one", text="合成私有依据。", now_ms=1)
    output = SourceSpan("synthetic-context", "historical-candidate-output", 1)
    h.store.register_recall_use(A, [RecallReference(parent.memory_id, 1)], source=output, now_ms=2)
    h.feed(output, text=OLD)
    h.provider.items = [{"statement": "合成不可达候选。", "kind": "hypothesis", "support": [{"source_id": "s0", "quote": OLD}]}]
    with monkeypatch.context() as previous:
        previous.setattr(Maintenance, "_source_scope", lambda *args, **kwargs: None)
        report = h.run()
        projection = h.r.materialize_candidates(A, report.candidates)[0]
    return output, report.candidates[0], projection


@pytest.mark.parametrize("targeted", [False, True])
def test_historical_unqualified_pending_before_legal_item_does_not_starve_list_or_index(tmp_path, monkeypatch, targeted):
    h = Harness(tmp_path / "pending-qualification.sqlite", SHARED)
    try:
        _, bad, bad_projection = historical_pending(h, monkeypatch)
        h.feed("legal-after-historical")
        h.provider.items = [{"statement": "合成合法候选。", "kind": "hypothesis", "support": [{"source_id": "s0", "quote": NEW}]}]
        h.executor.clock = lambda: 20
        legal = h.run()
        good = legal.candidates[0]
        good_projection = h.r.materialize_candidates(A, [good])[0]
        other = replace(A, character_id="other-context-role")
        assert [item.candidate_id for item in h.c.list(other, limit=1)] == [good.candidate_id]
        with pytest.raises(MemoryNotFound): h.c.detail(other, bad.candidate_id)
        with pytest.raises(MemoryNotFound): h.r.detail(other, bad_projection)
        class Seen(Embedder):
            def __init__(self): self.texts = []
            def embed_passages(self, texts):
                self.texts.extend(texts)
                return super().embed_passages(texts)
        embedder = Seen()
        h.store.configure_embedder(embedder)
        result = h.r.run_index_batch(limit=1, access=A, references=[bad_projection, good_projection] if targeted else None)
        assert result.indexed == 1 and result.stale == 1
        assert embedder.texts == ["合成合法候选。"]
    finally: h.store.close()


def test_invalidated_historical_candidate_metadata_remains_observable(tmp_path, monkeypatch):
    h = Harness(tmp_path / "historical-metadata.sqlite", SHARED)
    try:
        output, ref, _ = historical_pending(h, monkeypatch)
        h.c.exclude_sources(A, "new-stream", [output])
        retired = h.c.detail(replace(A, character_id="other-context-role"), ref.candidate_id)
        assert retired.state == "invalidated" and retired.text is None
        assert h.m.task(A, retired.task_id).state == "done"
    finally: h.store.close()


def test_resume_unavailable_metadata_before_legal_pending_does_not_consume_post_limit(h):
    from eidema import ExecutorLimits
    old = context(h)
    h.feed("resume-independent-delta")
    h.provider.items = [
        {"statement": "合成旧来源报告。", "kind": "hypothesis", "support": [{"source_id": "s1", "quote": OLD}]},
        {"statement": "合成独立新报告。", "kind": "hypothesis", "support": [{"source_id": "s0", "quote": NEW}]},
    ]
    first = h.run(context_inputs=[old])
    by_item = {h.c.detail(A, ref.candidate_id).item_key: ref for ref in first.candidates}
    mutate_context(h, old, "revision")
    h.executor.limits = ExecutorLimits(post_limit=1)
    resumed = h.executor.resume(A, first.task_id, references=(by_item["0"], by_item["1"]))
    assert resumed.remaining == ()
    assert h.c.detail(A, by_item["0"].candidate_id).text is None
    assert h.c.detail(A, by_item["1"].candidate_id).text == "合成独立新报告。"
    assert len(h.provider.calls) == 1 and len(h.reader.calls) == 2


@pytest.mark.parametrize("target", ["source", "candidate"])
@pytest.mark.parametrize("phase", ["split", "send", "commit"])
def test_index_rechecks_same_eligibility_before_split_each_send_and_commit(h, target, phase):
    parent = h.store.remember(A, PRIVATE, operation_id="index-boundary-parent", item_id="one", text="合成父信息。", now_ms=1)
    output = SourceSpan("synthetic-context", "index-boundary-output", 1)
    h.store.register_recall_use(A, [RecallReference(parent.memory_id, 1)], source=output, now_ms=2)
    h.feed(output, text=OLD)
    if target == "source":
        ref = h.r.materialize_source(A, h.m.formation_input(A, output), OLD)
    else:
        formed = h.run()
        ref = h.r.materialize_candidates(A, formed.candidates)[0]
    def drift(): h.store._db.execute("UPDATE memories SET row_version=row_version+1 WHERE memory_id=?", (parent.memory_id,))
    class Changing(Embedder):
        def __init__(self): self.calls = 0
        def split_passage(self, text):
            if phase == "split": drift()
            return [text] if phase == "commit" else [text[:1], text[1:]]
        def embed_passages(self, texts):
            self.calls += 1
            if self.calls == 1: drift()
            return super().embed_passages(texts)
    embedder = Changing()
    h.store.configure_embedder(embedder)
    indexed = h.r.run_index_batch(access=A, references=[ref])
    assert indexed.indexed == 0 and indexed.stale == 1
    assert embedder.calls == (0 if phase == "split" else 1)
    assert not h.store._db.execute("SELECT 1 FROM retrieval_embeddings").fetchone()


@pytest.mark.parametrize("target", ["source", "candidate"])
def test_forget_while_waiting_for_embedding_gate_never_reaches_split(h, monkeypatch, target):
    import threading
    source = h.feed("gate-waiting-source", text=OLD)
    if target == "source":
        ref = h.r.materialize_source(A, h.m.formation_input(A, source), OLD)
    else:
        formed = h.run()
        ref = h.r.materialize_candidates(A, formed.candidates)[0]
    class NoSplit(Embedder):
        def __init__(self): self.splits = 0
        def split_passage(self, text):
            self.splits += 1
            return super().split_passage(text)
    embedder = NoSplit()
    h.store.configure_embedder(embedder)
    gate = h.store._embedding_lock
    gate.acquire()
    waiting = threading.Event()
    acquire = gate.acquire
    def announced(*args, **kwargs):
        waiting.set()
        return acquire(*args, **kwargs)
    monkeypatch.setattr(gate, "acquire", announced)
    results, errors = [], []
    def index():
        try: results.append(h.r.run_index_batch(access=A, references=[ref]))
        except BaseException as error: errors.append(error)
    worker = threading.Thread(target=index)
    worker.start()
    try:
        assert waiting.wait(5), "index never reached resource wait"
        h.c.exclude_sources(A, "new-stream", [source])
    finally:
        gate.release()
        worker.join(5)
    assert not worker.is_alive() and not errors
    assert results[0].stale == 1 and results[0].indexed == 0
    assert embedder.splits == 0
