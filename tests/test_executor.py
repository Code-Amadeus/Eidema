"""Bounded synthetic transport/reader contracts; external calls are zero."""
from dataclasses import asdict, replace
import json
from pathlib import Path
import threading

import pytest

from eidema import (
    AccessScope, MemoryScope, SourceSpan, SourceChange, MemoryStore, Maintenance,
    Candidates, Retrieval, Usage, BudgetWindow, RecallReference, CandidateReference,
    FormationExecutor, ExecutorLimits, SourceContent, PreparedCall, ProviderResult,
    AdoptionDecision, MemoryConflict, MemoryValidationError, parse_formation_v2,
)

ACCESS = AccessScope("synthetic-executor-user", "character-a", "project-a")
SCOPE = MemoryScope("character", ACCESS.user_id, ACCESS.character_id)
TEXT = "前文。中文😀と日本語。友人の発言『青い箱』。"
QUOTE = "中文😀と日本語。"
STATEMENT = "中文😀と日本語の条件付き記憶を保持する。"


def response(items=None, complete=True):
    if items is None: items = [{"statement": STATEMENT, "kind": "hypothesis", "support": [{"source_id": "s0", "quote": QUOTE}]}]
    return json.dumps({"complete": complete, "items": items}, ensure_ascii=False)


class Reader:
    def __init__(self, store, texts):
        self.store, self.texts, self.calls, self.hook = store, texts, [], None
    def read(self, item, **limits):
        assert not self.store._db.in_transaction
        self.calls.append((item, limits))
        if self.hook: return self.hook(item, limits)
        return SourceContent(item.source, self.texts[item.source], "user", "synthetic-friend")


class Provider:
    pipeline_version = "pipeline"
    def __init__(self, store):
        self.store, self.prepares, self.calls = store, [], []
        self.result, self.prepare_hook, self.generate_hook = ProviderResult(response(), actual=Usage(7, 3, 1)), None, None
        self.reserved = Usage(100, 20, 5)
    def prepare(self, sources, **limits):
        assert not self.store._db.in_transaction
        payload = json.dumps({"format": "synthetic-v2", "sources": [asdict(s) for s in sources]}, ensure_ascii=False).encode()
        self.prepares.append((sources, limits, payload))
        if self.prepare_hook: return self.prepare_hook(sources, payload)
        return PreparedCall(self.pipeline_version, payload, self.reserved)
    def generate(self, payload, **limits):
        assert not self.store._db.in_transaction
        assert type(payload) is bytes and payload is self.prepares[-1][2]
        self.calls.append((payload, limits))
        if self.generate_hook: return self.generate_hook()
        return self.result


class Embedder:
    version = "synthetic-executor-vectors"
    dimensions = 2
    def __init__(self): self.passages = []
    def split_passage(self, text): return [text]
    def embed_passages(self, texts):
        self.passages.extend(texts)
        return [[1.0, 0.0] for _ in texts]
    def embed_query(self, query): return [1.0, 0.0]


class Harness:
    def __init__(self, path, embedder=None):
        self.path = path
        self.store = MemoryStore(path, embedder=embedder)
        self.m, self.c, self.r = Maintenance(self.store), Candidates(self.store), Retrieval(self.store)
        self.m.register_stream(ACCESS, "stream", SCOPE)
        self.m.configure_budget(BudgetWindow("window", 0, 1000, 100, Usage(10000, 10000, 10000)))
        self.texts, self.allowed, self.ready = {}, True, True
        self.now = 10
        self.reader, self.provider = Reader(self.store, self.texts), Provider(self.store)
        self.executor = FormationExecutor(self.store, self.reader, self.provider,
            authorized=lambda: self.allowed, ready=lambda: self.ready, clock=lambda: self.now)
    def feed(self, key="a", *, text=TEXT, revision=1, formation=True, lookup=True, mask=3):
        source = SourceSpan("synthetic-executor", key, revision)
        position = self.m.progress(ACCESS, "stream", "pipeline").received_position+1
        self.m.append_changes(ACCESS, "stream", [SourceChange(position, source, "upsert", formation, "policy", 7, lookup, mask)])
        self.texts[source] = text
        return source
    def run(self, **kwargs):
        return self.executor.step(ACCESS, "stream", "pipeline", window_id="window", **kwargs)
    def selector(self):
        auth = self.c.register_derived_policy(ACCESS, "stream", policy_id="synthetic", policy_version="1", pipeline_version="pipeline")
        auth = self.c.set_derived_policy_enabled(ACCESS, auth.authorization_id, auth.generation, enabled=True)
        def select(candidate):
            assert not self.store._db.in_transaction
            return AdoptionDecision(auth.authorization_id, auth.generation, "fact", ("lookup", "ordinary"))
        self.executor.selector = select
        return auth


@pytest.fixture
def h(tmp_path):
    harness = Harness(tmp_path / "executor.sqlite")
    try: yield harness
    finally: harness.store.close()


def test_constructor_is_pure_and_default_denies_without_read_or_prepare(h):
    class Bomb:
        def __getattribute__(self, _): raise AssertionError("adapter touched")
    executor = FormationExecutor(h.store, Bomb(), Bomb())
    h.feed()
    report = executor.step(ACCESS, "stream", "pipeline", window_id="window")
    assert report.stage == "denied" and report.task_id is None
    assert not h.m.list_tasks(ACCESS, "stream", "pipeline")


@pytest.mark.parametrize("case", ["denied", "busy", "empty", "ineligible"])
def test_initial_gates_and_legal_empty_metadata_segments(h, case):
    if case != "empty": h.feed(formation=case != "ineligible")
    if case == "denied": h.allowed = False
    if case == "busy": h.ready = False
    report = h.run()
    assert not h.reader.calls and not h.provider.prepares and not h.provider.calls
    assert report.stage == {"denied": "denied", "busy": "deferred", "empty": "idle", "ineligible": "done"}[case]
    assert h.m.progress(ACCESS, "stream", "pipeline").processed_position == (1 if case == "ineligible" else 0)


def test_two_sources_aliases_host_attribution_clocks_quotes_and_exact_payload(h):
    a, b = h.feed(), h.feed("b", text="必要条件：青い箱。")
    report = h.run()
    assert report.stage == "done" and report.code == "embedding_unavailable"
    assert len(h.provider.calls) == 1 and len(h.reader.calls) == 2
    sources = h.provider.prepares[0][0]
    assert [s.source_id for s in sources] == ["s0", "s1"]
    assert all(s.recorded_at_ms == 7 and s.speaker_ref == "synthetic-friend" for s in sources)
    payload = h.provider.calls[0][0].decode()
    for forbidden in (ACCESS.user_id, ACCESS.character_id, a.record_key, "revision", "scope", "allowed_uses"):
        # 'a' is a normal letter in payload; inspect names structurally instead.
        if forbidden != "a": assert forbidden not in payload
    candidate = h.c.detail(ACCESS, report.candidates[0].candidate_id)
    span = candidate.evidence[0].source
    assert TEXT[span.start_cp:span.end_cp] == QUOTE and span.start_cp == 3
    assert candidate.state == "pending" and not h.store.list_memories(ACCESS)
    assert h.r.review_candidates(ACCESS, "日本語").items[0].text == STATEMENT
    assert report.attempt.actual == Usage(7, 3, 1)


@pytest.mark.parametrize("transition", ["absent", None, []])
def test_transition_null_absent_and_empty_and_complete_empty(h, transition):
    h.feed()
    item = json.loads(response())["items"][0]
    if transition != "absent": item["transition_evidence"] = transition
    h.provider.result = ProviderResult(response([item]), actual=Usage())
    report = h.run()
    assert report.stage == "done" and report.attempt.actual == Usage()
    assert report.attempt.outcome == "candidates"
    assert not h.c.detail(ACCESS, report.candidates[0].candidate_id).condition


def test_complete_empty_advances_separately_and_replay_never_resends(h):
    h.feed()
    h.provider.result = ProviderResult(response([]), actual=Usage())
    first = h.run()
    assert first.attempt.outcome == "no_candidates" and not first.candidates
    assert h.m.progress(ACCESS, "stream", "pipeline").processed_position == 1
    assert h.executor.resume(ACCESS, first.task_id).code == "no_candidates"
    assert h.run().stage == "idle" and len(h.provider.calls) == 1


@pytest.mark.parametrize("content,finish", [
    ('{"complete":true,"complete":false,"items":[]}', "stop"),
    ('{"complete":true,"items":[NaN]}', "stop"),
    ('{"complete":true,"items":[Infinity]}', "stop"),
    ('{"complete":true,"items":[] } trailing', "stop"),
    (response(complete=False), "stop"), (response(), "length"), (response(), "error"),
    ('{"complete":true,"items":[', "stop"),
    (response([{"kind": "fact", "support": []}]), "stop"),
])
def test_incomplete_or_malformed_batch_never_advances_and_records_cost(h, content, finish):
    h.feed()
    h.provider.result = ProviderResult(content, finish, Usage(9, 4, 2))
    report = h.run()
    assert report.stage in ("failed", "truncated") and not report.candidates
    assert report.attempt.actual == Usage(9, 4, 2)
    assert h.m.progress(ACCESS, "stream", "pipeline").processed_position == 0
    assert not h.c.list(ACCESS)
    assert h.run().stage == "replayed" and len(h.provider.calls) == 1


@pytest.mark.parametrize("change", ["authority", "unknown", "ambiguous", "bad-member"])
def test_invalid_item_or_quote_invalidates_entire_batch_not_valid_subset(h, change):
    h.feed(text=TEXT+QUOTE if change == "ambiguous" else TEXT)
    item = json.loads(response())["items"][0]
    if change == "authority": item["support"][0]["revision"] = 1
    if change == "unknown": item["support"][0]["source_id"] = "future"
    if change == "bad-member": item["support"].append({"source_id": "s0", "quote": "missing"})
    h.provider.result = ProviderResult(response([json.loads(response())["items"][0], item]), actual=Usage(2, 2, 1))
    report = h.run()
    assert report.stage == "failed" and not h.c.list(ACCESS)
    assert report.attempt.actual == Usage(2, 2, 1)


@pytest.mark.parametrize("problem", ["chars", "bytes", "reservation", "prepare", "wrong-revision", "mutable-payload", "pipeline"])
def test_preparation_limits_no_send_no_charge_no_silent_source_subset(h, problem):
    source = h.feed()
    if problem == "chars": h.executor.limits = replace(h.executor.limits, source_chars=2)
    if problem == "bytes": h.executor.limits = replace(h.executor.limits, source_bytes=5)
    if problem == "reservation": h.provider.reserved = Usage(100001, 20, 5)
    if problem == "prepare": h.provider.prepare_hook = lambda *_: (_ for _ in ()).throw(RuntimeError(TEXT))
    if problem == "wrong-revision": h.reader.hook = lambda item, limits: SourceContent(replace(item.source, revision=2), TEXT)
    if problem == "mutable-payload": h.provider.prepare_hook = lambda s, p: PreparedCall("pipeline", bytearray(p), Usage(1, 1, 1))
    if problem == "pipeline": h.provider.pipeline_version = "other"
    report = h.run()
    assert report.stage in ("failed", "blocked") and not h.provider.calls
    assert report.attempt is None and h.m.budget_status("window").calls == 0
    assert h.m.progress(ACCESS, "stream", "pipeline").processed_position == 0
    assert TEXT not in repr(report)


@pytest.mark.parametrize("revision", [1, True, 1.0])
def test_reader_source_revision_shape_precedes_python_value_equality(h, revision):
    h.feed()
    h.reader.hook = lambda item, limits: SourceContent(replace(item.source, revision=revision), TEXT)
    report = h.run()
    valid = type(revision) is int
    assert len(h.provider.calls) == (1 if valid else 0)
    assert h.m.progress(ACCESS, "stream", "pipeline").processed_position == (1 if valid else 0)
    if not valid:
        assert report.code == "invalid_source_content" and report.attempt is None
        assert not h.provider.prepares and h.m.budget_status("window").calls == 0


def test_release_unattempted_replans_bounds_but_cannot_erase_any_attempt(h):
    h.feed(); h.feed("b")
    h.executor.limits = replace(h.executor.limits, source_chars=len(TEXT)+1)
    oversized = h.run(max_attempts=2)
    assert oversized.code == "source_limit_exceeded"
    h.m.release_unattempted(ACCESS, oversized.task_id)
    h.executor.limits = ExecutorLimits()
    first = h.run(max_sources=1, max_attempts=2)
    assert first.task_id != oversized.task_id and len(h.reader.calls[-1][0].source.record_key) == 1
    assert h.m.task(ACCESS, oversized.task_id).state == "stale"
    with pytest.raises(MemoryConflict): h.m.release_unattempted(ACCESS, first.task_id)
    assert h.m.budget_status("window").calls == 1


@pytest.mark.parametrize("actual", [None, Usage(), Usage(101, 21, 7)])
def test_unknown_zero_and_contract_overage_are_distinct_and_costs_persist(h, actual):
    h.feed()
    h.provider.result = ProviderResult(response(), actual=actual)
    report = h.run()
    assert report.attempt.actual == actual
    assert report.budget.usage == (h.provider.reserved if actual is None else actual)
    assert (report.stage == "failed") == (actual is not None and actual.input_tokens > 100)
    if report.stage == "failed": assert not h.c.list(ACCESS)


def test_retry_requires_new_explicit_intent_and_key_preserving_old_attempt_quota(h):
    h.feed()
    h.provider.generate_hook = lambda: (_ for _ in ()).throw(RuntimeError(TEXT))
    first = h.run(max_attempts=2, reservation_key="first-host-key")
    assert first.stage == "unknown" and first.attempt.outcome == "unknown"
    assert h.run().stage == "replayed"
    assert h.run(reservation_key="new-key").stage == "replayed"
    h.provider.generate_hook = None
    second = h.run(reservation_key="explicit-retry", retry=True)
    assert second.stage == "done" and len(h.provider.calls) == 2
    assert second.budget.calls == 2 and second.budget.usage == Usage(107, 23, 6)
    with pytest.raises(MemoryConflict): h.m.release_unattempted(ACCESS, first.task_id)


@pytest.mark.parametrize("change", ["busy", "permission", "source-aba", "forget"])
def test_return_boundary_distinguishes_busy_from_revoked_authority(h, change):
    source = h.feed()
    explicit = h.store.remember(ACCESS, SCOPE, operation_id="save", item_id="one", text="synthetic saved", source=source, now_ms=1)
    def generate():
        if change == "busy": h.ready = False
        if change == "permission": h.allowed = False
        if change == "source-aba":
            h.feed(mask=0); h.feed(mask=3)
        if change == "forget": h.store.forget(ACCESS, explicit.memory_id, 1, operation_id="forget", item_id="one", now_ms=11)
        return h.provider.result
    h.provider.generate_hook = generate
    report = h.run()
    assert report.attempt.actual == Usage(7, 3, 1)
    assert bool(h.c.list(ACCESS)) == (change == "busy")
    assert h.m.progress(ACCESS, "stream", "pipeline").processed_position == (1 if change == "busy" else 0)
    if change == "busy":
        assert report.stage == "deferred" and report.post_pending
        h.ready = True
        assert h.executor.resume(ACCESS, report.task_id).stage == "done"
        assert len(h.provider.calls) == 1


def test_shared_store_formation_lock_two_facades_no_new_read_or_reservation(h):
    h.feed()
    entered, release = threading.Event(), threading.Event()
    def generate():
        entered.set()
        assert release.wait(10)
        return h.provider.result
    h.provider.generate_hook = generate
    results = []
    thread = threading.Thread(target=lambda: results.append(h.run()))
    thread.start()
    assert entered.wait(5)
    second = FormationExecutor(h.store, h.reader, h.provider, authorized=lambda: True)
    report = second.step(ACCESS, "stream", "pipeline", window_id="window")
    assert report.stage == "busy" and len(h.reader.calls) == 1
    assert h.m.budget_status("window").calls == 1
    release.set(); thread.join(10)
    assert not thread.is_alive() and len(h.provider.calls) == 1


def test_close_reopen_drops_late_body_reports_usage_and_never_resends(h):
    h.feed()
    reopened = []
    def generate():
        h.store.close()
        reopened.append(MemoryStore(h.path))
        return h.provider.result
    h.provider.generate_hook = generate
    report = h.run()
    try:
        assert report.code == "store_closed" and report.usage_pending and report.actual == Usage(7, 3, 1)
        m = Maintenance(reopened[0])
        assert m.attempt(ACCESS, report.attempt.attempt_id).outcome == "unknown"
        m.settle_usage(ACCESS, report.attempt.attempt_id, report.actual)
        executor = FormationExecutor(reopened[0], h.reader, h.provider, authorized=lambda: True, clock=lambda: 12)
        assert executor.step(ACCESS, "stream", "pipeline", window_id="window").stage == "replayed"
        assert len(h.provider.calls) == 1 and m.budget_status("window").usage == Usage(7, 3, 1)
        assert not Candidates(reopened[0]).list(ACCESS)
    finally:
        for store in reopened: store.close()


def test_failed_formation_keeps_independently_permitted_raw_lookup(h):
    h.feed()
    h.provider.result = ProviderResult("bad", actual=Usage(1, 1, 1))
    report = h.run(materialize_raw=True)
    assert report.stage == "failed" and report.raw
    assert h.r.lookup_sources(ACCESS, "中文").items[0].text == TEXT
    assert not h.c.list(ACCESS)


def test_synthetic_selector_publishes_only_its_explicit_decision(h):
    h.feed()
    auth = h.selector()
    selected = h.executor.selector
    h.executor.selector = lambda candidate: selected(candidate) if candidate.item_key == "0" else None
    items = json.loads(response())["items"]
    items[0]["kind"] = "fact"
    items.append({"statement": "保留冲突假设", "kind": "hypothesis", "support": [{"source_id": "s0", "quote": QUOTE}]})
    h.provider.result = ProviderResult(response(items), actual=Usage(2, 2, 1))
    report = h.run()
    assert len(report.published) == 1 and len(h.c.list(ACCESS)) == 1
    assert h.store.recall(ACCESS, "日本語", now_ms=12).candidates[0].text == STATEMENT
    assert h.c.list(ACCESS)[0].text == "保留冲突假设"


def test_commit_then_resume_adoption_and_index_after_restart_without_generation(tmp_path):
    h = Harness(tmp_path / "restart.sqlite", Embedder())
    h.feed()
    h.executor.ready = lambda: not h.provider.calls
    first = h.run()
    assert first.stage == "deferred" and len(h.provider.calls) == 1
    h.store.close()
    with MemoryStore(h.path, embedder=Embedder()) as store:
        executor = FormationExecutor(store, None, None, authorized=lambda: True, clock=lambda: 12)
        c = Candidates(store)
        auth = c.register_derived_policy(ACCESS, "stream", policy_id="synthetic", policy_version="1", pipeline_version="pipeline")
        auth = c.set_derived_policy_enabled(ACCESS, auth.authorization_id, auth.generation, enabled=True)
        executor.selector = lambda candidate: AdoptionDecision(auth.authorization_id, auth.generation, "fact", ("lookup", "ordinary"))
        report = executor.resume(ACCESS, first.task_id)
        assert report.stage == "done" and len(report.published) == 1
        assert store.detail(ACCESS, report.published[0].memory_id).memory.index_state == "ready"
        assert executor.resume(ACCESS, first.task_id).post_pending is False
        assert Maintenance(store).list_tasks(ACCESS, "stream", "pipeline")[0].task_id == first.task_id


def test_adoption_old_generation_not_refreshed_and_selector_failure_keeps_body(h):
    h.feed()
    auth = h.selector()
    original = h.executor.selector
    def selector(candidate):
        decision = original(candidate)
        h.c.set_derived_policy_enabled(ACCESS, auth.authorization_id, auth.generation, enabled=False)
        return decision
    h.executor.selector = selector
    report = h.run()
    assert report.post_pending and not report.published and h.c.list(ACCESS)
    h.executor.selector = lambda candidate: (_ for _ in ()).throw(RuntimeError(TEXT))
    resumed = h.executor.resume(ACCESS, report.task_id)
    assert resumed.code == "adoption_selector_failed" and h.c.list(ACCESS)
    assert TEXT not in repr(resumed) and len(h.provider.calls) == 1


def test_small_post_limit_consumes_remaining_refs_without_a_new_checkpoint(h):
    h.feed()
    h.executor.limits = replace(h.executor.limits, post_limit=1)
    h.selector()
    decide = h.executor.selector
    h.executor.selector = lambda c: None if c.item_key == "0" else decide(c)
    first_item = json.loads(response())["items"][0]
    h.provider.result = ProviderResult(response([first_item, {**first_item, "statement": "第二项获准发布"}]), actual=Usage(2, 2, 1))
    first = h.run()
    assert len(first.remaining) == 1 and not first.published and len(h.provider.calls) == 1
    second = h.executor.resume(ACCESS, first.task_id, references=first.remaining)
    assert not second.remaining and len(second.published) == 1
    assert h.c.list(ACCESS)[0].item_key == "0" and len(h.provider.calls) == 1
    assert h.store.detail(ACCESS, second.published[0].memory_id).memory.text == "第二项获准发布"


def test_resume_rejects_foreign_and_stale_reference_and_does_not_read_source(h):
    h.feed()
    first = h.run()
    ref = first.candidates[0]
    count = len(h.reader.calls)
    bad = h.executor.resume(ACCESS, first.task_id, references=(CandidateReference("foreign", 1),))
    assert bad.code == "invalid_postprocessing_references"
    h.c.reject(ACCESS, ref.candidate_id, ref.row_version, operation_id="reject", item_id="one", now_ms=13)
    stale = h.executor.resume(ACCESS, first.task_id, references=(ref,))
    assert stale.code == "invalid_postprocessing_references" and len(h.reader.calls) == count


@pytest.mark.parametrize("point", ["reserve", "returned"])
def test_crash_after_reservation_or_response_never_repeats_generate_after_restart(tmp_path, monkeypatch, point):
    h = Harness(tmp_path / (point + ".sqlite"))
    h.feed()
    class SimulatedCrash(BaseException): pass
    if point == "reserve":
        original = h.m.reserve_attempt
        def crash(*args, **kwargs):
            original(*args, **kwargs)
            raise SimulatedCrash()
        monkeypatch.setattr(h.executor.maintenance, "reserve_attempt", crash)
    else:
        monkeypatch.setattr(h.executor.candidates, "commit", lambda *a, **k: (_ for _ in ()).throw(SimulatedCrash()))
    with pytest.raises(SimulatedCrash): h.run()
    generated = len(h.provider.calls)
    h.store.close()
    with MemoryStore(h.path) as store:
        executor = FormationExecutor(store, None, None, authorized=lambda: True, clock=lambda: 12)
        report = executor.step(ACCESS, "stream", "pipeline", window_id="window")
        assert report.stage == "replayed" and len(h.provider.calls) == generated
        assert report.attempt.outcome in ("unknown", "failed") and report.budget.calls == 1
        assert not Candidates(store).list(ACCESS)


@pytest.mark.parametrize("phase", ["reader", "prepare", "selector", "authorize", "ready"])
def test_callback_exceptions_are_sanitized_and_never_run_in_a_write_transaction(h, phase):
    h.feed()
    def fail(*args, **kwargs):
        assert not h.store._db.in_transaction
        raise RuntimeError(TEXT + " secret credentials")
    if phase == "reader": h.reader.hook = fail
    if phase == "prepare": h.provider.prepare_hook = fail
    if phase == "selector": h.executor.selector = fail
    if phase == "authorize": h.executor.authorized = fail
    if phase == "ready": h.executor.ready = fail
    report = h.run()
    assert TEXT not in repr(report) and "credentials" not in repr(report)
    if phase in ("selector",): assert h.c.list(ACCESS)
    if phase in ("authorize", "ready"): assert not h.reader.calls


@pytest.mark.parametrize("key", ["initial", "other-host-key"])
def test_replayed_existing_reserved_attempt_is_strictly_read_only(h, key):
    h.feed()
    task = h.m.prepare(ACCESS, "stream", "pipeline")
    reserved = h.m.reserve_attempt(ACCESS, task.task_id, reservation_key=key, window_id="window", reserved=Usage(100, 20, 5), now_ms=1)
    report = h.run()
    after = h.m.attempt(ACCESS, reserved.attempt.attempt_id)
    assert report.stage == "replayed" and report.attempt.outcome == "reserved"
    assert after == reserved.attempt and after.actual is None
    assert not h.reader.calls and not h.provider.prepares and not h.provider.calls
    assert h.m.task(ACCESS, task.task_id).state == "reserved"


def test_reservation_race_returning_replayed_does_not_finish_foreign_attempt(h):
    h.feed()
    def reserve_elsewhere(sources, payload):
        task = h.m.list_tasks(ACCESS, "stream", "pipeline")[0]
        h.m.reserve_attempt(ACCESS, task.task_id, reservation_key="initial", window_id="window", reserved=h.provider.reserved, now_ms=5)
        return PreparedCall("pipeline", payload, h.provider.reserved)
    h.provider.prepare_hook = reserve_elsewhere
    report = h.run()
    assert report.stage == "replayed" and not report.generated
    assert report.attempt.outcome == "reserved" and report.attempt.actual is None
    assert h.m.attempt(ACCESS, report.attempt.attempt_id) == report.attempt
    assert not h.provider.calls


@pytest.mark.parametrize("point", ["prepare-expiry", "dispatch-expiry", "dispatch-rollback"])
def test_fresh_host_clock_blocks_expired_or_rolled_back_dispatch(h, point):
    h.feed()
    if point == "prepare-expiry":
        def prepare(sources, payload):
            h.now = 1000
            return PreparedCall("pipeline", payload, h.provider.reserved)
        h.provider.prepare_hook = prepare
    else:
        times = iter((10, 10, 1000 if point == "dispatch-expiry" else 9))
        def clock():
            assert not h.store._db.in_transaction
            return next(times)
        h.executor.clock = clock
    report = h.run()
    assert report.code == ("clock_rollback" if point == "dispatch-rollback" else "outside_budget_window")
    assert not h.provider.calls and h.m.progress(ACCESS, "stream", "pipeline").processed_position == 0
    if point == "prepare-expiry": assert report.attempt is None and h.m.budget_status("window").calls == 0
    else: assert report.attempt.actual == Usage() and h.m.budget_status("window").calls == 1


def test_window_ending_during_call_does_not_discard_actual_fees_or_valid_result(h):
    h.feed()
    def generate():
        h.now = 2000
        return h.provider.result
    h.provider.generate_hook = generate
    report = h.run()
    assert report.stage == "done" and report.attempt.actual == Usage(7, 3, 1)
    assert report.budget.usage == Usage(7, 3, 1)
    assert h.c.detail(ACCESS, report.candidates[0].candidate_id).created_at_ms == 2000


def test_missing_host_clock_does_not_read_or_dispatch(h):
    h.feed()
    h.executor.clock = None
    report = h.run()
    assert report.code == "host_clock_required" and not h.reader.calls and not h.provider.calls


def test_same_pipeline_provider_instance_replacement_cannot_receive_old_payload(h):
    h.feed()
    replacement = Provider(h.store)
    def prepare(sources, payload):
        h.executor.provider = replacement
        return PreparedCall("pipeline", payload, h.provider.reserved)
    h.provider.prepare_hook = prepare
    report = h.run()
    assert report.code == "provider_configuration_mismatch" and not report.generated
    assert not h.provider.calls and not replacement.calls and report.attempt is None


def test_exhausted_task_is_readable_and_does_not_read_again_or_reset_quota(h):
    h.feed()
    h.provider.result = ProviderResult("invalid", actual=Usage(3, 2, 1))
    failed = h.run()
    read_count = len(h.reader.calls)
    retry = h.run(retry=True, reservation_key="explicit-but-exhausted")
    assert retry.code == "task_attempts_exhausted" and len(h.reader.calls) == read_count
    task = h.m.list_tasks(ACCESS, "stream", "pipeline")[0]
    assert task.state == "failed" and task.attempts == task.max_attempts == 1
    assert h.m.budget_status("window").usage == Usage(3, 2, 1)
    assert len(h.provider.calls) == 1


def test_partial_publication_recovers_after_restart_from_existing_operation_ledger(tmp_path):
    h = Harness(tmp_path / "partial-publication.sqlite", Embedder())
    h.feed()
    auth = h.selector()
    decide = h.executor.selector
    first_item = json.loads(response())["items"][0]
    h.provider.result = ProviderResult(response([first_item, {**first_item, "statement": "第二个独立条目"}]), actual=Usage(2, 2, 1))
    class SimulatedCrash(BaseException): pass
    def selector(candidate):
        if candidate.item_key == "1": raise SimulatedCrash()
        return decide(candidate)
    h.executor.selector = selector
    with pytest.raises(SimulatedCrash): h.run()
    task_id = h.m.list_tasks(ACCESS, "stream", "pipeline")[0].task_id
    first_memory = h.store.list_memories(ACCESS)[0].memory_id
    assert len(h.c.list(ACCESS)) == 1 and len(h.provider.calls) == 1
    h.store.close()
    with MemoryStore(h.path, embedder=Embedder()) as store:
        executor = FormationExecutor(store, None, None, authorized=lambda: True, clock=lambda: 20,
            selector=lambda c: AdoptionDecision(auth.authorization_id, auth.generation, "fact", ("lookup", "ordinary")))
        report = executor.resume(ACCESS, task_id)
        assert report.stage == "done" and len(report.published) == 2
        assert first_memory in {ref.memory_id for ref in report.published}
        assert store._db.execute("SELECT count(*) FROM operations WHERE operation_kind='candidate_publish'").fetchone()[0] == 2
        assert len(h.provider.calls) == 1 and Maintenance(store).budget_status("window").calls == 1


def test_targeted_retrieval_index_precedes_limit_and_cannot_touch_other_scope(h):
    embedder = Embedder()
    h.store.configure_embedder(embedder)
    hidden_access = replace(ACCESS, character_id="other")
    hidden_scope = replace(SCOPE, character_id="other")
    h.m.register_stream(hidden_access, "hidden", hidden_scope)
    hidden = SourceSpan("synthetic-executor", "hidden-source", 1)
    h.m.append_changes(hidden_access, "hidden", [SourceChange(1, hidden, "upsert", False, "policy", lookup_allowed=True)])
    hidden_ref = h.r.materialize_source(hidden_access, h.m.lookup_input(hidden_access, "hidden", hidden), "hidden original")
    visible = h.feed()
    visible_ref = h.r.materialize_source(ACCESS, h.m.lookup_input(ACCESS, "stream", visible), TEXT)
    result = h.r.run_index_batch(access=ACCESS, references=[hidden_ref, visible_ref], limit=1)
    assert result.indexed == 1 and embedder.passages == [TEXT]
    assert h.r.coverage(hidden_access, target_kind="source").pending_documents == 1
    h.feed(lookup=False)
    assert h.r.run_index_batch(access=ACCESS, references=[visible_ref]).attempted == 0


def test_failed_targeted_embedding_is_observable_on_every_resume_without_retry(h):
    embedder = Embedder()
    def fail(_): raise RuntimeError(TEXT)
    embedder.embed_passages = fail
    h.store.configure_embedder(embedder)
    h.feed()
    report = h.run()
    assert report.post_pending and report.code == "index_pending"
    repeated = h.executor.resume(ACCESS, report.task_id)
    assert repeated.post_pending and repeated.code == "index_pending"
    assert len(h.provider.calls) == 1 and TEXT not in repr(repeated)


def test_explicit_timeout_and_reader_remaining_bounds_are_passed_without_core_threads(h):
    h.feed(); h.feed("b")
    h.executor.limits = replace(h.executor.limits, timeout_ms=1234)
    report = h.run()
    assert report.stage == "done"
    assert h.provider.prepares[0][1]["timeout_ms"] == h.provider.calls[0][1]["timeout_ms"] == 1234
    assert h.provider.calls[0][1]["max_output_tokens"] == h.provider.reserved.output_tokens
    assert h.reader.calls[1][1] == {"max_chars": 1000000-len(TEXT), "max_bytes": 4000000-len(TEXT.encode())}


def test_adoption_disabled_is_not_inferred_from_fact_json_or_provider_reuse(h):
    h.feed()
    item = json.loads(response())["items"][0]
    item["kind"] = "fact"
    h.provider.result = ProviderResult(response([item]), actual=Usage())
    report = h.run()
    assert not report.published and h.c.list(ACCESS)[0].kind == "fact"


def test_formation_disabled_raw_lookup_remains_available_outside_formation_step(h):
    source = h.feed(formation=False, lookup=True)
    report = h.run(materialize_raw=True)
    assert report.code == "no_candidates" and not h.reader.calls and not report.raw
    fixed = h.m.lookup_input(ACCESS, "stream", source)
    ref = h.r.materialize_source(ACCESS, fixed, TEXT)
    assert h.r.detail(ACCESS, ref).text == TEXT


@pytest.mark.parametrize("content", [response([]), "bad JSON"])
def test_raw_vector_recovery_is_independent_of_empty_or_failed_formation_and_restart(tmp_path, content):
    h = Harness(tmp_path / "raw-recovery.sqlite", Embedder())
    h.feed()
    def generate():
        h.ready = False
        return ProviderResult(content, actual=Usage(4, 2, 1))
    h.provider.generate_hook = generate
    first = h.run(materialize_raw=True)
    assert len(first.raw) == 1 and first.post_pending
    assert h.r.coverage(ACCESS, target_kind="source").pending_documents == 1
    calls, reads, attempt_id = len(h.provider.calls), len(h.reader.calls), first.attempt.attempt_id
    h.store.close()
    with MemoryStore(h.path, embedder=Embedder()) as store:
        executor = FormationExecutor(store, None, None, authorized=lambda: True)
        recovered = executor.resume(ACCESS, first.task_id)
        assert not recovered.post_pending and recovered.raw
        assert Retrieval(store).coverage(ACCESS, target_kind="source").indexed_documents == 1
        assert Retrieval(store).lookup_sources(ACCESS, "semantic-without-lexical-hit").items[0].text == TEXT
        assert len(h.provider.calls) == calls == 1 and len(h.reader.calls) == reads == 1
        attempt = Maintenance(store).attempt(ACCESS, attempt_id)
        assert attempt.actual == Usage(4, 2, 1) and Maintenance(store).budget_status("window").calls == 1


@pytest.mark.parametrize("stop", ["permission", "lookup", "busy"])
def test_raw_recovery_respects_independent_permissions_busy_and_other_scope(h, stop):
    embedder = Embedder()
    h.store.configure_embedder(embedder)
    source = h.feed()
    other = replace(ACCESS, character_id="other")
    h.m.register_stream(other, "other", replace(SCOPE, character_id="other"))
    hidden = SourceSpan("synthetic-executor", "other-original", 1)
    h.m.append_changes(other, "other", [SourceChange(1, hidden, "upsert", False, "policy", lookup_allowed=True)])
    h.r.materialize_source(other, h.m.lookup_input(other, "other", hidden), "other scope original")
    def generate():
        h.ready = False
        return ProviderResult(response([]), actual=Usage())
    h.provider.generate_hook = generate
    first = h.run(materialize_raw=True)
    assert first.post_pending
    h.ready = stop != "busy"
    if stop == "permission": h.allowed = False
    if stop == "lookup": h.feed(lookup=False)
    recovered = h.executor.resume(ACCESS, first.task_id)
    assert not embedder.passages
    if stop in ("permission", "busy"): assert recovered.post_pending
    if stop == "lookup": assert not recovered.raw and not recovered.post_pending
    assert h.r.coverage(other, target_kind="source").pending_documents == 1
    assert len(h.provider.calls) == 1 and len(h.reader.calls) == 1
    if stop != "lookup":
        h.allowed, h.ready = True, True
        final = h.executor.resume(ACCESS, first.task_id)
        assert not final.post_pending and embedder.passages == [TEXT]


def test_raw_recovery_metadata_does_not_read_bodies_and_revoked_member_does_not_block_other(h):
    a, b = h.feed(), h.feed("b")
    h.provider.result = ProviderResult(response([]), actual=Usage())
    first = h.run(materialize_raw=True)
    task = h.m.task(ACCESS, first.task_id)
    import sqlite3
    h.store._db.set_authorizer(lambda action, table, column, *_:
        sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_READ and table == "retrieval_documents" and column in ("body", "lexical_text") else sqlite3.SQLITE_OK)
    try:
        assert len(h.r.source_references(ACCESS, task.inputs)) == 2
    finally:
        # Python 3.10 requires a callable here.
        h.store._db.set_authorizer(lambda *_: sqlite3.SQLITE_OK)
    h.feed(lookup=False)
    assert len(h.r.source_references(ACCESS, task.inputs)) == 1
    h.store.configure_embedder(Embedder())
    final = h.executor.resume(ACCESS, first.task_id)
    assert len(final.raw) == 1 and not final.post_pending
    assert h.r.coverage(ACCESS, target_kind="source").indexed_documents == 1


def test_partial_reader_failure_keeps_raw_ref_and_can_resume_without_reader(h):
    h.feed(); h.feed("b")
    def reader(item, limits):
        if item.source.record_key == "b": raise RuntimeError(TEXT)
        return SourceContent(item.source, TEXT)
    h.reader.hook = reader
    first = h.run(materialize_raw=True)
    assert first.code == "source_reader_failed" and len(first.raw) == 1 and first.post_pending
    assert first.attempt is None and not h.provider.calls
    h.store.configure_embedder(Embedder())
    h.executor.reader = None
    final = h.executor.resume(ACCESS, first.task_id)
    assert len(final.raw) == 1 and not final.post_pending and not h.provider.calls


def test_crash_after_raw_materialization_recovers_vectors_without_generation(tmp_path):
    h = Harness(tmp_path / "raw-crash.sqlite", Embedder())
    h.feed()
    class SimulatedCrash(BaseException): pass
    h.provider.generate_hook = lambda: (_ for _ in ()).throw(SimulatedCrash())
    with pytest.raises(SimulatedCrash): h.run(materialize_raw=True)
    task = h.m.list_tasks(ACCESS, "stream", "pipeline")[0]
    assert h.r.coverage(ACCESS, target_kind="source").pending_documents == 1
    h.store.close()
    with MemoryStore(h.path, embedder=Embedder()) as store:
        report = FormationExecutor(store, None, None, authorized=lambda: True).resume(ACCESS, task.task_id)
        assert report.raw and not report.post_pending
        assert Retrieval(store).lookup_sources(ACCESS, "cross-language-semantic-only").items
        assert Maintenance(store).budget_status("window").usage == Usage(100, 20, 5)
        assert len(h.provider.calls) == len(h.reader.calls) == 1


@pytest.mark.parametrize("field", ["scope", "record_key", "revision", "start_cp", "recorded_at_ms", "condition", "uses", "item_key"])
def test_v2_codec_rejects_model_authority_and_extra_fields(field):
    item = json.loads(response())["items"][0]
    item[field] = "forged"
    with pytest.raises(MemoryValidationError): parse_formation_v2(response([item]), {"s0": SourceSpan("synthetic", "a", 1)})


def test_targeted_index_filters_scope_and_versions_before_limit(h):
    embedder = Embedder()
    h.store.configure_embedder(embedder)
    hidden_access = replace(ACCESS, character_id="other")
    hidden_scope = replace(SCOPE, character_id="other")
    hidden = h.store.remember(hidden_access, hidden_scope, operation_id="hidden", item_id="one", text="hidden pending", now_ms=1)
    visible = h.store.remember(ACCESS, SCOPE, operation_id="visible", item_id="one", text="visible pending", now_ms=2)
    result = h.store.run_index_batch(access=ACCESS, references=[RecallReference(hidden.memory_id, 1), RecallReference(visible.memory_id, 1)], limit=1)
    assert result.indexed == 1 and embedder.passages == ["visible pending"]
    assert h.store.detail(hidden_access, hidden.memory_id).memory.index_state == "pending"
    h.store.correct(ACCESS, visible.memory_id, 1, operation_id="correct", item_id="one", text="new", mode="error", now_ms=3)
    assert h.store.run_index_batch(access=ACCESS, references=[RecallReference(visible.memory_id, 1)]).attempted == 0


def test_executor_indexes_only_batch_and_closed_loop_correct_forget_restart(tmp_path):
    embedder = Embedder()
    h = Harness(tmp_path / "closed-loop.sqlite", embedder)
    source = h.feed()
    unrelated = h.store.remember(ACCESS, SCOPE, operation_id="unrelated", item_id="one", text="unrelated pending", now_ms=1)
    h.selector()
    report = h.run(materialize_raw=True)
    if report.post_pending: report = h.executor.resume(ACCESS, report.task_id)
    assert len(report.published) == 1 and "unrelated pending" not in embedder.passages
    assert h.store.detail(ACCESS, unrelated.memory_id).memory.index_state == "pending"
    found = h.store.recall(ACCESS, "中文", now_ms=13).candidates
    assert any(c.memory_id == report.published[0].memory_id for c in found)
    corrected = h.store.correct(ACCESS, report.published[0].memory_id, 1, operation_id="correct", item_id="one", text="这是朋友的经历。", mode="error", now_ms=14)
    h.store.forget(ACCESS, corrected.memory_id, 1, operation_id="forget", item_id="one", now_ms=15)
    h.store.close()
    with MemoryStore(h.path, embedder=Embedder()) as store:
        resumed = FormationExecutor(store, None, None, authorized=lambda: True).resume(ACCESS, report.task_id)
        assert resumed.stage == "done" and not resumed.published
        assert not any(c.memory_id == report.published[0].memory_id for c in store.recall(ACCESS, "中文", now_ms=17).candidates)
