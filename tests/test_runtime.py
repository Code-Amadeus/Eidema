"""Deterministic scheduler contracts. Providers/embeddings are synthetic only."""
from contextlib import closing
from dataclasses import replace
import sqlite3

import pytest

from eidema import (
    MaintenanceRuntime, RuntimeConfig, RuntimeLane, SourceDelivery, StreamProgress,
    FormationExecutor, ColdReflectionExecutor, ExecutorLimits, ProviderResult,
    SourceChange, SourceSpan, Usage, MemoryConflict, MemoryValidationError,
    AccessScope, MemoryNotFound, MemoryStore, Maintenance,
)
from test_executor import Harness, Provider, Embedder, ACCESS, SCOPE, TEXT, QUOTE, response


class RuntimeHarness:
    def __init__(self, tmp_path, *, embedder=None, config=None):
        self.h = Harness(tmp_path / "memory.sqlite", embedder=embedder)
        self.syncs = []
        self.lanes = (RuntimeLane("warm", ACCESS, "stream", "pipeline", self.h.executor),)
        self.config = config or RuntimeConfig(enabled=True, quiet_ms=0)
        self.h.provider.result = ProviderResult(response([]), actual=Usage())
        self.open_runtime()

    @property
    def db(self):
        return self.h.store._db

    def sync(self, lane, *, limit):
        assert not self.db.in_transaction
        self.syncs.append((lane.key, limit))
        progress = self.h.m.progress(lane.access, lane.stream_id, lane.pipeline_version)
        return SourceDelivery(lane.stream_id, progress.received_position, progress, 0, True)

    def open_runtime(self):
        self.runtime = MaintenanceRuntime(self.h.store, self.lanes, runtime_id="synthetic-runtime",
            sync=self.sync, clock=lambda: self.h.now, config=self.config)
        self.runtime.initialize()

    def reopen_host(self):
        self.open_runtime()

    def second_lane(self):
        h = self.h
        h.m.register_stream(ACCESS, "second", SCOPE)
        provider = Provider(h.store)
        provider.pipeline_version = "pipeline-second"
        provider.result = ProviderResult(response([]), actual=Usage())
        executor = FormationExecutor(h.store, h.reader, provider, authorized=lambda: True, clock=lambda: h.now)
        source = SourceSpan("synthetic-runtime-second", "source", 1)
        h.m.append_changes(ACCESS, "second", [SourceChange(1, source, "upsert", True, "policy", 1, True, 3)])
        h.texts[source] = TEXT
        return RuntimeLane("second", ACCESS, "second", provider.pipeline_version, executor), provider

    def tick(self):
        return self.runtime.tick(window_id="window")

    def close(self):
        self.h.store.close()


@pytest.fixture
def r(tmp_path):
    harness = RuntimeHarness(tmp_path)
    try:
        yield harness
    finally:
        harness.close()


def test_constructor_is_pure_and_disabled_tick_synchronizes_without_body_or_model(r):
    class Bomb:
        def __getattribute__(self, key):
            raise AssertionError(key)
    MaintenanceRuntime(Bomb(), (), runtime_id="unused", sync=Bomb(), clock=Bomb())
    r.h.feed()
    r.runtime.config = RuntimeConfig()
    report = r.tick()
    assert report.stage == "disabled" and report.unit is None
    assert r.syncs == [("warm", 100)]
    assert not r.h.reader.calls and not r.h.provider.prepares and not r.h.provider.calls
    assert not r.h.m.list_tasks(ACCESS, "stream", "pipeline")
    assert report.received_position == 1 and report.processed_position == 0
    assert report.semantic_review == "none"


def test_disabled_metadata_delivery_applies_withdrawal_to_old_candidate(r):
    source = r.h.feed()
    r.h.provider.result = ProviderResult(response(), actual=Usage())
    first = r.tick()
    assert first.step.candidates
    r.runtime.config = replace(r.config, enabled=False)
    delivered = []
    def synchronize(lane, *, limit):
        if not delivered:
            r.h.m.append_changes(ACCESS, "stream", [SourceChange(2, source, "withdraw", False, "revoked", 20, False, 0)])
            delivered.append(True)
        progress = r.h.m.progress(ACCESS, "stream", "pipeline")
        return SourceDelivery("stream", 2, progress, 1, True)
    r.runtime.sync = synchronize
    report = r.tick()
    assert report.stage == "disabled" and report.received_position == 2
    assert len(r.h.provider.calls) == 1 and not r.h.c.list(ACCESS)
    assert not r.h.r.review_candidates(ACCESS, "synthetic").items


def test_outer_transaction_is_preserved_and_connection_settings_are_untouched(r):
    factory = r.db.row_factory
    before = r.db.execute("PRAGMA foreign_keys").fetchone()
    r.runtime.initialize()
    r.h.feed()
    r.tick()
    assert r.db.row_factory is factory
    assert r.db.execute("PRAGMA foreign_keys").fetchone() == before
    r.db.execute("BEGIN")
    r.db.execute("CREATE TABLE outer_sentinel (value TEXT)")
    for operation in (r.runtime.initialize, r.tick):
        with pytest.raises(MemoryConflict, match="runtime_outer_transaction"):
            operation()
        assert r.db.in_transaction
    r.db.rollback()
    assert not r.db.execute("SELECT name FROM sqlite_master WHERE name='outer_sentinel'").fetchall()


def test_lane_bindings_reject_duplicates_foreign_access_and_rebinding(r):
    with pytest.raises(MemoryConflict, match="duplicate_runtime_lane"):
        MaintenanceRuntime(r.h.store, r.lanes * 2, runtime_id="duplicate", sync=r.sync, clock=lambda: 10).initialize()
    changed = replace(r.lanes[0], pipeline_version="another")
    with pytest.raises(MemoryConflict, match="runtime_binding_conflict"):
        MaintenanceRuntime(r.h.store, (changed,), runtime_id="synthetic-runtime", sync=r.sync, clock=lambda: 10).initialize()
    foreign = replace(r.lanes[0], access=AccessScope("foreign", "character-a", "project-a"))
    with pytest.raises(MemoryValidationError, match="unauthorized_scope"):
        MaintenanceRuntime(r.h.store, (foreign,), runtime_id="foreign", sync=r.sync, clock=lambda: 10).initialize()
    for config in (RuntimeConfig(enabled=1), RuntimeConfig(quiet_ms=True), RuntimeConfig(sync_limit=1001)):
        with pytest.raises(MemoryValidationError):
            MaintenanceRuntime(r.h.store, r.lanes, runtime_id="invalid", sync=r.sync, clock=lambda: 10, config=config).initialize()


def test_quiet_time_and_dirty_anchor_survive_reopen_without_freezing_a_task(r):
    r.runtime.config = replace(r.config, quiet_ms=100)
    r.h.feed()
    assert r.tick().stage == "coalescing"
    assert not r.h.m.list_tasks(ACCESS, "stream", "pipeline")
    r.config = r.runtime.config
    r.reopen_host()
    r.h.now = 109
    assert r.tick().stage == "coalescing"
    r.h.now = 110
    assert r.tick().unit == "formation"
    assert len(r.h.provider.calls) == 1


def test_schema19_legacy_scheduler_import_preserves_pending_work_once(tmp_path):
    core = tmp_path / "memory.sqlite"
    legacy = tmp_path / "memory.maintenance.sqlite3"
    r = RuntimeHarness(tmp_path, config=RuntimeConfig(enabled=True, quiet_ms=100))
    try:
        r.h.feed()
        assert r.tick().stage == "coalescing"
        with closing(sqlite3.connect(legacy)) as old:
            for table in ("eidema_runtime", "eidema_runtime_lanes"):
                ddl = r.db.execute("SELECT sql FROM sqlite_master WHERE name=?", (table,)).fetchone()[0]
                old.execute(ddl)
                rows = [tuple(row) for row in r.db.execute("SELECT * FROM " + table)]
                old.executemany("INSERT INTO " + table + " VALUES(" + ",".join("?" for _ in rows[0]) + ")", rows)
            old.commit()
    finally:
        r.close()

    legacy_bytes = legacy.read_bytes()
    with closing(sqlite3.connect(core)) as old, old:
        old.execute("DROP TABLE eidema_runtime_lanes")
        old.execute("DROP TABLE eidema_runtime")
        old.execute("UPDATE store_state SET schema_version=19")

    # Build the adapter before initialize, as normal Hosts do.
    store = MemoryStore(core)
    try:
        r.h.store = store
        r.h.m = Maintenance(store)
        r.h.provider.store = store
        r.h.reader.store = store
        r.h.executor = FormationExecutor(store, r.h.reader, r.h.provider,
            authorized=lambda: True, clock=lambda: r.h.now)
        r.lanes = (replace(r.lanes[0], executor=r.h.executor),)
        runtime_id = "synthetic-runtime"
        assert r.db.execute("SELECT schema_version FROM store_state").fetchone()[0] == 20
        assert MaintenanceRuntime.import_legacy_checkpoint(store, legacy, runtime_id=runtime_id)
        assert MaintenanceRuntime.bound_lane_keys(store, runtime_id) == ("warm",)
        r.open_runtime()
        r.h.now = 109
        report = r.tick()
        assert report.stage == "coalescing" and report.wake_at_ms == 110
        r.h.now = 110
        assert r.tick().step.generated and len(r.h.provider.calls) == 1
        assert not MaintenanceRuntime.import_legacy_checkpoint(store, legacy, runtime_id=runtime_id)
        assert legacy.read_bytes() == legacy_bytes and not tuple(r.db.execute("PRAGMA foreign_key_check"))
    finally:
        r.close()


def test_reopening_schema20_preserves_the_resolved_maintenance_cursor(tmp_path, monkeypatch):
    path = tmp_path / "memory.sqlite"
    with MemoryStore(path) as store:
        maintenance = Maintenance(store)
        maintenance.register_stream(ACCESS, "stream", SCOPE)
        # Durable completion order is independent of the attempts' physical
        # rowids. Use the opposite insertion order to distinguish the two.
        store._db.executemany(
            "INSERT INTO formation_tasks(task_id,stream_id,pipeline_version,cursor_before,cursor_after,state,"
            "max_attempts,current_attempt_id,reformation_key,maintenance_completion_order) "
            "VALUES(?,'stream','pipeline',0,0,'done',1,?,?,?)",
            (("first", "attempt-first", "quote-gap-repair-v1:first", 1),
             ("second", "attempt-second", "quote-gap-repair-v1:second", 2)),
        )
        store._db.execute("INSERT INTO maintenance_budgets VALUES('window',0,100,2,0,0,0)")
        store._db.executemany(
            "INSERT INTO formation_attempts(attempt_id,task_id,reservation_key,window_id,reserved_input_tokens,"
            "reserved_output_tokens,reserved_cost_units,outcome,reserved_at_ms) "
            "VALUES(?,?,'initial','window',0,0,0,'no_candidates',0)",
            (("attempt-second", "second"), ("attempt-first", "first")),
        )
        pending = maintenance.list_resolved_maintenance_tasks(ACCESS, "stream", "pipeline", after_task_id="first")
        assert [task.task_id for task in pending] == ["second"]

    statements = []
    connect = sqlite3.connect

    def trace_connect(*args, **kwargs):
        db = connect(*args, **kwargs)
        db.set_trace_callback(statements.append)
        return db

    monkeypatch.setattr(sqlite3, "connect", trace_connect)
    with MemoryStore(path) as reopened:
        resumed = Maintenance(reopened).list_resolved_maintenance_tasks(
            ACCESS, "stream", "pipeline", after_task_id="first")
        assert [task.task_id for task in resumed] == ["second"]
    assert not any(sql.strip().lower() == "pragma foreign_key_check" for sql in statements)


def test_successive_sparse_batches_each_receive_a_fresh_quiet_interval(r):
    r.runtime.config = replace(r.config, quiet_ms=100, batch_events=1000)
    r.h.feed("first")
    assert r.tick().stage == "coalescing"
    r.h.now = 110
    assert r.tick().unit == "formation"
    # The next arrival precedes any idle tick that could have cleared anchors.
    r.h.now = 200
    r.h.feed("second")
    assert r.tick().unit == "postprocessing"
    r.h.now = 299
    assert r.tick().stage == "coalescing"
    assert len(r.h.provider.calls) == 1
    r.h.now = 300
    assert r.tick().unit == "formation" and len(r.h.provider.calls) == 2


def test_max_wait_is_not_reset_by_arrivals_and_burst_is_immediately_due(tmp_path):
    r = RuntimeHarness(tmp_path, config=RuntimeConfig(enabled=True, quiet_ms=100, max_wait_ms=200, batch_events=1000))
    try:
        for index in range(5):
            r.h.feed(str(index))
            report = r.tick()
            assert report.stage == ("formation" if index == 4 else "coalescing")
            r.h.now += 50
        assert len(r.h.provider.calls) == 1
        assert r.h.m.progress(ACCESS, "stream", "pipeline").processed_position == 5
    finally:
        r.close()
    other = tmp_path / "burst"
    r = RuntimeHarness(other, config=RuntimeConfig(enabled=True, batch_events=2))
    try:
        r.h.feed("a")
        r.h.feed("b")
        assert r.tick().unit == "formation" and len(r.h.provider.calls) == 1
    finally:
        r.close()


@pytest.mark.parametrize("now,code", [(9, "clock_rollback"), (True, "invalid_runtime_clock")])
def test_bad_clock_is_observable_and_does_not_prevent_authority_sync(r, now, code):
    r.h.feed()
    r.runtime.config = replace(r.config, enabled=False)
    r.tick()
    r.h.now = now
    r.runtime.config = r.config
    report = r.tick()
    assert report.code == code and report.unit is None
    assert len(r.syncs) == 2 and not r.h.provider.prepares
    assert not r.h.m.list_tasks(ACCESS, "stream", "pipeline")


def test_round_robin_survives_restart_and_a_tick_generates_at_most_once(r):
    r.h.feed()
    second, provider = r.second_lane()
    # A distinct runtime ID gives the finalized two-lane binding its own cursor.
    r.lanes += (second,)
    r.runtime = MaintenanceRuntime(r.h.store, r.lanes, runtime_id="two-lanes", sync=r.sync, clock=lambda: r.h.now, config=r.config)
    r.runtime.initialize()
    assert r.tick().lane_key == "warm"
    r.runtime = MaintenanceRuntime(r.h.store, r.lanes, runtime_id="two-lanes", sync=r.sync, clock=lambda: r.h.now, config=r.config)
    r.runtime.initialize()
    assert r.tick().lane_key == "second"
    assert len(r.h.provider.calls) == len(provider.calls) == 1


@pytest.mark.parametrize("gate", ["permission", "resource"])
def test_blocked_lane_does_not_prepare_or_starve_runnable_sibling(r, gate):
    r.h.feed()
    second, provider = r.second_lane()
    if gate == "permission":
        r.h.allowed = False
    else:
        r.h.ready = False
    runtime = MaintenanceRuntime(r.h.store, (*r.lanes, second), runtime_id="two-lanes", sync=r.sync, clock=lambda: r.h.now, config=r.config)
    runtime.initialize()
    report = runtime.tick(window_id="window")
    assert report.lane_key == "second" and report.unit == "formation"
    assert not r.h.provider.prepares and len(provider.calls) == 1
    assert report.observations[0][1] == ("denied" if gate == "permission" else "deferred")


@pytest.mark.parametrize("receipt", ["partial", "wrong-pipeline", "forged-progress"])
def test_partial_or_mismatched_fresh_delivery_never_enables_a_call(r, receipt):
    r.h.feed()
    def sync(lane, *, limit):
        progress = r.h.m.progress(ACCESS, "stream", "pipeline")
        if receipt == "wrong-pipeline":
            return SourceDelivery("stream", 1, replace(progress, pipeline_version="wrong"), 0, True)
        if receipt == "forged-progress":
            return SourceDelivery("stream", 2, replace(progress, received_position=2), 0, True)
        return SourceDelivery("stream", 2, progress, 0, False)
    r.runtime.sync = sync
    report = r.tick()
    assert report.stage == "backlog" and report.unit is None
    assert not r.h.reader.calls and not r.h.provider.prepares


def test_frozen_pending_task_reuses_context_despite_later_events(r):
    r.h.feed()
    selections = []
    def context(lane):
        assert not r.db.in_transaction
        selections.append(lane.key)
        return ()
    r.runtime.lanes = (replace(r.lanes[0], context=context),)
    r.h.reader.hook = lambda *args: (_ for _ in ()).throw(RuntimeError("synthetic"))
    first = r.tick()
    assert first.step.attempt is None and len(selections) == 1
    task = r.h.m.task(ACCESS, first.step.task_id)
    r.h.feed("later")
    r.h.reader.hook = None
    second = r.tick()
    assert second.step.task_id == task.task_id and len(selections) == 1
    assert len(r.h.provider.prepares[0][0]) == 1
    assert r.h.m.progress(ACCESS, "stream", "pipeline").processed_position == 1


def test_unknown_is_held_and_explicit_abandon_preserves_cost_and_gap(r):
    r.h.feed()
    r.h.provider.generate_hook = lambda: (_ for _ in ()).throw(RuntimeError("synthetic unknown"))
    first = r.tick()
    assert first.step.attempt.outcome == "unknown" and first.step.attempt.actual is None
    r.h.feed("later")
    r.reopen_host()
    held = r.tick()
    assert held.stage == "held" and held.code == "unknown" and held.unit is None
    r.runtime.lanes = (replace(r.lanes[0], failure_policy="abandon"),)
    abandoned = r.tick()
    assert abandoned.unit == "abandonment" and abandoned.processed_position == 1
    task = r.h.m.list_abandoned_tasks(ACCESS, "stream", "pipeline")[0]
    assert task.task_id == first.step.task_id
    assert len(r.h.provider.calls) == r.h.m.budget_status("window").calls == 1
    assert r.h.m.budget_status("window").usage == r.h.provider.reserved
    assert r.tick().unit == "postprocessing"
    r.h.provider.generate_hook = None
    assert r.tick().unit == "formation" and len(r.h.provider.calls) == 2


def test_live_reserved_attempt_cannot_be_abandoned_or_resent(r):
    r.h.feed()
    task = r.h.m.prepare(ACCESS, "stream", "pipeline")
    attempt = r.h.m.reserve_attempt(ACCESS, task.task_id, reservation_key="initial", window_id="window", reserved=Usage(5, 2, 1), now_ms=r.h.now)
    r.runtime.lanes = (replace(r.lanes[0], failure_policy="abandon"),)
    report = r.tick()
    assert report.stage == "held" and report.code == "reserved"
    assert r.h.m.current_attempt(ACCESS, task.task_id) == attempt.attempt
    assert not r.h.reader.calls and not r.h.provider.prepares


@pytest.mark.parametrize("max_runs", [1, 2])
def test_cold_cadence_precedes_reader_and_prepare_and_survives_store_restart(tmp_path, max_runs):
    r = RuntimeHarness(tmp_path)
    try:
        r.h.executor = ColdReflectionExecutor(r.h.store, r.h.reader, r.h.provider, max_runs=max_runs, authorized=lambda: True, clock=lambda: r.h.now)
        r.lanes = (RuntimeLane("cold", ACCESS, "stream", "pipeline", r.h.executor),)
        r.runtime = MaintenanceRuntime(r.h.store, r.lanes, runtime_id="cold-runtime", sync=r.sync, clock=lambda: r.h.now, config=r.config)
        r.runtime.initialize()
        for index in range(max_runs):
            r.h.feed("cold-" + str(index))
            assert r.tick().unit == "formation"
            assert r.tick().unit == "postprocessing"
        r.h.feed("later")
    finally:
        r.close()
    r = RuntimeHarness(tmp_path)
    try:
        r.h.executor = ColdReflectionExecutor(r.h.store, r.h.reader, r.h.provider, max_runs=max_runs, authorized=lambda: True, clock=lambda: r.h.now)
        r.lanes = (RuntimeLane("cold", ACCESS, "stream", "pipeline", r.h.executor),)
        r.runtime = MaintenanceRuntime(r.h.store, r.lanes, runtime_id="cold-runtime", sync=r.sync, clock=lambda: r.h.now, config=r.config)
        r.runtime.initialize()
        report = r.tick()
        assert report.stage == "cadence" and not r.h.reader.calls and not r.h.provider.prepares
        assert r.h.m.cold_status(r.h.now, max_runs=max_runs).used == max_runs
    finally:
        r.close()


def test_resolved_pagination_and_oldest_postwork_are_not_limited_to_latest100(r):
    r.h.feed()
    r.h.provider.result = ProviderResult(response(), actual=Usage())
    first = r.h.run()
    assert first.post_pending
    for index in range(105):
        r.h.feed(str(index), formation=False)
        r.h.m.prepare(ACCESS, "stream", "pipeline", max_events=1)
    assert len(r.h.m.list_tasks(ACCESS, "stream", "pipeline")) == 100
    tasks, cursor = [], 0
    while True:
        page = r.h.m.list_resolved_tasks(ACCESS, "stream", "pipeline", after_position=cursor, limit=17)
        if not page:
            break
        tasks.extend(page)
        cursor = page[-1].cursor_after
    assert len(tasks) == 106 and tasks[0].task_id == first.task_id
    report = r.tick()
    assert report.step.task_id == first.task_id and report.postprocessed_position == 0
    assert len(r.h.provider.calls) == 1
    for value in (-1, True, 0.5):
        with pytest.raises(MemoryValidationError):
            r.h.m.list_resolved_tasks(ACCESS, "stream", "pipeline", after_position=value)


def test_fixed_post_chunks_reopen_with_fresh_versions_and_converge(tmp_path):
    r = RuntimeHarness(tmp_path, embedder=Embedder())
    try:
        r.h.executor.limits = ExecutorLimits(post_limit=2, max_chunks=1)
        r.h.selector()
        r.h.feed()
        items = [{"statement": "synthetic item " + str(i), "kind": "hypothesis", "support": [{"source_id": "s0", "quote": QUOTE}]} for i in range(7)]
        r.h.provider.result = ProviderResult(response(items), actual=Usage())
        first = r.tick()
        assert first.step.post_pending and len(r.h.provider.calls) == 1
        seen = []
        resume = r.h.executor.resume
        def tracked(*args, references=None):
            assert not r.db.in_transaction
            current = r.h.c.result(ACCESS, first.step.attempt.attempt_id).candidates
            assert all(ref in current for ref in references)
            seen.append(tuple(ref.candidate_id for ref in references))
            return resume(*args, references=references)
        r.h.executor.resume = tracked
        pending_offsets = []
        for _ in range(30):
            r.reopen_host()
            report = r.tick()
            assert report.unit == "postprocessing"
            pending_offsets.append(report.post_offset)
            if report.postprocessed_position == 1:
                break
        else:
            pytest.fail("bounded postprocessing did not converge")
        assert len(r.h.provider.calls) == 1
        assert any(a == b for a, b in zip(seen, seen[1:]))
        assert {2, 4, 6} <= set(pending_offsets)
        memories = r.h.store.list_memories(ACCESS)
        assert len(memories) == 7 and all(item.index_state == "ready" for item in memories)
    finally:
        r.close()


def test_pending_chunk_revocation_does_not_resurrect_old_bodies(r):
    r.h.executor.limits = ExecutorLimits(post_limit=1, max_chunks=1)
    r.h.feed()
    items = [{"statement": "old synthetic " + str(i), "kind": "hypothesis", "support": [{"source_id": "s0", "quote": QUOTE}]} for i in range(3)]
    r.h.provider.result = ProviderResult(response(items), actual=Usage())
    first = r.tick()
    assert first.step.post_pending
    assert r.tick().post_offset == 0
    r.h.feed(revision=2, formation=False, lookup=False, mask=0)
    for _ in range(4):
        report = r.tick()
        if report.postprocessed_position == 1:
            break
    assert report.postprocessed_position == 1 and len(r.h.provider.calls) == 1
    assert not r.h.c.list(ACCESS) and not r.h.store.list_memories(ACCESS)
    assert not r.h.r.review_candidates(ACCESS, "old synthetic").items


def test_mechanical_completion_reports_pending_semantic_review_separately(tmp_path):
    r = RuntimeHarness(tmp_path, embedder=Embedder())
    try:
        r.h.feed()
        r.h.provider.result = ProviderResult(response(), actual=Usage())
        formed = r.tick()
        assert formed.semantic_review == "pending"
        processed = r.tick()
        assert processed.postprocessed_position == 1 and processed.semantic_review == "pending"
        assert not r.h.store.list_memories(ACCESS)
        candidate = r.h.c.result(ACCESS, formed.step.attempt.attempt_id).candidates[0]
        r.h.c.reject(ACCESS, candidate.candidate_id, candidate.row_version,
                     operation_id="synthetic-review", item_id="one", now_ms=r.h.now)
        assert r.tick().semantic_review == "none"
    finally:
        r.close()


@pytest.mark.parametrize("boundary", ["sync", "observe"])
def test_lane_errors_are_sanitized_and_independent_work_remains_runnable(r, boundary):
    r.h.feed()
    second, provider = r.second_lane()
    runtime = MaintenanceRuntime(r.h.store, (*r.lanes, second), runtime_id="errors", sync=r.sync, clock=lambda: r.h.now, config=r.config)
    runtime.initialize()
    secret = "synthetic private source body must never enter a report"
    if boundary == "sync":
        def sync(lane, *, limit):
            if lane.key == "warm":
                raise MemoryConflict(secret)
            return r.sync(lane, limit=limit)
        runtime.sync = sync
    else:
        observe = runtime._observe
        def fail_observe(lane, *args):
            if lane.key == "warm":
                raise RuntimeError(secret)
            return observe(lane, *args)
        runtime._observe = fail_observe
    report = runtime.tick(window_id="window")
    assert report.lane_key == "second" and len(provider.calls) == 1
    assert secret not in repr(report)
    assert report.observations[0][2] == ("source_sync_failed" if boundary == "sync" else "lane_contract_failed")
    assert not r.h.provider.prepares


def test_missing_window_does_not_block_other_lanes_resolved_postwork(r):
    r.h.feed()
    second, provider = r.second_lane()
    second.executor.step(ACCESS, "second", "pipeline-second", window_id="window")
    runtime = MaintenanceRuntime(r.h.store, (*r.lanes, second), runtime_id="missing-window", sync=r.sync, clock=lambda: r.h.now, config=r.config)
    runtime.initialize()
    report = runtime.tick(window_id="not-configured")
    assert report.observations[0] == ("warm", "budget", "budget_not_found")
    assert report.lane_key == "second" and report.unit == "postprocessing"
    assert not r.h.provider.prepares and len(provider.calls) == 1


def test_adapter_exception_after_generation_still_consumes_the_tick_unit(r):
    r.h.feed()
    second, provider = r.second_lane()
    runtime = MaintenanceRuntime(r.h.store, (*r.lanes, second), runtime_id="unit-error", sync=r.sync, clock=lambda: r.h.now, config=r.config)
    runtime.initialize()
    step = r.h.executor.step
    def lose_return(*args, **kwargs):
        step(*args, **kwargs)
        raise MemoryConflict("synthetic private provider payload")
    r.h.executor.step = lose_return
    report = runtime.tick(window_id="window")
    assert report.unit == "formation" and report.code == "formation_failed"
    assert len(r.h.provider.calls) == 1 and not provider.calls
    assert "private provider payload" not in repr(report)


def test_append_lane_preserves_pending_work_dirty_anchor_and_accounting(r):
    r.h.feed()
    r.h.provider.result = ProviderResult(response(), actual=Usage())
    first = r.tick()
    r.h.feed("later")
    assert r.tick().post_offset == 0
    checkpoint = r.db.execute("SELECT * FROM eidema_runtime_lanes WHERE lane_key='warm'").fetchone()
    old_runtime = r.runtime
    second, provider = r.second_lane()
    r.lanes += (second,)
    r.open_runtime()
    assert r.db.execute("SELECT * FROM eidema_runtime_lanes WHERE lane_key='warm'").fetchone() == checkpoint
    with pytest.raises(MemoryConflict, match="runtime_binding_conflict"):
        old_runtime.tick(window_id="window")
    assert r.tick().unit == "postprocessing"
    r.reopen_host()
    assert r.tick().lane_key == "second" and len(provider.calls) == 1
    assert len(r.h.provider.calls) == 1 and r.h.m.budget_status("window").calls == 2
    assert r.h.m.task(ACCESS, first.step.task_id).state == "done"
    for lanes in (r.lanes[:1], tuple(reversed(r.lanes)), (replace(r.lanes[0], key="rebound"), r.lanes[1])):
        with pytest.raises(MemoryConflict, match="runtime_binding_conflict"):
            MaintenanceRuntime(r.h.store, lanes, runtime_id="synthetic-runtime", sync=r.sync, clock=lambda: r.h.now, config=r.config).initialize()
