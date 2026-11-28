from schema19_test_support import historical_rows, schema19_rows, reconstruct_historical
"""Explicit failure resolution preserves gaps, accounting and source identity."""
from dataclasses import replace
import hashlib
from pathlib import Path
import sqlite3

import pytest

from eidema import (MemoryStore, Maintenance, MemoryScope, MemoryConflict, MemoryNotFound,
    MemoryValidationError, Usage, BudgetWindow, Candidates, CandidateDraft, EvidenceQuote,
    Retrieval, OutputReadSet, SourceSpan, FormationExecutor)
from synthetic_host import ACCESS, SCOPE
from test_source_outbox import event


def setup(path):
    store = MemoryStore(path)
    maintenance = Maintenance(store)
    maintenance.register_stream(ACCESS, "stream", SCOPE)
    maintenance.configure_budget(BudgetWindow("budget", 0, 200_000_000, 1000, Usage(10000, 10000, 10000)))
    return store, maintenance


def reserve(maintenance, task, *, key="one", now=100):
    return maintenance.reserve_attempt(ACCESS, task.task_id, reservation_key=key,
        window_id="budget", reserved=Usage(3, 2, 1), now_ms=now).attempt


@pytest.mark.parametrize("outcome", ["failed", "truncated", "recovered-unknown"])
def test_explicit_resolution_all_failure_classes_replay_late_results_and_new_input(tmp_path, outcome):
    path = tmp_path / "memory.sqlite"
    store, maintenance = setup(path)
    try:
        source = event().source
        maintenance.append_changes(ACCESS, "stream", [event()])
        task = maintenance.prepare(ACCESS, "stream", "pipeline")
        attempt = reserve(maintenance, task)
        if outcome == "recovered-unknown":
            store.close()
            store = MemoryStore(path)
            maintenance = Maintenance(store)
            assert maintenance.attempt(ACCESS, attempt.attempt_id).outcome == "unknown"
        else:
            maintenance.finish_attempt(ACCESS, attempt.attempt_id, outcome=outcome)
        # No implicit closure occurs on repeated prepare or exhausted reservation.
        assert maintenance.prepare(ACCESS, "stream", "pipeline", max_attempts=100).task_id == task.task_id
        with pytest.raises(MemoryConflict, match="attempts_exhausted"):
            reserve(maintenance, task, key="new")
        assert maintenance.progress(ACCESS, "stream", "pipeline").processed_position == 0
        accounting = maintenance.budget_status("budget")
        abandoned = maintenance.abandon_task(ACCESS, task.task_id, expected_attempt_id=attempt.attempt_id)
        assert abandoned.state == "abandoned" and abandoned.attempts == 1
        assert maintenance.progress(ACCESS, "stream", "pipeline").processed_position == 1
        assert maintenance.budget_status("budget") == accounting
        assert maintenance.abandon_task(ACCESS, task.task_id, expected_attempt_id=attempt.attempt_id) == abandoned
        assert maintenance.list_abandoned_tasks(ACCESS, "stream", "pipeline") == (abandoned,)
        assert not store._db.execute("SELECT 1 FROM candidates").fetchone()
        assert not store._db.execute("SELECT 1 FROM candidate_submissions").fetchone()
        assert not maintenance.task_current(ACCESS, task.task_id)
        # Exact source state at a later notification must not regain attempts.
        maintenance.append_changes(ACCESS, "stream", [event(2)])
        replay = maintenance.prepare(ACCESS, "stream", "pipeline", max_attempts=100)
        assert replay.state == "done" and not replay.inputs and replay.attempts == 0
        maintenance.append_changes(ACCESS, "stream", [event(3, "independent")])
        next_task = maintenance.prepare(ACCESS, "stream", "pipeline")
        assert [item.source.record_key for item in next_task.inputs] == ["independent"]
        next_attempt = reserve(maintenance, next_task)
        maintenance.complete_no_candidates(ACCESS, next_attempt.attempt_id, actual=Usage())
        before = maintenance.progress(ACCESS, "stream", "pipeline")
        actual = Usage(7, 6, 5)
        settled = maintenance.settle_usage(ACCESS, attempt.attempt_id, actual)
        assert settled.task.state == "abandoned" and settled.attempt.actual == actual
        assert settled.attempt.outcome == ("unknown" if outcome == "recovered-unknown" else outcome)
        late_empty = maintenance.complete_no_candidates(ACCESS, attempt.attempt_id, actual=actual)
        assert not late_empty.committed and late_empty.task.state == "abandoned"
        late_body = Candidates(store).commit(ACCESS, attempt.attempt_id,
            [CandidateDraft("late", "late synthetic claim", "fact", (EvidenceQuote(source, "canonical"),))],
            canonical_texts={source: "synthetic canonical text"}, now_ms=105, actual=actual)
        assert not late_body.candidates
        assert maintenance.task(ACCESS, task.task_id).state == "abandoned"
        assert maintenance.progress(ACCESS, "stream", "pipeline") == before
        assert maintenance.budget_status("budget").usage == actual
        assert not store._db.execute("SELECT 1 FROM candidates").fetchone()
        store.close()
        store = MemoryStore(path)
        maintenance = Maintenance(store)
        assert maintenance.abandon_task(ACCESS, task.task_id, expected_attempt_id=attempt.attempt_id).state == "abandoned"
        assert maintenance.progress(ACCESS, "stream", "pipeline") == before
        # Genuine new content is new eligible work; old gap history survives
        # all later invalidation and closure replay.
        maintenance.append_changes(ACCESS, "stream", [event(4, revision=2)])
        genuine = maintenance.prepare(ACCESS, "stream", "pipeline")
        assert genuine.inputs[0].source.revision == 2
        assert maintenance.task(ACCESS, task.task_id).state == "abandoned"
        assert maintenance.abandon_task(ACCESS, task.task_id, expected_attempt_id=attempt.attempt_id).state == "abandoned"
    finally:
        store.close()


def test_rejects_inflight_pending_done_stale_wrong_attempt_and_owner(tmp_path):
    store, maintenance = setup(tmp_path / "memory.sqlite")
    try:
        maintenance.append_changes(ACCESS, "stream", [event()])
        pending = maintenance.prepare(ACCESS, "stream", "pipeline", max_attempts=2)
        with pytest.raises(MemoryConflict):
            maintenance.abandon_task(ACCESS, pending.task_id, expected_attempt_id="unattempted")
        attempt = reserve(maintenance, pending)
        with pytest.raises(MemoryConflict, match="not_abandonable"):
            maintenance.abandon_task(ACCESS, pending.task_id, expected_attempt_id=attempt.attempt_id)
        maintenance.finish_attempt(ACCESS, attempt.attempt_id, outcome="failed")
        for access in (replace(ACCESS, user_id="foreign"), replace(ACCESS, character_id="foreign")):
            with pytest.raises(MemoryValidationError, match="unauthorized_scope"):
                maintenance.abandon_task(access, pending.task_id, expected_attempt_id=attempt.attempt_id)
        with pytest.raises(MemoryConflict, match="attempt_conflict"):
            maintenance.abandon_task(ACCESS, pending.task_id, expected_attempt_id="wrong")
        second = reserve(maintenance, pending, key="second")
        maintenance.finish_attempt(ACCESS, second.attempt_id, outcome="truncated")
        with pytest.raises(MemoryConflict, match="attempt_conflict"):
            maintenance.abandon_task(ACCESS, pending.task_id, expected_attempt_id=attempt.attempt_id)
        maintenance.append_changes(ACCESS, "stream", [event(2, revision=2)])
        current = maintenance.prepare(ACCESS, "stream", "pipeline")
        assert maintenance.task(ACCESS, pending.task_id).state == "stale"
        with pytest.raises(MemoryConflict, match="not_abandonable"):
            maintenance.abandon_task(ACCESS, pending.task_id, expected_attempt_id=second.attempt_id)
        last = reserve(maintenance, current)
        maintenance.complete_no_candidates(ACCESS, last.attempt_id)
        with pytest.raises(MemoryConflict, match="not_abandonable"):
            maintenance.abandon_task(ACCESS, current.task_id, expected_attempt_id=last.attempt_id)
        assert not maintenance.list_abandoned_tasks(ACCESS, "stream", "pipeline")
    finally:
        store.close()


def test_closure_transaction_rolls_back_cursor_watermark_and_terminal_state(tmp_path):
    store, maintenance = setup(tmp_path / "memory.sqlite")
    try:
        maintenance.append_changes(ACCESS, "stream", [event()])
        task = maintenance.prepare(ACCESS, "stream", "pipeline")
        attempt = reserve(maintenance, task)
        maintenance.finish_attempt(ACCESS, attempt.attempt_id, outcome="failed")
        store._db.execute("CREATE TRIGGER fail_watermark BEFORE INSERT ON formation_processed_sources BEGIN SELECT RAISE(ABORT,'synthetic'); END")
        with pytest.raises(sqlite3.DatabaseError):
            maintenance.abandon_task(ACCESS, task.task_id, expected_attempt_id=attempt.attempt_id)
        assert maintenance.task(ACCESS, task.task_id).state == "failed"
        assert maintenance.progress(ACCESS, "stream", "pipeline").processed_position == 0
        assert not store._db.execute("SELECT 1 FROM formation_processed_sources").fetchone()
        assert maintenance.budget_status("budget").calls == 1
        store._db.execute("DROP TRIGGER fail_watermark")
        # The unresolved cursor is required independently of source validity.
        store._db.execute("INSERT INTO formation_cursors VALUES('stream','pipeline',1)")
        with pytest.raises(MemoryConflict, match="stale_cursor"):
            maintenance.abandon_task(ACCESS, task.task_id, expected_attempt_id=attempt.attempt_id)
        assert maintenance.task(ACCESS, task.task_id).state == "failed"
    finally:
        store.close()


def test_cold_quota_and_unknown_reservation_survive_abandonment(tmp_path):
    store, maintenance = setup(tmp_path / "memory.sqlite")
    try:
        maintenance.append_changes(ACCESS, "stream", [event()])
        task = maintenance.prepare(ACCESS, "stream", "cold", work_class="cold")
        attempt = reserve(maintenance, task)
        maintenance.validate_dispatch(ACCESS, attempt.attempt_id, now_ms=101)
        maintenance.finish_attempt(ACCESS, attempt.attempt_id, outcome="unknown")
        cold = maintenance.cold_status(102)
        budget = maintenance.budget_status("budget")
        maintenance.abandon_task(ACCESS, task.task_id, expected_attempt_id=attempt.attempt_id)
        assert maintenance.cold_status(102) == cold
        assert maintenance.budget_status("budget") == budget
        maintenance.append_changes(ACCESS, "stream", [event(2, "next")])
        next_task = maintenance.prepare(ACCESS, "stream", "cold", work_class="cold")
        with pytest.raises(MemoryConflict, match="cold_quota_exhausted"):
            reserve(maintenance, next_task, now=103)
        assert maintenance.cold_status(103).used == 1
        maintenance.settle_usage(ACCESS, attempt.attempt_id, Usage(9, 8, 7))
        assert maintenance.cold_status(103).used == 1
        assert maintenance.task(ACCESS, task.task_id).state == "abandoned"
    finally:
        store.close()


def test_old_abandoned_ranges_paginate_beyond_recent_100_and_reopen(tmp_path):
    path = tmp_path / "memory.sqlite"
    store, maintenance = setup(path)
    expected = []
    try:
        for pos in range(1, 126):
            maintenance.append_changes(ACCESS, "stream", [event(pos, str(pos))])
            task = maintenance.prepare(ACCESS, "stream", "pipeline")
            attempt = reserve(maintenance, task)
            maintenance.finish_attempt(ACCESS, attempt.attempt_id, outcome="failed")
            expected.append(maintenance.abandon_task(ACCESS, task.task_id, expected_attempt_id=attempt.attempt_id))
        recent = maintenance.list_tasks(ACCESS, "stream", "pipeline")
        assert len(recent) == 100 and expected[0] not in recent
        first = maintenance.list_abandoned_tasks(ACCESS, "stream", "pipeline", limit=17)
        assert first == tuple(expected[:17])
        cursor, found = first[-1].task_id, list(first)
        # Physical cleanup may change rowids; interval/ID cursors stay valid.
        store.cleanup()
        store.close()
        store = MemoryStore(path)
        maintenance = Maintenance(store)
        while True:
            page = maintenance.list_abandoned_tasks(ACCESS, "stream", "pipeline", after_task_id=cursor, limit=17)
            if not page:
                break
            found.extend(page)
            cursor = page[-1].task_id
        assert found == expected
        assert [(task.cursor_before, task.cursor_after) for task in found] == [(n, n+1) for n in range(125)]
        for limit in (0, 1001, True):
            with pytest.raises(MemoryValidationError):
                maintenance.list_abandoned_tasks(ACCESS, "stream", "pipeline", limit=limit)
        maintenance.register_stream(ACCESS, "other", SCOPE)
        for stream, pipeline in (("other", "pipeline"), ("stream", "other-pipeline")):
            with pytest.raises(MemoryConflict, match="cursor_conflict"):
                maintenance.list_abandoned_tasks(ACCESS, stream, pipeline, after_task_id=expected[0].task_id)
        maintenance.append_changes(ACCESS, "stream", [event(126, "pending")])
        pending = maintenance.prepare(ACCESS, "stream", "pipeline")
        with pytest.raises(MemoryConflict, match="cursor_conflict"):
            maintenance.list_abandoned_tasks(ACCESS, "stream", "pipeline", after_task_id=pending.task_id)
        with pytest.raises(MemoryValidationError):
            maintenance.list_abandoned_tasks(replace(ACCESS, user_id="foreign"), "stream", "pipeline", after_task_id=cursor)
    finally:
        store.close()


def test_resume_reports_gap_and_can_index_permitted_raw_without_generation(tmp_path):
    from test_executor import Embedder
    store, maintenance = setup(tmp_path / "memory.sqlite")
    try:
        maintenance.append_changes(ACCESS, "stream", [event()])
        task = maintenance.prepare(ACCESS, "stream", "pipeline")
        attempt = reserve(maintenance, task)
        maintenance.finish_attempt(ACCESS, attempt.attempt_id, outcome="failed")
        maintenance.abandon_task(ACCESS, task.task_id, expected_attempt_id=attempt.attempt_id)
        item = maintenance.lookup_input(ACCESS, "stream", event().source)
        raw = Retrieval(store).materialize_source(ACCESS, item, "synthetic canonical text")
        embedder = Embedder()
        store.configure_embedder(embedder)
        class NoGeneration:
            def __getattribute__(self, key):
                raise AssertionError("must not read/prepare/generate: " + key)
        executor = FormationExecutor(store, NoGeneration(), NoGeneration(), authorized=lambda: True, ready=lambda: True, clock=lambda: 110)
        report = executor.resume(ACCESS, task.task_id)
        assert (report.stage, report.code, report.generated) == ("abandoned", "formation_coverage_gap", False)
        assert not report.candidates and not report.published and report.raw == (raw,)
        assert embedder.passages == ["synthetic canonical text"]
        assert maintenance.task(ACCESS, task.task_id).state == "abandoned"
    finally:
        store.close()


def schema12_database(path, seed_path):
    """Frozen unmodified canonical schema12 SQL, baseline 2026-11-15.

    Rows are synthetic, created with public APIs and copied into the historical
    schema. Neither real data nor a downgraded schema13 database is migrated.
    """
    frozen = (Path(__file__).parent / "fixtures/schema-12.sql").read_bytes()
    assert hashlib.sha256(frozen).hexdigest() == "16e92ee24356c7c58587661c86197f4edc86a0ff8235a78514b92e90aca026f7"
    store, maintenance = setup(seed_path)
    try:
        source = event().source
        maintenance.append_changes(ACCESS, "stream", [event()])
        task = maintenance.prepare(ACCESS, "stream", "pipeline")
        attempt = reserve(maintenance, task)
        candidate = Candidates(store).commit(ACCESS, attempt.attempt_id,
            [CandidateDraft("one", "synthetic pending candidate", "fact", (EvidenceQuote(source, "canonical"),))],
            canonical_texts={source: "synthetic canonical text"}, now_ms=101, actual=Usage(1, 1, 1)).candidates[0]
        raw = maintenance.lookup_input(ACCESS, "stream", source)
        Retrieval(store).materialize_source(ACCESS, raw, "synthetic canonical text")
        output = SourceSpan("synthetic-output", "schema12-answer", 1)
        store.register_output_use(ACCESS, OutputReadSet(sources=(raw,)), source=output, now_ms=102)
        maintenance.append_changes(ACCESS, "stream", [event(2, "failed")])
        failed = maintenance.prepare(ACCESS, "stream", "pipeline")
        failed_attempt = reserve(maintenance, failed, now=103)
        maintenance.finish_attempt(ACCESS, failed_attempt.attempt_id, outcome="failed", actual=Usage(2, 1, 1))
        with sqlite3.connect(path) as db:
            db.executescript(frozen.decode("utf-8"))
            tables = [row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")
                      if not row[0].startswith(("sqlite_", "memory_fts", "retrieval_fts"))]
            for table in tables:
                rows = historical_rows(store._db, db, table)
                if table == "store_state":
                    rows = [(1, 12, *rows[0][2:])]
                db.execute("DELETE FROM " + table)
                if rows:
                    db.executemany("INSERT INTO " + table + " VALUES(" + ",".join("?" for _ in rows[0]) + ")", rows)
            assert not db.execute("PRAGMA foreign_key_check").fetchall()
            before = {table: db.execute("SELECT * FROM " + table).fetchall() for table in tables}
        return before, candidate, output, failed, failed_attempt
    finally:
        store.close()


@pytest.mark.parametrize("fault", [None, "ddl", "copy", "foreign-key"])
def test_genuine_schema12_migration_link_preservation_and_atomic_rollback(tmp_path, monkeypatch, fault):
    from eidema import store as module
    path = tmp_path / "schema12.sqlite"
    before, candidate, output, failed, attempt = schema12_database(path, tmp_path / "seed.sqlite")
    real_files, real_connect = module.files, module.sqlite3.connect
    connections = []
    # Keep failed-init connection observable through close() so we can prove
    # temporary FK/legacy settings are restored before the owner closes it.
    class ObservedConnection(sqlite3.Connection):
        restored = None
        def close(self):
            self.restored = (self.execute("PRAGMA foreign_keys").fetchone()[0], self.execute("PRAGMA legacy_alter_table").fetchone()[0])
            super().close()
    def connect(*args, **kwargs):
        kwargs["factory"] = ObservedConnection
        connection = real_connect(*args, **kwargs)
        connections.append(connection)
        return connection
    if fault:
        class Broken:
            def joinpath(self, name): return self
            def read_text(self, **kwargs):
                schema = real_files("eidema").joinpath("schema.sql").read_text(**kwargs)
                return schema + {
                    "ddl": "\nINVALID SYNTHETIC SQL;",
                    "copy": "\nCREATE TRIGGER fail_task_copy BEFORE INSERT ON formation_tasks BEGIN SELECT RAISE(ABORT,'synthetic'); END;",
                    "foreign-key": "\nINSERT INTO formation_inputs VALUES('missing-task',0,'synthetic','missing',1,1,'policy',NULL,'incremental');",
                }[fault]
        monkeypatch.setattr(module, "files", lambda _: Broken())
        monkeypatch.setattr(module.sqlite3, "connect", connect)
        with pytest.raises((sqlite3.DatabaseError, MemoryValidationError)):
            MemoryStore(path)
        assert connections[-1].restored == (1, 0)
        monkeypatch.setattr(module.sqlite3, "connect", real_connect)
        with sqlite3.connect(path) as db:
            assert db.execute("SELECT schema_version FROM store_state").fetchone()[0] == 12
            assert "'abandoned'" not in db.execute("SELECT sql FROM sqlite_master WHERE name='formation_tasks'").fetchone()[0]
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='formation_tasks_previous'").fetchone()
            assert not db.execute("PRAGMA foreign_key_check").fetchall()
            for table, rows in before.items():
                assert db.execute("SELECT * FROM " + table).fetchall() == rows
        monkeypatch.setattr(module, "files", real_files)
    for repeat in range(2):
        with MemoryStore(path) as store:
            assert store._db.execute("SELECT schema_version FROM store_state").fetchone()[0] == 20
            assert store._db.execute("PRAGMA foreign_keys").fetchone()[0] == 1
            assert not store._db.execute("PRAGMA foreign_key_check").fetchall()
            if repeat == 0:
                for table, rows in before.items():
                    expected = [(1, 19, *rows[0][2:])] if table == "store_state" else rows
                    assert [tuple(row) for row in store._db.execute("SELECT * FROM " + table)] == schema19_rows(table, expected)
            assert Candidates(store).detail(ACCESS, candidate.candidate_id).text == "synthetic pending candidate"
            assert store.capture_read_set(ACCESS, outputs=[output], now_ms=104).outputs == (output,)
            m = Maintenance(store)
            assert m.abandon_task(ACCESS, failed.task_id, expected_attempt_id=attempt.attempt_id).state == "abandoned"
