"""Synthetic durable Host boundary, including actual process interruption."""
from dataclasses import replace
import os
from pathlib import Path
import sqlite3
import subprocess
import sys

import pytest

from eidema import (MemoryStore, Maintenance, SourceOutbox, SourceChange, SourceSpan,
    MemoryScope, MemoryConflict, MemoryNotFound, MemoryValidationError, Usage, BudgetWindow,
    Candidates, CandidateDraft, EvidenceQuote, Retrieval, RecallReference, OutputReadSet)
from synthetic_host import SyntheticHost, ACCESS, SCOPE


def event(position=1, key="one", revision=1, **kwargs):
    return replace(SourceChange(position, SourceSpan("synthetic-outbox", key, revision),
                                "upsert", True, "policy-1", 20, True, 3), **kwargs)


def configure(maintenance):
    maintenance.configure_budget(BudgetWindow("budget", 0, 1000, 100, Usage(10000, 10000, 10000)))


def reservation(maintenance, task):
    return maintenance.reserve_attempt(ACCESS, task.task_id, reservation_key="one", window_id="budget", reserved=Usage(3, 2, 1), now_ms=1).attempt


@pytest.fixture
def h(tmp_path):
    host = SyntheticHost(tmp_path / "host.sqlite")
    with MemoryStore(tmp_path / "memory.sqlite") as store:
        maintenance = Maintenance(store)
        configure(maintenance)
        yield host, store, maintenance
    host.close()


def test_constructor_no_sql_and_mutation_requires_outer_transaction(tmp_path):
    class Untouched:
        def __getattribute__(self, key):
            raise AssertionError(key)
    SourceOutbox(Untouched())
    db = sqlite3.connect(tmp_path / "host.sqlite", isolation_level=None)
    db.row_factory = lambda cursor, row: {str(i): value for i, value in enumerate(row)}
    row_factory = db.row_factory
    before = tuple(db.execute("PRAGMA foreign_keys").fetchone().values())
    outbox = SourceOutbox(db)
    with pytest.raises(MemoryConflict, match="caller_transaction"):
        outbox.initialize("stream", SCOPE)
    assert not db.execute("SELECT name FROM sqlite_master").fetchall()
    db.execute("BEGIN")
    outbox.initialize("stream", SCOPE)
    outbox.append("stream", [event()])
    assert db.in_transaction and db.row_factory is row_factory
    assert tuple(db.execute("PRAGMA foreign_keys").fetchone().values()) == before
    db.rollback()
    assert not db.execute("SELECT name FROM sqlite_master").fetchall()
    db.close()


def test_exact_replay_order_bounds_scope_and_savepoint_atomicity(h):
    host, store, maintenance = h
    host.commit(event())
    host.db.execute("BEGIN")
    host.db.execute("CREATE TABLE outer_sentinel (value TEXT)")
    host.db.execute("INSERT INTO outer_sentinel VALUES('outer survives')")
    assert host.outbox.append("stream", [event()]) == 1
    for changes, message in [
        ([event(2, "two"), event(3, "three"), event(4, revision=0)], "source_revision"),
        ([event(2, "two"), event(4, "four")], "gap_or_order"),
        ([event(3, "three")], "gap_or_order"),
        ([event(policy_revision="conflict"), event(2, "two")], "position_conflict"),
    ]:
        with pytest.raises((MemoryConflict, MemoryValidationError), match=message):
            host.outbox.append("stream", changes)
        assert host.db.in_transaction
        assert host.db.execute("SELECT count(*) FROM eidema_source_outbox_changes").fetchone()[0] == 1
    host.db.execute("CREATE TRIGGER fail_third BEFORE INSERT ON eidema_source_outbox_changes WHEN new.position=3 BEGIN SELECT RAISE(ABORT,'synthetic'); END")
    with pytest.raises(sqlite3.DatabaseError):
        host.outbox.append("stream", [event(2, "two"), event(3, "three")])
    assert host.db.execute("SELECT count(*) FROM eidema_source_outbox_changes").fetchone()[0] == 1
    with pytest.raises(MemoryConflict, match="scope_conflict"):
        host.outbox.initialize("stream", MemoryScope("character", "foreign", "character-a"))
    with pytest.raises(MemoryValidationError, match="source_scope"):
        host.outbox.initialize("bad", replace(SCOPE, project_id="bad"))
    with pytest.raises(MemoryConflict, match="uncommitted_source_transaction"):
        host.deliver(maintenance)
    host.db.commit()
    assert host.db.execute("SELECT value FROM outer_sentinel").fetchone()[0] == "outer survives"
    assert host.deliver(maintenance).caught_up
    columns = [row[1] for row in host.db.execute("PRAGMA table_info(eidema_source_outbox_changes)")]
    assert not any("text" in name or "body" in name or "hash" in name or "ack" in name for name in columns)


def test_bounded_delivery_lost_return_public_receiver_ack_and_receiver_ahead(h, monkeypatch):
    host, store, maintenance = h
    host.commit(*(event(p, str(p)) for p in range(1, 206)))
    for limit in (0, 1001, True, 1.5):
        with pytest.raises(MemoryValidationError, match="delivery_limit"):
            host.deliver(maintenance, limit=limit)
    first = host.deliver(maintenance)
    assert (first.committed_position, first.receiver.received_position, first.delivered, first.caught_up) == (205, 100, 100, False)
    real_append = maintenance.append_changes
    def lost_return(*args):
        real_append(*args)
        if args[-1][-1].position > first.receiver.received_position:
            raise RuntimeError("synthetic lost receiver receipt")
    monkeypatch.setattr(maintenance, "append_changes", lost_return)
    with pytest.raises(RuntimeError, match="lost receiver receipt"):
        host.deliver(maintenance)
    monkeypatch.setattr(maintenance, "append_changes", real_append)
    last = host.deliver(maintenance)
    assert (last.receiver.received_position, last.delivered, last.caught_up) == (205, 5, True)
    assert host.deliver(maintenance).delivered == 0
    assert store._db.execute("SELECT count(*) FROM source_changes").fetchone()[0] == 205
    task = maintenance.prepare(ACCESS, "stream", "pipeline", max_events=1000, max_sources=1000)
    assert len(task.inputs) == 205 and all(item.state_version == int(item.source.record_key) for item in task.inputs)
    real_append(ACCESS, "stream", [event(206, "receiver-only")])
    before = maintenance.progress(ACCESS, "stream", "pipeline")
    with pytest.raises(MemoryConflict, match="receiver_ahead"):
        host.deliver(maintenance)
    assert maintenance.progress(ACCESS, "stream", "pipeline") == before


@pytest.mark.parametrize("tail", [False, True])
def test_acknowledged_boundary_conflict_rejects_wrong_journal(h, tail):
    host, store, maintenance = h
    host.commit(event())
    if tail:
        host.commit(event(2, "tail"))
    maintenance.register_stream(ACCESS, "stream", SCOPE)
    maintenance.append_changes(ACCESS, "stream", [event(key="different")])
    before = maintenance.progress(ACCESS, "stream", "pipeline")
    with pytest.raises(MemoryConflict, match="feed_position_conflict"):
        host.deliver(maintenance)
    assert maintenance.progress(ACCESS, "stream", "pipeline") == before
    assert not store._db.execute("SELECT 1 FROM source_states WHERE record_key IN ('one','tail')").fetchone()


def test_foreign_receiver_scope_and_receiver_batch_conflict_roll_back(h):
    host, store, maintenance = h
    host.commit(event(), event(2, "two"))
    maintenance.register_stream(ACCESS, "stream", replace(SCOPE, kind="shared", character_id=None))
    with pytest.raises(MemoryConflict, match="scope_conflict"):
        host.deliver(maintenance)
    assert maintenance.progress(ACCESS, "stream", "pipeline").received_position == 0
    # The source identity is already owned by another receiver stream. A second
    # delivered event must not leave the earlier valid event half-ingested.
    maintenance.register_stream(ACCESS, "other", SCOPE)
    maintenance.append_changes(ACCESS, "other", [event(key="two")])
    host.db.execute("BEGIN")
    host.outbox.initialize("matching", SCOPE)
    host.outbox.append("matching", [event(), event(2, "two")])
    host.db.commit()
    with pytest.raises(MemoryConflict, match="source_stream_conflict"):
        host.outbox.deliver(ACCESS, maintenance, "matching", "pipeline")
    assert maintenance.progress(ACCESS, "matching", "pipeline").received_position == 0
    assert not store._db.execute("SELECT 1 FROM source_states WHERE record_key='one'").fetchone()


@pytest.mark.parametrize("phase", ["before_host_commit", "after_host_commit", "after_receiver_ingest"])
def test_real_process_crash_boundaries_and_restart(tmp_path, phase):
    host_path, memory_path = tmp_path / "host.sqlite", tmp_path / "memory.sqlite"
    SyntheticHost(host_path).close()
    # Exit bypasses Python context managers and SQLite connection cleanup.
    script = r'''
import os, sys
from synthetic_host import SyntheticHost, ACCESS
from test_source_outbox import event
from eidema import MemoryStore, Maintenance
host = SyntheticHost(sys.argv[1])
host.db.execute("BEGIN")
host.write(event())
if sys.argv[3] == "before_host_commit": os._exit(71)
host.db.commit()
if sys.argv[3] == "after_host_commit": os._exit(72)
store = MemoryStore(sys.argv[2])
maintenance = Maintenance(store)
real_append = maintenance.append_changes
def crash_after_ingest(*args):
    real_append(*args)
    os._exit(73)
maintenance.append_changes = crash_after_ingest
host.deliver(maintenance)
'''
    env = os.environ.copy()
    root = Path(__file__).resolve().parents[1]
    env.update(PYTHONPATH=os.pathsep.join((str(root / "src"), str(root / "tests"))),
               PYTHONDONTWRITEBYTECODE="1", PYTEST_DISABLE_PLUGIN_AUTOLOAD="1", PYTHONUTF8="1")
    child = subprocess.run([sys.executable, "-c", script, str(host_path), str(memory_path), phase], env=env, capture_output=True, text=True, timeout=30)
    assert child.returncode == {"before_host_commit": 71, "after_host_commit": 72, "after_receiver_ingest": 73}[phase], child.stderr
    host = SyntheticHost(host_path)
    try:
        with MemoryStore(memory_path) as store:
            maintenance = Maintenance(store)
            receipt = host.deliver(maintenance)
            count = 0 if phase == "before_host_commit" else 1
            assert host.db.execute("SELECT count(*) FROM synthetic_records").fetchone()[0] == count
            assert receipt.caught_up and receipt.receiver.received_position == count
            assert receipt.delivered == (1 if phase == "after_host_commit" else 0)
            assert host.deliver(maintenance).delivered == 0
            assert store._db.execute("SELECT count(*) FROM source_changes").fetchone()[0] == count
            assert store._db.execute("SELECT count(*) FROM source_states").fetchone()[0] == count
            if count:
                task = maintenance.prepare(ACCESS, "stream", "pipeline")
                assert len(task.inputs) == 1 and task.inputs[0].state_version == 1
                assert maintenance.prepare(ACCESS, "stream", "pipeline").task_id == task.task_id
    finally:
        host.close()


@pytest.mark.parametrize("update", ["revision", "policy", "withdraw"])
def test_committed_authority_transitions_gate_projection_and_inflight_results_after_restart(tmp_path, update):
    host = SyntheticHost(tmp_path / "host.sqlite")
    try:
        with MemoryStore(tmp_path / "memory.sqlite") as store:
            maintenance = Maintenance(store)
            configure(maintenance)
            original = event()
            unrelated = event(2, "unrelated")
            host.commit(original, unrelated)
            host.project(store, original.source)
            item = maintenance.lookup_input(ACCESS, "stream", original.source)
            output = SourceSpan("synthetic-output", "answer", 1)
            store.register_output_use(ACCESS, OutputReadSet(sources=(item,)), source=output, now_ms=2)
            explicit = store.remember(ACCESS, SCOPE, operation_id="save", item_id="one", text="independent explicit", source=original.source, now_ms=1)
            task = maintenance.prepare(ACCESS, "stream", "pipeline")
            attempt = reservation(maintenance, task)
            changes = {
                "revision": [event(3, revision=2)],
                "policy": [event(3, formation_allowed=False, lookup_allowed=False, derived_use_mask=0, policy_revision="revoked"),
                           event(4, policy_revision="regranted")],
                "withdraw": [event(3, action="withdraw", formation_allowed=False, lookup_allowed=False, derived_use_mask=0)],
            }[update]
            host.commit(*changes)
            host.close()
            host = SyntheticHost(tmp_path / "host.sqlite")
            if update == "policy":
                with pytest.raises(MemoryConflict, match="source_delivery_pending"):
                    host.project(store, original.source, limit=1)
                with pytest.raises(MemoryNotFound):
                    maintenance.lookup_input(ACCESS, "stream", original.source)
            elif update == "withdraw":
                with pytest.raises(MemoryNotFound):
                    host.project(store, original.source)
            receipt = host.deliver(maintenance)
            assert receipt.caught_up
            result = Candidates(store).commit(ACCESS, attempt.attempt_id,
                [CandidateDraft("old", "old synthetic claim", "fact", (EvidenceQuote(original.source, "canonical"),))],
                canonical_texts={original.source: "synthetic canonical text"}, now_ms=3, actual=Usage(1, 1, 1))
            assert not result.candidates and maintenance.progress(ACCESS, "stream", "pipeline").processed_position == 0
            with pytest.raises((MemoryConflict, MemoryNotFound, MemoryValidationError)):
                store.capture_read_set(ACCESS, outputs=[output], now_ms=3)
            assert store.detail(ACCESS, explicit.memory_id).memory.text == "independent explicit"
            assert host.project(store, unrelated.source)
            next_source = changes[-1].source
            if update != "withdraw":
                assert maintenance.formation_input(ACCESS, next_source).source == next_source
        with MemoryStore(tmp_path / "memory.sqlite") as store:
            maintenance = Maintenance(store)
            assert host.deliver(maintenance).delivered == 0
            with pytest.raises((MemoryConflict, MemoryNotFound, MemoryValidationError)):
                store.capture_read_set(ACCESS, outputs=[output], now_ms=4)
    finally:
        host.close()


def test_forget_survives_old_feed_replay_new_notification_and_restart(h, tmp_path):
    host, store, maintenance = h
    original, unrelated = event(), event(2, "unrelated")
    host.commit(original, unrelated)
    host.deliver(maintenance)
    saved = store.remember(ACCESS, SCOPE, operation_id="save", item_id="forget", text="synthetic forgotten", source=original.source, now_ms=1)
    store.forget(ACCESS, saved.memory_id, 1, operation_id="forget", item_id="one", now_ms=2)
    # Outbox replay is exact; independently replay receiver metadata as a Host
    # retry would. Neither acknowledgement nor current-state replay clears M1.
    host.commit(original)
    maintenance.append_changes(ACCESS, "stream", [original, unrelated])
    host.commit(event(3))
    host.deliver(maintenance)
    with pytest.raises(MemoryNotFound):
        maintenance.lookup_input(ACCESS, "stream", original.source)
    assert host.project(store, unrelated.source)
    store.close()
    with MemoryStore(tmp_path / "memory.sqlite") as reopened:
        m = Maintenance(reopened)
        assert host.deliver(m).caught_up
        with pytest.raises(MemoryNotFound):
            m.formation_input(ACCESS, original.source)
        assert host.project(reopened, unrelated.source)
