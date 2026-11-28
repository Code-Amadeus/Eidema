from schema19_test_support import historical_rows, schema19_rows, reconstruct_historical
"""Synthetic committed-source contracts; no model, network or real Host data."""
from dataclasses import asdict, replace
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import threading

import pytest
import eidema
from eidema import (
    AccessScope, MemoryScope, MemoryStore, MemoryConflict, MemoryValidationError,
    Maintenance, SourceChange, SourceSpan, Usage, BudgetWindow,
)


ACCESS = AccessScope("synthetic-user", "character-a", "project-a")
SCOPE = MemoryScope("character", ACCESS.user_id, ACCESS.character_id)


def change(position=1, key="one", revision=1, *, action="upsert", allowed=True, policy="policy-1", recorded=None):
    return SourceChange(position, SourceSpan("synthetic-host", key, revision), action, allowed, policy, recorded)


@pytest.fixture
def setup(tmp_path):
    with MemoryStore(tmp_path / "memory.sqlite") as store:
        maintenance = Maintenance(store)
        maintenance.register_stream(ACCESS, "stream", SCOPE)
        yield store, maintenance


def ready(maintenance, *, stream="stream", access=ACCESS, max_attempts=1):
    maintenance.append_changes(access, stream, [change()])
    return maintenance.prepare(access, stream, "pipeline-1", max_attempts=max_attempts)


def budget(maintenance, *, calls=10, usage=Usage(1000, 1000, 1000), name="window", start=0, end=1000):
    return maintenance.configure_budget(BudgetWindow(name, start, end, calls, usage))


def reserve(maintenance, task, *, key="call", usage=Usage(10, 5, 2), now=100, window="window", access=ACCESS):
    return maintenance.reserve_attempt(access, task.task_id, reservation_key=key, window_id=window, reserved=usage, now_ms=now)


def position(maintenance, stream="stream", pipeline="pipeline-1", access=ACCESS):
    return maintenance.progress(access, stream, pipeline).processed_position


def save(store, *, source=None, item="one"):
    return store.remember(ACCESS, SCOPE, operation_id="save", item_id=item,
                          text="synthetic independently saved content", now_ms=1, source=source)


def test_feed_replay_backfill_and_atomic_conflicts(setup):
    store, maintenance = setup
    prefix = [change(recorded=1000), change(2, "two", recorded=1)]
    assert maintenance.append_changes(ACCESS, "stream", prefix) == 2
    assert maintenance.append_changes(ACCESS, "stream", prefix) == 2
    assert maintenance.append_changes(ACCESS, "stream", [*prefix, change(3, "three")]) == 3
    task = maintenance.prepare(ACCESS, "stream", "pipeline-1")
    assert [item.source.record_key for item in task.inputs] == ["one", "two", "three"]
    for changes, error in [
        ([replace(prefix[1], recorded_at_ms=2), change(3, "three"), change(4, "four")], "position_conflict"),
        ([change(4, "four"), change(5, "one", revision=0)], "source_revision"),
        ([change(4, "four"), change(6, "six")], "gap_or_order"),
        ([change(5, "five")], "gap_or_order"),
    ]:
        with pytest.raises((MemoryConflict, MemoryValidationError), match=error):
            maintenance.append_changes(ACCESS, "stream", changes)
        assert maintenance.progress(ACCESS, "stream", "pipeline-1").received_position == 3
        assert store._db.execute("SELECT count(*) FROM source_changes").fetchone()[0] == 3
    # A valid earlier mutation in the same batch is rolled back on SQL conflict.
    with pytest.raises(MemoryConflict, match="revision_rollback"):
        maintenance.append_changes(ACCESS, "stream", [change(4, "four"), change(5, "one", revision=1), change(6, "four", revision=1), change(7, "four", revision=2), change(8, "four", revision=1)])
    assert store._db.execute("SELECT count(*) FROM source_states").fetchone()[0] == 3


def test_scope_and_source_identity_are_permanently_bound(setup):
    _, maintenance = setup
    maintenance.register_stream(ACCESS, "stream", SCOPE)
    for access, scope in [
        (AccessScope("other-user", "character-a"), MemoryScope("character", "other-user", "character-a")),
        (replace(ACCESS, character_id="other-character"), replace(SCOPE, character_id="other-character")),
        (ACCESS, MemoryScope("project", ACCESS.user_id, ACCESS.character_id, ACCESS.project_id)),
    ]:
        with pytest.raises(MemoryConflict, match="scope_conflict"):
            maintenance.register_stream(access, "stream", scope)
        maintenance.register_stream(access, "other-" + scope.user_id + "-" + scope.kind + "-" + str(scope.character_id), scope)
    maintenance.append_changes(ACCESS, "stream", [change()])
    for access in (replace(ACCESS, user_id="other-user"), replace(ACCESS, character_id="other-character")):
        with pytest.raises(MemoryValidationError, match="unauthorized_scope"):
            maintenance.progress(access, "stream", "pipeline-1")
    maintenance.register_stream(ACCESS, "other-stream", SCOPE)
    with pytest.raises(MemoryConflict, match="source_stream_conflict"):
        maintenance.append_changes(ACCESS, "other-stream", [change()])
    assert maintenance.progress(ACCESS, "other-stream", "pipeline-1").received_position == 0


def test_tombstone_revision_and_repeated_current_notification(setup):
    _, maintenance = setup
    tombstone = change(action="withdraw", allowed=False)
    maintenance.append_changes(ACCESS, "stream", [tombstone])
    assert maintenance.prepare(ACCESS, "stream", "pipeline-1").state == "done"
    with pytest.raises(MemoryConflict, match="revision_withdrawn"):
        maintenance.append_changes(ACCESS, "stream", [change(2)])
    maintenance.append_changes(ACCESS, "stream", [change(2, revision=2)])
    task = maintenance.prepare(ACCESS, "stream", "pipeline-1")
    assert task.inputs[0].source.revision == 2
    budget(maintenance)
    reservation = reserve(maintenance, task)
    maintenance.complete_no_candidates(ACCESS, reservation.attempt.attempt_id)
    maintenance.append_changes(ACCESS, "stream", [change(3, revision=2)])
    duplicate = maintenance.prepare(ACCESS, "stream", "pipeline-1")
    assert duplicate.state == "done" and not duplicate.inputs
    assert position(maintenance) == 3
    with pytest.raises(MemoryConflict, match="revision_rollback"):
        maintenance.append_changes(ACCESS, "stream", [change(4)])


def test_batch_event_source_limits_and_future_revision_boundary(setup):
    _, maintenance = setup
    maintenance.append_changes(ACCESS, "stream", [change(), change(2, "one", 2), change(3, "two"), change(4, "three")])
    # The current v2 lies outside this first segment; v1 cannot borrow it.
    first = maintenance.prepare(ACCESS, "stream", "pipeline-1", max_events=1)
    assert first.state == "done" and first.cursor_after == 1 and not first.inputs
    second = maintenance.prepare(ACCESS, "stream", "pipeline-1", max_sources=1)
    assert second.cursor_before == 1 and second.cursor_after == 2
    assert [item.source for item in second.inputs] == [SourceSpan("synthetic-host", "one", 2)]
    assert maintenance.prepare(ACCESS, "stream", "pipeline-1", max_attempts=99).task_id == second.task_id
    assert second.max_attempts == 1
    with pytest.raises(MemoryConflict, match="stream_task_active"):
        maintenance.prepare(ACCESS, "stream", "pipeline-2")
    budget(maintenance)
    maintenance.complete_no_candidates(ACCESS, reserve(maintenance, second).attempt.attempt_id)
    third = maintenance.prepare(ACCESS, "stream", "pipeline-1", max_sources=1)
    assert third.cursor_before == 2 and third.cursor_after == 3
    assert third.inputs[0].source.record_key == "two"
    assert position(maintenance, pipeline="pipeline-2") == 0


def test_batch_coalesces_same_source_without_extra_input(setup):
    _, maintenance = setup
    maintenance.append_changes(ACCESS, "stream", [change(), change(2, revision=2), change(3, revision=2)])
    task = maintenance.prepare(ACCESS, "stream", "pipeline-1", max_sources=1)
    assert task.cursor_after == 3 and len(task.inputs) == 1
    assert task.inputs[0].source.revision == 2 and task.inputs[0].state_version == 2


def test_ineligible_segment_completes_locally_without_budget(setup):
    store, maintenance = setup
    maintenance.append_changes(ACCESS, "stream", [change(allowed=False), change(2, "two", action="withdraw", allowed=False)])
    task = maintenance.prepare(ACCESS, "stream", "pipeline-1")
    assert task.state == "done" and task.attempts == 0 and not task.inputs
    assert position(maintenance) == 2
    assert maintenance.prepare(ACCESS, "stream", "pipeline-1") is None
    assert store._db.execute("SELECT count(*) FROM formation_attempts").fetchone()[0] == 0


@pytest.mark.parametrize("update", ["revision", "withdraw", "revoke", "revoke-reauthorize"])
def test_relevant_changes_revoke_old_attempt_but_allow_new_planning(setup, update):
    _, maintenance = setup
    task = ready(maintenance)
    budget(maintenance)
    attempt = reserve(maintenance, task).attempt
    events = {
        "revision": [change(2, revision=2)],
        "withdraw": [change(2, action="withdraw", allowed=False)],
        "revoke": [change(2, allowed=False, policy="policy-2")],
        "revoke-reauthorize": [change(2, allowed=False, policy="policy-2"), change(3, policy="policy-3")],
    }[update]
    maintenance.append_changes(ACCESS, "stream", events)
    result = maintenance.complete_no_candidates(ACCESS, attempt.attempt_id, actual=Usage(3, 2, 1))
    assert not result.committed and result.attempt.outcome == "stale"
    assert result.budget.usage == Usage(3, 2, 1) and position(maintenance) == 0
    next_task = maintenance.prepare(ACCESS, "stream", "pipeline-1")
    assert next_task.task_id != task.task_id
    assert bool(next_task.inputs) == (update in ("revision", "revoke-reauthorize"))


def test_unrelated_new_source_preserves_fixed_readset(setup):
    _, maintenance = setup
    task = ready(maintenance)
    budget(maintenance)
    maintenance.append_changes(ACCESS, "stream", [change(2, "unrelated")])
    assert maintenance.prepare(ACCESS, "stream", "pipeline-1").task_id == task.task_id
    result = maintenance.complete_no_candidates(ACCESS, reserve(maintenance, task).attempt.attempt_id)
    assert result.committed and position(maintenance) == 1
    assert maintenance.prepare(ACCESS, "stream", "pipeline-1").inputs[0].source.record_key == "unrelated"


def test_record_time_correction_invalidates_old_attempt_and_persists_new_state(setup):
    _, maintenance = setup
    task = ready(maintenance)
    budget(maintenance)
    attempt = reserve(maintenance, task).attempt
    maintenance.append_changes(ACCESS, "stream", [change(2, recorded=25)])
    assert not maintenance.complete_no_candidates(ACCESS, attempt.attempt_id).committed
    replacement = maintenance.prepare(ACCESS, "stream", "pipeline-1")
    assert replacement.inputs[0].recorded_at_ms == 25
    assert replacement.inputs[0].state_version != task.inputs[0].state_version


def test_source_withdrawal_does_not_delete_independent_explicit_memory(setup):
    store, maintenance = setup
    saved = save(store, source=change().source)
    maintenance.append_changes(ACCESS, "stream", [change(), change(2, action="withdraw", allowed=False)])
    assert maintenance.prepare(ACCESS, "stream", "pipeline-1").state == "done"
    assert store.detail(ACCESS, saved.memory_id).memory.text == "synthetic independently saved content"


@pytest.mark.parametrize("mutation", ["forget", "correct"])
@pytest.mark.parametrize("phase", ["before-reserve", "before-complete"])
def test_m1_policy_rechecked_on_both_boundaries_and_other_source_survives(setup, mutation, phase):
    store, maintenance = setup
    # A fragment exclusion/retirement overlaps a whole-record task.
    saved = save(store, source=replace(change().source, start_cp=1, end_cp=3))
    task = ready(maintenance)
    budget(maintenance)
    attempt = reserve(maintenance, task).attempt if phase == "before-complete" else None
    if mutation == "forget":
        store.forget(ACCESS, saved.memory_id, 1, operation_id="forget", item_id="one", now_ms=2)
    else:
        store.correct(ACCESS, saved.memory_id, 1, operation_id="correct", item_id="one", text="synthetic correction", mode="error", now_ms=2)
    if attempt is None:
        with pytest.raises(MemoryConflict, match="not_reservable"):
            reserve(maintenance, task)
        assert maintenance.budget_status("window").calls == 0
    else:
        assert not maintenance.complete_no_candidates(ACCESS, attempt.attempt_id).committed
    assert position(maintenance) == 0
    maintenance.append_changes(ACCESS, "stream", [change(2, "unrelated")])
    replacement = maintenance.prepare(ACCESS, "stream", "pipeline-1")
    assert [item.source.record_key for item in replacement.inputs] == ["unrelated"]


@pytest.mark.parametrize("mutation,eligible", [("forget", False), ("correct", True)])
def test_higher_revision_keeps_distinct_exclusion_and_retirement_semantics(setup, mutation, eligible):
    store, maintenance = setup
    saved = save(store, source=change().source)
    if mutation == "forget":
        store.forget(ACCESS, saved.memory_id, 1, operation_id="forget", item_id="one", now_ms=2)
    else:
        store.correct(ACCESS, saved.memory_id, 1, operation_id="correct", item_id="one", text="synthetic correction", mode="change", now_ms=2)
    maintenance.append_changes(ACCESS, "stream", [change(revision=2)])
    task = maintenance.prepare(ACCESS, "stream", "pipeline-1")
    assert bool(task.inputs) == eligible


def test_empty_completion_and_unknown_usage_are_independent_and_replay_survives_changes(setup):
    _, maintenance = setup
    task = ready(maintenance)
    budget(maintenance)
    receipt = reserve(maintenance, task)
    replay = reserve(maintenance, task, now=0)
    assert replay.replayed and replay.attempt.attempt_id == receipt.attempt.attempt_id
    result = maintenance.complete_no_candidates(ACCESS, receipt.attempt.attempt_id)
    assert result.committed and not result.replayed and result.attempt.actual is None
    assert result.budget.usage == Usage(10, 5, 2) and position(maintenance) == 1
    maintenance.append_changes(ACCESS, "stream", [change(2, revision=2)])
    again = maintenance.complete_no_candidates(ACCESS, receipt.attempt.attempt_id)
    assert again.committed and again.replayed and position(maintenance) == 1
    accounted = maintenance.settle_usage(ACCESS, receipt.attempt.attempt_id, Usage(4, 2, 1))
    assert not accounted.committed and accounted.budget.usage == Usage(4, 2, 1)


def test_completion_and_empty_skip_are_atomic_on_database_fault(setup):
    store, maintenance = setup
    task = ready(maintenance)
    budget(maintenance)
    attempt = reserve(maintenance, task).attempt
    store._db.execute("CREATE TRIGGER reject_cursor BEFORE INSERT ON formation_cursors BEGIN SELECT RAISE(ABORT,'synthetic-fault'); END")
    with pytest.raises(sqlite3.IntegrityError, match="synthetic-fault"):
        maintenance.complete_no_candidates(ACCESS, attempt.attempt_id, actual=Usage(1, 1, 1))
    assert maintenance.attempt(ACCESS, attempt.attempt_id).outcome == "reserved"
    assert maintenance.attempt(ACCESS, attempt.attempt_id).actual is None
    assert maintenance.task(ACCESS, task.task_id).state == "reserved" and position(maintenance) == 0
    store._db.execute("DROP TRIGGER reject_cursor")
    assert maintenance.complete_no_candidates(ACCESS, attempt.attempt_id).committed
    maintenance.register_stream(ACCESS, "skip", SCOPE)
    maintenance.append_changes(ACCESS, "skip", [change(key="disabled", allowed=False)])
    store._db.execute("CREATE TRIGGER reject_skip BEFORE INSERT ON formation_cursors BEGIN SELECT RAISE(ABORT,'synthetic-fault'); END")
    with pytest.raises(sqlite3.IntegrityError):
        maintenance.prepare(ACCESS, "skip", "pipeline-1")
    assert position(maintenance, "skip") == 0
    assert store._db.execute("SELECT count(*) FROM formation_tasks WHERE stream_id='skip'").fetchone()[0] == 0


@pytest.mark.parametrize("outcome", ["failed", "truncated", "unknown"])
def test_failed_attempts_are_charged_and_prepare_cannot_refresh_quota(setup, outcome):
    _, maintenance = setup
    task = ready(maintenance)
    budget(maintenance)
    attempt = reserve(maintenance, task).attempt
    result = maintenance.finish_attempt(ACCESS, attempt.attempt_id, outcome=outcome)
    assert not result.committed and position(maintenance) == 0 and result.budget.calls == 1
    assert maintenance.finish_attempt(ACCESS, attempt.attempt_id, outcome=outcome).replayed
    for _ in range(3):
        repeated = maintenance.prepare(ACCESS, "stream", "pipeline-1", max_attempts=10)
        assert repeated.task_id == task.task_id and repeated.max_attempts == 1
        with pytest.raises(MemoryConflict, match="attempts_exhausted"):
            reserve(maintenance, repeated, key="new-key")
    assert not maintenance.complete_no_candidates(ACCESS, attempt.attempt_id, actual=Usage()).committed
    assert position(maintenance) == 0


def test_usage_alone_and_previous_attempt_cannot_complete_retry(setup):
    _, maintenance = setup
    task = ready(maintenance, max_attempts=2)
    budget(maintenance)
    first = reserve(maintenance, task).attempt
    maintenance.settle_usage(ACCESS, first.attempt_id, Usage(1, 1, 1))
    assert position(maintenance) == 0 and maintenance.task(ACCESS, task.task_id).state == "reserved"
    maintenance.finish_attempt(ACCESS, first.attempt_id, outcome="failed")
    second = reserve(maintenance, task, key="retry").attempt
    assert not maintenance.complete_no_candidates(ACCESS, first.attempt_id).committed
    assert maintenance.task(ACCESS, task.task_id).state == "reserved" and position(maintenance) == 0
    assert maintenance.complete_no_candidates(ACCESS, second.attempt_id).committed


@pytest.mark.parametrize("limit", ["calls", "input", "output", "cost"])
def test_each_shared_budget_limit_is_exact_and_atomic(setup, limit):
    _, maintenance = setup
    first_task = ready(maintenance)
    budget(maintenance, calls=1 if limit == "calls" else 10,
           usage=Usage(10 if limit == "input" else 100, 5 if limit == "output" else 100, 2 if limit == "cost" else 100))
    first = reserve(maintenance, first_task)
    assert not first.replayed
    other = replace(ACCESS, character_id="character-b")
    maintenance.register_stream(other, "other", replace(SCOPE, character_id="character-b"))
    maintenance.append_changes(other, "other", [change(key="other")])
    second_task = maintenance.prepare(other, "other", "pipeline-1")
    with pytest.raises(MemoryConflict, match="budget_exhausted"):
        reserve(maintenance, second_task, access=other)
    assert maintenance.task(other, second_task.task_id).attempts == 0
    assert position(maintenance, "other", access=other) == 0
    assert maintenance.budget_status("window").calls == 1


def test_scopes_and_pipeline_cursors_are_independent_while_budget_is_shared(setup):
    _, maintenance = setup
    first = ready(maintenance)
    other_access = replace(ACCESS, character_id="character-b")
    maintenance.register_stream(other_access, "other", replace(SCOPE, character_id="character-b"))
    maintenance.append_changes(other_access, "other", [change(key="other")])
    other = maintenance.prepare(other_access, "other", "pipeline-1")
    budget(maintenance, calls=3)
    maintenance.complete_no_candidates(ACCESS, reserve(maintenance, first).attempt.attempt_id)
    assert position(maintenance) == 1 and position(maintenance, "other", access=other_access) == 0
    maintenance.complete_no_candidates(other_access, reserve(maintenance, other, access=other_access).attempt.attempt_id)
    assert position(maintenance, "other", access=other_access) == 1
    next_contract = maintenance.prepare(ACCESS, "stream", "pipeline-2")
    assert next_contract.cursor_before == 0 and len(next_contract.inputs) == 1
    maintenance.complete_no_candidates(ACCESS, reserve(maintenance, next_contract).attempt.attempt_id)
    assert position(maintenance) == position(maintenance, pipeline="pipeline-2") == 1
    assert maintenance.budget_status("window").calls == 3


def test_retired_output_use_blocks_same_revision_and_allows_higher_revision(setup):
    store, maintenance = setup
    saved = save(store)
    candidates = store.recall(ACCESS, "synthetic", now_ms=2).candidates
    output = SourceSpan("synthetic-host", "output", 1)
    store.register_recall_use(ACCESS, candidates, source=output, now_ms=2)
    maintenance.append_changes(ACCESS, "stream", [replace(change(), source=output)])
    task = maintenance.prepare(ACCESS, "stream", "pipeline-1")
    budget(maintenance)
    attempt = reserve(maintenance, task).attempt
    store.correct(ACCESS, saved.memory_id, 1, operation_id="correct", item_id="one", text="synthetic correction", mode="change", now_ms=3)
    assert not maintenance.complete_no_candidates(ACCESS, attempt.attempt_id).committed
    maintenance.append_changes(ACCESS, "stream", [replace(change(2), source=replace(output, revision=2))])
    newer = maintenance.prepare(ACCESS, "stream", "pipeline-1")
    assert newer.inputs[0].source == replace(output, revision=2)
    assert maintenance.complete_no_candidates(ACCESS, reserve(maintenance, newer).attempt.attempt_id).committed


def test_late_old_attempt_can_settle_without_touching_replacement_task(setup):
    _, maintenance = setup
    task = ready(maintenance)
    budget(maintenance)
    old = reserve(maintenance, task).attempt
    maintenance.append_changes(ACCESS, "stream", [change(2, revision=2)])
    replacement = maintenance.prepare(ACCESS, "stream", "pipeline-1")
    new = reserve(maintenance, replacement).attempt
    late = maintenance.complete_no_candidates(ACCESS, old.attempt_id, actual=Usage(3, 2, 1))
    assert not late.committed and late.attempt.outcome == "stale"
    assert maintenance.task(ACCESS, replacement.task_id).state == "reserved" and position(maintenance) == 0
    assert maintenance.complete_no_candidates(ACCESS, new.attempt_id).committed
    repeated = maintenance.settle_usage(ACCESS, old.attempt_id, Usage(3, 2, 1))
    assert repeated.replayed and position(maintenance) == 2


def test_concurrent_reservations_cannot_oversubscribe(setup):
    _, maintenance = setup
    first = ready(maintenance)
    maintenance.register_stream(ACCESS, "other", SCOPE)
    maintenance.append_changes(ACCESS, "other", [change(key="other")])
    second = maintenance.prepare(ACCESS, "other", "pipeline-1")
    budget(maintenance, calls=1)
    barrier = threading.Barrier(2)
    results = []
    def run(task):
        barrier.wait()
        try:
            results.append(reserve(maintenance, task))
        except MemoryConflict as exc:
            results.append(str(exc))
    threads = [threading.Thread(target=run, args=(task,)) for task in (first, second)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=5)
        assert not thread.is_alive()
    assert sum(not isinstance(item, str) for item in results) == 1
    assert "budget_exhausted" in results and maintenance.budget_status("window").calls == 1


def test_window_identity_overlap_and_persistent_reservation_clock(setup):
    _, maintenance = setup
    task = ready(maintenance, max_attempts=3)
    original = budget(maintenance)
    assert maintenance.configure_budget(original.window) == original
    with pytest.raises(MemoryConflict, match="window_conflict"):
        maintenance.configure_budget(replace(original.window, max_calls=100))
    with pytest.raises(MemoryConflict, match="window_overlap"):
        maintenance.configure_budget(replace(original.window, window_id="renamed"))
    budget(maintenance, name="next", start=1000, end=2000)
    first = reserve(maintenance, task, now=999).attempt
    maintenance.finish_attempt(ACCESS, first.attempt_id, outcome="failed")
    with pytest.raises(MemoryConflict, match="outside_budget_window"):
        reserve(maintenance, task, key="expired", now=1000)
    second = reserve(maintenance, task, key="next", window="next", now=1000).attempt
    maintenance.finish_attempt(ACCESS, second.attempt_id, outcome="failed")
    with pytest.raises(MemoryConflict, match="clock_rollback"):
        reserve(maintenance, task, key="rewind", now=999)
    assert maintenance.task(ACCESS, task.task_id).attempts == 2
    # Late actual usage for an expired window remains valid.
    assert maintenance.settle_usage(ACCESS, first.attempt_id, Usage(1, 1, 1)).budget.usage == Usage(1, 1, 1)


def test_unknown_usage_actual_idempotence_and_overage_block_new_work(setup):
    _, maintenance = setup
    task = ready(maintenance, max_attempts=2)
    budget(maintenance, usage=Usage(10, 5, 2))
    attempt = reserve(maintenance, task).attempt
    maintenance.finish_attempt(ACCESS, attempt.attempt_id, outcome="unknown")
    assert maintenance.budget_status("window").usage == Usage(10, 5, 2)
    actual = Usage(11, 6, 3)
    result = maintenance.settle_usage(ACCESS, attempt.attempt_id, actual)
    assert result.budget.over_budget and result.budget.usage == actual
    assert maintenance.settle_usage(ACCESS, attempt.attempt_id, actual).replayed
    with pytest.raises(MemoryConflict, match="usage_conflict"):
        maintenance.settle_usage(ACCESS, attempt.attempt_id, Usage())
    with pytest.raises(MemoryConflict, match="budget_exhausted"):
        reserve(maintenance, task, key="overage", usage=Usage())
    assert maintenance.budget_status("window").calls == 1 and position(maintenance) == 0


def test_accounting_totals_remain_exact_above_sqlite_sum_range(setup):
    _, maintenance = setup
    task = ready(maintenance, max_attempts=2)
    budget(maintenance, usage=Usage(2**63 - 1, 2**63 - 1, 2**63 - 1))
    first = reserve(maintenance, task, usage=Usage()).attempt
    maintenance.finish_attempt(ACCESS, first.attempt_id, outcome="failed")
    second = reserve(maintenance, task, key="second", usage=Usage()).attempt
    maintenance.settle_usage(ACCESS, first.attempt_id, Usage(2**63 - 1, 0, 0))
    result = maintenance.settle_usage(ACCESS, second.attempt_id, Usage(2**63 - 1, 0, 0))
    assert result.budget.usage.input_tokens == 2**64 - 2 and result.budget.over_budget


@pytest.mark.parametrize("invalid", [True, -1, 1.5, float("nan"), float("inf"), 2**63])
def test_integer_fields_reject_noninteger_and_out_of_range_values(setup, invalid):
    _, maintenance = setup
    task = ready(maintenance)
    budget(maintenance)
    for usage in (Usage(invalid, 0, 0), Usage(0, invalid, 0), Usage(0, 0, invalid)):
        with pytest.raises(MemoryValidationError):
            reserve(maintenance, task, usage=usage)
    with pytest.raises(MemoryValidationError):
        reserve(maintenance, task, now=invalid)
    with pytest.raises(MemoryValidationError):
        maintenance.prepare(ACCESS, "stream", "pipeline-1", max_attempts=invalid)
    with pytest.raises(MemoryValidationError):
        maintenance.append_changes(ACCESS, "stream", [replace(change(2), position=invalid)])
    with pytest.raises(MemoryValidationError):
        maintenance.append_changes(ACCESS, "stream", [change(2, revision=invalid)])
    with pytest.raises(MemoryValidationError):
        maintenance.configure_budget(BudgetWindow("bad", 1000, 2000, invalid, Usage()))
    assert maintenance.budget_status("window").calls == 0


def test_reservation_key_conflict_and_facade_recreation_does_not_recover(setup):
    store, maintenance = setup
    task = ready(maintenance)
    budget(maintenance)
    attempt = reserve(maintenance, task).attempt
    with pytest.raises(MemoryConflict, match="reservation_key_conflict"):
        reserve(maintenance, task, usage=Usage())
    recreated = Maintenance(store)
    assert recreated.attempt(ACCESS, attempt.attempt_id).outcome == "reserved"
    assert recreated.complete_no_candidates(ACCESS, attempt.attempt_id).committed


def test_real_hard_exit_recovery_preserves_done_pending_budget_clock_and_quota(tmp_path):
    path = tmp_path / "crash.sqlite"
    # Reuse this package's actual overlay paths when run before guarded install.
    # The child exits without close/finally, proving owner/SQLite crash recovery.
    code = """
import importlib.util, json, os, sys
paths = json.loads(sys.argv[2])
spec = importlib.util.spec_from_file_location('eidema', paths[0] + '/__init__.py', submodule_search_locations=paths)
package = importlib.util.module_from_spec(spec)
sys.modules['eidema'] = package
spec.loader.exec_module(package)
from eidema import *
store = MemoryStore(sys.argv[1])
m = Maintenance(store)
a = AccessScope('synthetic-user', 'character-a')
s = MemoryScope('character', a.user_id, a.character_id)
m.configure_budget(BudgetWindow('window', 0, 1000, 10, Usage(1000,1000,1000)))
for name in ('done','pending','reserved','exhausted'):
    m.register_stream(a, name, s)
    m.append_changes(a, name, [SourceChange(1,SourceSpan('synthetic-host',name,1),'upsert',True,'policy')])
    task = m.prepare(a,name,'pipeline-1',max_attempts=2 if name=='reserved' else 1)
    if name != 'pending':
        attempt = m.reserve_attempt(a,task.task_id,reservation_key='first',window_id='window',reserved=Usage(10,5,2),now_ms=100)
        if name == 'done':
            m.complete_no_candidates(a,attempt.attempt.attempt_id)
os._exit(0)
"""
    result = subprocess.run([sys.executable, "-B", "-c", code, str(path), json.dumps(list(eidema.__path__))],
                            env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"}, capture_output=True, text=True, timeout=20)
    assert result.returncode == 0, result.stderr
    with MemoryStore(path) as store:
        m = Maintenance(store)
        assert position(m, "done") == 1 and m.prepare(ACCESS, "done", "pipeline-1") is None
        pending = m.prepare(ACCESS, "pending", "pipeline-1")
        assert pending.state == "pending" and pending.attempts == 0
        reserved = m.prepare(ACCESS, "reserved", "pipeline-1", max_attempts=99)
        assert reserved.state == "unknown" and reserved.max_attempts == 2 and reserved.attempts == 1
        old = store._db.execute("SELECT attempt_id FROM formation_attempts WHERE task_id=?", (reserved.task_id,)).fetchone()[0]
        assert m.attempt(ACCESS, old).outcome == "unknown"
        assert m.budget_status("window").calls == 3 and m.budget_status("window").usage == Usage(30, 15, 6)
        assert not m.complete_no_candidates(ACCESS, old, actual=Usage(2, 1, 1)).committed
        assert position(m, "reserved") == 0
        with pytest.raises(MemoryConflict, match="clock_rollback"):
            reserve(m, reserved, key="rewind", now=99)
        retry = reserve(m, reserved, key="explicit-retry").attempt
        assert m.complete_no_candidates(ACCESS, retry.attempt_id).committed
        exhausted = m.prepare(ACCESS, "exhausted", "pipeline-1", max_attempts=99)
        with pytest.raises(MemoryConflict, match="attempts_exhausted"):
            reserve(m, exhausted, key="cannot-reset")
        with pytest.raises(MemoryConflict, match="store_already_owned"):
            MemoryStore(path)


def old_schema(version):
    if version == 3:
        # Exact schema at 9a90b4c; includes schema3's narrower attempt CHECK.
        return (Path(__file__).parent / "fixtures" / "schema-3.sql").read_text(encoding="utf-8")
    # Exact captured baseline schema2, SHA256 D2EE58CDE818E8EB60FFAAFBE6A0950D3
    # 15DE75490285D338F28CE50C4AB7186. Schema1 predates recall_uses entirely.
    sql = (Path(__file__).parent / "fixtures" / "schema-2.sql").read_text(encoding="utf-8")
    if version == 1:
        sql = sql.split("-- Generated output dependencies")[0].replace("VALUES(1,2)", "VALUES(1,1)")
    return sql


def create_old_database(path, version):
    source = change().source
    text = "synthetic unicode 日本語 café"
    fp = MemoryStore._fingerprint(["remember", asdict(SCOPE), text, "fact", None, asdict(source)])
    with sqlite3.connect(path) as connection:
        connection.executescript(old_schema(version))
        connection.execute("INSERT INTO memories VALUES('saved','saved',?,'character',?,NULL,?,'fact',NULL,'active',NULL,NULL,1,1,1,'pending',NULL,NULL)", (ACCESS.user_id, ACCESS.character_id, text))
        connection.execute("INSERT INTO receipts VALUES('saved',?)", (json.dumps({"text": text, "kind": "fact", "condition": None}),))
        connection.execute("INSERT INTO origins VALUES('saved',?,?,1,NULL,NULL)", (source.namespace, source.record_key))
        connection.execute("INSERT INTO operations VALUES(?,'remember','one','remember','saved','saved',?)", (ACCESS.user_id, fp))
        connection.execute("INSERT INTO exclusions(user_id,namespace,record_key,revision,start_cp,end_cp) VALUES(?,'synthetic-host','forgotten',1,1,3)", (ACCESS.user_id,))
        connection.execute("INSERT INTO forgotten VALUES('old-id',?)", (ACCESS.user_id,))
        connection.execute("INSERT INTO operations VALUES(?,'forget','old','forget','old-id','forgotten',NULL)", (ACCESS.user_id,))
        connection.execute("INSERT INTO search_documents(memory_id,row_version,text) VALUES('saved',1,'synthetic unicode')")
        if version >= 2:
            connection.execute("INSERT INTO recall_uses VALUES(?,'saved',1,'synthetic-host','output',1)", (ACCESS.user_id,))
        return {table: connection.execute(f"SELECT * FROM {table}").fetchall()
                for table in ("memories", "receipts", "origins", "operations", "exclusions", "forgotten", "search_documents", *(('recall_uses',) if version >= 2 else ()))}


@pytest.mark.parametrize("version", [1, 2])
def test_real_old_schema_migration_preserves_m1_authority_and_replay(tmp_path, version):
    path = tmp_path / "old.sqlite"
    before = create_old_database(path, version)
    with sqlite3.connect(path) as connection:
        assert not connection.execute("SELECT 1 FROM sqlite_master WHERE name='formation_tasks'").fetchone()
    with MemoryStore(path) as store:
        assert store._db.execute("SELECT schema_version FROM store_state").fetchone()[0] == 19
        for table, rows in before.items():
            expected = [(*row, None) for row in rows] if table == "origins" else [(*row, None, None) for row in rows] if table == "operations" else rows
            if table == "memories": expected = [(*row, "explicit", None, 3, None, None) for row in expected]
            assert [tuple(row) for row in store._db.execute(f"SELECT * FROM {table}")] == schema19_rows(table, expected)
        assert store.detail(ACCESS, "saved").memory.text == "synthetic unicode 日本語 café"
        replay = store.remember(ACCESS, SCOPE, operation_id="remember", item_id="one", text="synthetic unicode 日本語 café", now_ms=2, source=change().source)
        assert replay.replayed and replay.memory_id == "saved"
        assert store.operation_status(ACCESS, operation_id="forget", item_id="old").status == "forgotten"
        m = Maintenance(store)
        m.register_stream(ACCESS, "new", SCOPE)
        m.append_changes(ACCESS, "new", [change(key="new")])
        assert m.prepare(ACCESS, "new", "pipeline-1").inputs


def create_real_schema3_ledger(path):
    before = create_old_database(path, 3)
    with sqlite3.connect(path) as connection:
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("INSERT INTO source_streams VALUES('stream','character',?,?,NULL,2)", (ACCESS.user_id, ACCESS.character_id))
        for position, key in enumerate(("ledger-a", "ledger-b"), 1):
            connection.execute("INSERT INTO source_states VALUES('synthetic-host',?,'stream',1,'upsert',1,'policy',NULL,1)", (key,))
            connection.execute("INSERT INTO source_changes VALUES('stream',?,'synthetic-host',?,1,'upsert',1,'policy',NULL,1)", (position, key))
        connection.execute("INSERT INTO formation_cursors VALUES('stream','pipeline-1',1)")
        connection.execute("INSERT INTO formation_processed_sources VALUES('stream','pipeline-1','synthetic-host','ledger-a',1)")
        connection.execute("INSERT INTO maintenance_budgets VALUES('window',0,1000,20,10000,10000,10000)")
        connection.execute("UPDATE maintenance_clock SET last_reservation_ms=100")
        connection.execute("INSERT INTO formation_tasks VALUES('done','stream','pipeline-1',0,1,'done',5,'old-4')")
        connection.execute("INSERT INTO formation_tasks VALUES('active','stream','pipeline-1',1,2,'reserved',2,'inflight')")
        for task_id, key in (("done", "ledger-a"), ("active", "ledger-b")):
            connection.execute("INSERT INTO formation_inputs VALUES(?,0,'synthetic-host',?,1,1,'policy',NULL)", (task_id, key))
        for index, outcome in enumerate(("failed", "truncated", "unknown", "stale", "no_candidates")):
            actual = (7, 3, 1) if outcome == "no_candidates" else (None, None, None)
            connection.execute("INSERT INTO formation_attempts VALUES(?,'done',?,'window',10,5,2,?,?,?,?,100)", (f"old-{index}", f"key-{index}", *actual, outcome))
        connection.execute("INSERT INTO formation_attempts VALUES('inflight','active','first','window',11,6,3,NULL,NULL,NULL,'reserved',100)")
        for table in ("source_streams", "source_states", "source_changes", "formation_cursors", "formation_tasks", "formation_inputs", "formation_processed_sources", "maintenance_budgets", "maintenance_clock", "formation_attempts"):
            before[table] = connection.execute(f"SELECT * FROM {table}").fetchall()
    return before


def test_real_schema3_migration_preserves_m1_source_ledger_cursor_and_attempt_costs(tmp_path):
    from eidema import Candidates, CandidateDraft, EvidenceQuote
    path = tmp_path / "schema3.sqlite"
    before = create_real_schema3_ledger(path)
    with sqlite3.connect(path) as connection:
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute("UPDATE formation_attempts SET outcome='candidates' WHERE attempt_id='old-4'")
    with MemoryStore(path) as store:
        assert store._db.execute("SELECT schema_version FROM store_state").fetchone()[0] == 19
        for table, rows in before.items():
            # Owner recovery changes only unfinished reservation eligibility;
            # all historical identity, policy, cursor and accounting fields stay.
            expected = [tuple("unknown" if table == "formation_tasks" and row[0] == "active" and index == 5
                             or table == "formation_attempts" and row[0] == "inflight" and index == 10
                             else value for index, value in enumerate(row)) for row in rows]
            if table in ("source_states", "source_changes"):
                expected = [(*row, 0, 0) for row in expected]
            if table == "memories":
                expected = [(*row, "explicit", None, 3, None, None) for row in expected]
            if table == "origins":
                expected = [(*row, None) for row in expected]
            if table == "operations":
                expected = [(*row, None, None) for row in expected]
            if table == "formation_inputs":
                expected = [(*row, "incremental") for row in expected]
            if table == "formation_tasks":
                expected = [(*row, "warm", 0) for row in expected]
            if table == "formation_attempts":
                expected = [(*row, None) for row in expected]
            assert [tuple(row) for row in store._db.execute(f"SELECT * FROM {table}")] == schema19_rows(table, expected)
        assert not store._db.execute("PRAGMA foreign_key_check").fetchall()
        maintenance = Maintenance(store)
        assert maintenance.progress(ACCESS, "stream", "pipeline-1").processed_position == 1
        assert maintenance.budget_status("window").calls == 6
        assert maintenance.budget_status("window").usage == Usage(58, 29, 12)
        assert store.operation_status(ACCESS, operation_id="forget", item_id="old").status == "forgotten"
        replay = store.remember(ACCESS, SCOPE, operation_id="remember", item_id="one", text="synthetic unicode 日本語 café", now_ms=101, source=change().source)
        assert replay.replayed and replay.memory_id == "saved"
        fresh = maintenance.reserve_attempt(ACCESS, "active", reservation_key="explicit-retry", window_id="window", reserved=Usage(1, 1, 1), now_ms=101).attempt
        source = SourceSpan("synthetic-host", "ledger-b", 1)
        accepted = Candidates(store).commit(ACCESS, fresh.attempt_id, [CandidateDraft("one", "pending after migration", "fact", (EvidenceQuote(source, "synthetic source"),))], canonical_texts={source: "synthetic source"}, now_ms=102)
        assert accepted.status == "committed" and accepted.attempt.outcome == "candidates"
        assert maintenance.progress(ACCESS, "stream", "pipeline-1").processed_position == 2


def test_schema3_attempt_rebuild_fault_rolls_back_every_old_table_and_check(tmp_path, monkeypatch):
    from eidema import store as store_module
    path = tmp_path / "schema3-fault.sqlite"
    before = create_real_schema3_ledger(path)
    real_files = store_module.files
    class BrokenSchema:
        def joinpath(self, name):
            return self
        def read_text(self, **kwargs):
            return real_files("eidema").joinpath("schema.sql").read_text(**kwargs) + "\nINVALID SYNTHETIC SQL;"
    monkeypatch.setattr(store_module, "files", lambda package: BrokenSchema())
    with pytest.raises(sqlite3.OperationalError):
        MemoryStore(path)
    with sqlite3.connect(path) as connection:
        assert connection.execute("SELECT schema_version FROM store_state").fetchone()[0] == 3
        for table, rows in before.items():
            assert connection.execute(f"SELECT * FROM {table}").fetchall() == rows
        assert not connection.execute("SELECT 1 FROM sqlite_master WHERE name IN ('candidates','candidate_submissions','candidate_evidence','formation_attempts_v3')").fetchall()
        assert "'candidates'" not in connection.execute("SELECT sql FROM sqlite_master WHERE name='formation_attempts'").fetchone()[0]
        assert not connection.execute("PRAGMA foreign_key_check").fetchall()
    monkeypatch.setattr(store_module, "files", real_files)
    with MemoryStore(path) as store:
        assert store._db.execute("SELECT schema_version FROM store_state").fetchone()[0] == 19


def test_current_schema_creation_fault_rolls_back_entire_migration(tmp_path, monkeypatch):
    from eidema import store as store_module
    path = tmp_path / "interrupted.sqlite"
    create_old_database(path, 2)
    real_files = store_module.files
    class BrokenSchema:
        def joinpath(self, name):
            return self
        def read_text(self, **kwargs):
            return real_files("eidema").joinpath("schema.sql").read_text(**kwargs) + "\nINVALID SYNTHETIC SQL;"
    monkeypatch.setattr(store_module, "files", lambda package: BrokenSchema())
    with pytest.raises(sqlite3.OperationalError):
        MemoryStore(path)
    with sqlite3.connect(path) as connection:
        assert connection.execute("SELECT schema_version FROM store_state").fetchone()[0] == 2
        assert not connection.execute("SELECT 1 FROM sqlite_master WHERE name='formation_tasks'").fetchone()
        assert connection.execute("SELECT text FROM memories").fetchone()[0] == "synthetic unicode 日本語 café"
    monkeypatch.setattr(store_module, "files", real_files)
    with MemoryStore(path) as store:
        assert store._db.execute("SELECT schema_version FROM store_state").fetchone()[0] == 19


def test_metadata_tables_contain_no_source_content_or_hash_columns(setup):
    store, maintenance = setup
    task = ready(maintenance)
    budget(maintenance)
    reserve(maintenance, task)
    tables = ("source_streams", "source_states", "source_changes", "formation_cursors", "formation_tasks",
              "formation_inputs", "formation_processed_sources", "maintenance_budgets", "maintenance_clock", "formation_attempts")
    for table in tables:
        names = {row[1] for row in store._db.execute(f"PRAGMA table_info({table})")}
        assert not names.intersection({"text", "body", "quote", "summary", "hash", "fingerprint", "payload", "result"})
