from schema19_test_support import historical_rows, schema19_rows, reconstruct_historical
"""Explicit recall order and content-free output dependency lifecycle."""
from dataclasses import asdict, replace
import sqlite3

import pytest

from eidema import (
    AccessScope, MemoryConflict, MemoryNotFound, MemoryScope, MemoryStore,
    MemoryValidationError, RecallReference, SourceRetirement, SourceSpan,
)


ACCESS = AccessScope("synthetic-user", "character", "project")
SCOPE = MemoryScope("character", ACCESS.user_id, ACCESS.character_id)


class RankingEmbedder:
    version = "synthetic-ranking-v1"
    dimensions = 2

    def split_passage(self, text):
        return [text]

    def embed_passages(self, texts):
        return [[1, 0] if "面接" in text else [.6, .8] for text in texts]

    def embed_query(self, query):
        return [1, 0]


def save(store, text="lookup fact", *, item="one", source=None, scope=SCOPE, access=ACCESS):
    return store.remember(access, scope, operation_id="save", item_id=item,
                          text=text, now_ms=1, source=source)


def candidate(store, saved):
    return next(item for item in store.recall(ACCESS, "lookup", now_ms=2, limit=100).candidates
                if item.memory_id == saved.memory_id)


def test_semantic_first_keeps_raw_cross_language_score_ahead_of_cjk_lexical_noise(tmp_path):
    with MemoryStore(tmp_path / "rank.sqlite", embedder=RankingEmbedder()) as store:
        target = save(store, "面接の自己紹介を短くする", item="target")
        for index in range(10):
            save(store, f"上次 日语 面试 练习 改 哪里 distractor{index}", item=str(index))
        store.run_index_batch(limit=100)
        query = "上次日语面试练习改哪里"
        hybrid = store.recall(ACCESS, query, now_ms=2, limit=1)
        ranked = store.recall(ACCESS, query, now_ms=2, limit=1, ranking="semantic_first")
        assert hybrid.candidates[0].memory_id != target.memory_id
        assert ranked.candidates[0].memory_id == target.memory_id
        assert ranked.candidates[0].semantic_score == pytest.approx(1)
        assert not ranked.candidates[0].lexical_match
        assert ranked.coverage.semantic == "ready"
        assert store.recall(ACCESS, query, now_ms=2, limit=1, ranking="hybrid") == hybrid
        with pytest.raises(MemoryValidationError, match="invalid_recall_options"):
            store.recall(ACCESS, query, now_ms=2, ranking="unsupported")


def test_semantic_first_reports_lexical_degradation_partial_and_budget(tmp_path):
    class FailingQuery(RankingEmbedder):
        def embed_query(self, query):
            raise RuntimeError("provider text must not be retained")

    with MemoryStore(tmp_path / "coverage.sqlite") as store:
        first = save(store)
        result = store.recall(ACCESS, "lookup", now_ms=2, ranking="semantic_first")
        assert result.coverage.semantic == "unavailable"
        assert result.candidates[0].semantic_score is None
        store.configure_embedder(RankingEmbedder())
        store.run_index_batch()
        pending = save(store, "lookup pending", item="pending")
        result = store.recall(ACCESS, "lookup", now_ms=2, ranking="semantic_first")
        assert [item.memory_id for item in result.candidates] == [first.memory_id, pending.memory_id]
        assert result.coverage.semantic == "partial"
        assert result.candidates[1].semantic_score is None
        assert store.recall(ACCESS, "lookup", now_ms=2, ranking="semantic_first", max_chars=0).coverage.budget_omitted == 2
        with store._embedding_lock:
            busy = store.recall(ACCESS, "lookup", now_ms=2, ranking="semantic_first")
        assert busy.coverage.semantic == "busy" and busy.candidates
        store.configure_embedder(FailingQuery())
        failed = store.recall(ACCESS, "lookup", now_ms=2, ranking="semantic_first")
        assert failed.coverage.semantic == "failed"
        assert all(item.semantic_score is None for item in failed.candidates)
    with MemoryStore(tmp_path / "limited.sqlite", embedder=RankingEmbedder(), scan_timeout_ms=0) as store:
        save(store)
        store.run_index_batch()
        limited = store.recall(ACCESS, "lookup", now_ms=2, ranking="semantic_first")
        assert limited.coverage.scan_limited and limited.coverage.semantic == "partial"
        assert limited.candidates[0].semantic_score is None


def test_output_use_is_atomic_content_free_authorized_and_idempotent(tmp_path):
    output = SourceSpan("synthetic-host", "answer", 1)
    with MemoryStore(tmp_path / "uses.sqlite") as store:
        first = save(store)
        second = save(store, "lookup other", item="two")
        items = (candidate(store, first), candidate(store, second))
        before = {table: list(store._db.execute(f"SELECT * FROM {table}"))
                  for table in ("memories", "receipts", "operations", "origins")}
        seq = store.status(ACCESS).change_seq
        store.register_recall_use(ACCESS, items, source=output, now_ms=3)
        assert store.status(ACCESS).change_seq == seq + 1
        store.register_recall_use(ACCESS, tuple(reversed(items)) + items[:1], source=output, now_ms=4)
        assert store.status(ACCESS).change_seq == seq + 1
        assert store._db.execute("SELECT count(*) FROM recall_uses").fetchone()[0] == 2
        for table, rows in before.items():
            assert list(store._db.execute(f"SELECT * FROM {table}")) == rows
        assert [row[1] for row in store._db.execute("PRAGMA table_info(recall_uses)")] == [
            "user_id", "memory_id", "row_version", "namespace", "record_key", "revision"]
        with pytest.raises(MemoryConflict, match="source_reused"):
            store.register_recall_use(ACCESS, items[:1], source=output, now_ms=4)
        for access in (replace(ACCESS, user_id="other"), replace(ACCESS, character_id="other")):
            with pytest.raises(MemoryConflict, match="stale_memory_version"):
                store.register_recall_use(access, items, source=replace(output, record_key="unauthorized"), now_ms=4)
        with pytest.raises(MemoryConflict, match="stale_memory_version"):
            store.register_recall_use(ACCESS, (items[0], replace(items[1], row_version=99)),
                                      source=replace(output, record_key="atomic"), now_ms=4)
        assert store._db.execute("SELECT count(*) FROM recall_uses").fetchone()[0] == 2
        with pytest.raises(MemoryValidationError, match="whole_source"):
            store.register_recall_use(ACCESS, items, source=replace(output, start_cp=0, end_cp=1), now_ms=4)
        with pytest.raises(MemoryValidationError, match="invalid_recall_use"):
            store.register_recall_use(ACCESS, (), source=output, now_ms=4)


@pytest.mark.parametrize("mode,reason", [("change", "preference_changed"), ("error", "corrected_by_user")])
def test_correct_retires_output_and_fences_old_registration_across_restart(tmp_path, mode, reason):
    db = tmp_path / "correct.sqlite"
    origin = SourceSpan("synthetic-host", "original", 1, 2, 8)
    output = SourceSpan("synthetic-host", "answer", 1)
    with MemoryStore(db) as store:
        old = save(store, source=origin)
        unrelated = save(store, "lookup unrelated", item="two")
        old_item = candidate(store, old)
        store.register_recall_use(ACCESS, (old_item,), source=output, now_ms=3)
        prepare = store.prepare_mutation(ACCESS, old.memory_id, 1, operation_id="correct", item_id="one", kind="correct")
        assert set(prepare.source_spans) == {origin, output}
        # An unrelated correction does not retire the answer's dependency.
        store.correct(ACCESS, unrelated.memory_id, 1, operation_id="unrelated", item_id="one", text="lookup revised", mode=mode, now_ms=4)
        store.register_recall_use(ACCESS, (old_item,), source=output, now_ms=4)
        new = store.correct(ACCESS, old.memory_id, 1, operation_id="correct", item_id="one", text="lookup new", mode=mode, now_ms=5)
        assert set(store.source_policy(ACCESS).retirements) == {SourceRetirement(origin, reason), SourceRetirement(output, reason)}
        with pytest.raises(MemoryConflict, match="stale_memory_version"):
            store.register_recall_use(ACCESS, (old_item,), source=replace(output, record_key="late"), now_ms=6)
    with MemoryStore(db) as store:
        assert SourceRetirement(output, reason) in store.source_retirements(ACCESS)
        with pytest.raises(MemoryConflict):
            store.register_recall_use(ACCESS, (candidate(store, new),), source=output, now_ms=6)
        store.forget(ACCESS, new.memory_id, 1, operation_id="forget", item_id="one", now_ms=7)
        assert set(store.source_exclusions(ACCESS)) == {origin, output}
        assert not store.source_retirements(ACCESS)


def test_forget_excludes_shared_output_without_deleting_other_cited_memory(tmp_path):
    db = tmp_path / "co-use.sqlite"
    output = SourceSpan("synthetic-host", "joint-answer", 1)
    with MemoryStore(db) as store:
        first = save(store)
        second = save(store, "lookup unrelated", item="two")
        items = (candidate(store, first), candidate(store, second))
        store.register_recall_use(ACCESS, items, source=output, now_ms=2)
        preview = store.preview_forget(ACCESS, first.memory_id, 1)
        assert [target.memory_id for target in preview.targets] == [first.memory_id]
        assert preview.source_exclusions == (output,)
        assert store.prepare_mutation(ACCESS, first.memory_id, 1, operation_id="forget", item_id="one", kind="forget").source_spans == (output,)
        store.forget(ACCESS, first.memory_id, 1, operation_id="forget", item_id="one", now_ms=3)
        assert store.detail(ACCESS, second.memory_id).memory.state == "active"
        with pytest.raises(MemoryConflict, match="stale_memory_version"):
            store.register_recall_use(ACCESS, items, source=replace(output, record_key="late"), now_ms=4)
        with pytest.raises(MemoryConflict, match="source_unavailable"):
            store.register_recall_use(ACCESS, items[1:], source=output, now_ms=4)
        with pytest.raises(MemoryValidationError, match="excluded_source"):
            save(store, "lookup forbidden derivative", item="late-save", source=output)
    with MemoryStore(db) as store:
        assert store.source_policy(ACCESS).exclusions == (output,)
        assert store.detail(ACCESS, second.memory_id).memory.text == "lookup unrelated"
        assert store._db.execute("SELECT count(*) FROM recall_uses").fetchone()[0] == 1


def test_forget_follows_saved_derivative_chain_but_never_co_use(tmp_path):
    first_output = SourceSpan("synthetic-host", "first-answer", 1)
    next_output = SourceSpan("synthetic-host", "next-answer", 1)
    with MemoryStore(tmp_path / "derived.sqlite") as store:
        original = save(store)
        unrelated = save(store, "lookup unrelated", item="two")
        store.register_recall_use(ACCESS, (candidate(store, original), candidate(store, unrelated)), source=first_output, now_ms=2)
        derived = save(store, "lookup explicitly saved derivative", item="derived", source=first_output)
        store.register_recall_use(ACCESS, (candidate(store, derived),), source=next_output, now_ms=3)
        leaf = save(store, "lookup saved next derivative", item="leaf", source=next_output)
        preview = store.preview_forget(ACCESS, original.memory_id, 1)
        assert {target.memory_id for target in preview.targets} == {original.memory_id, derived.memory_id, leaf.memory_id}
        assert set(preview.source_exclusions) == {first_output, next_output}
        with pytest.raises(MemoryConflict, match="confirmation_required"):
            store.forget(ACCESS, original.memory_id, 1, operation_id="forget", item_id="one", now_ms=4)
        store.forget(ACCESS, original.memory_id, 1, operation_id="forget", item_id="one", now_ms=4, confirmed_targets=preview.targets)
        for saved in (original, derived, leaf):
            with pytest.raises(MemoryNotFound):
                store.detail(ACCESS, saved.memory_id)
        assert store.detail(ACCESS, unrelated.memory_id).memory.state == "active"


def test_forget_saved_derivative_in_inaccessible_scope_requires_scope_resolution(tmp_path):
    output = SourceSpan("synthetic-host", "answer", 1)
    with MemoryStore(tmp_path / "scope.sqlite") as store:
        original = save(store)
        store.register_recall_use(ACCESS, (candidate(store, original),), source=output, now_ms=2)
        other_access = replace(ACCESS, character_id="other")
        save(store, "private derived", item="other", source=output, access=other_access,
             scope=MemoryScope("character", ACCESS.user_id, "other"))
        with pytest.raises(MemoryConflict, match="linked_scope_unavailable"):
            store.preview_forget(ACCESS, original.memory_id, 1)


def test_real_schema1_preserves_current_tables_and_rejects_future_schema(tmp_path):
    from test_maintenance import create_old_database, ACCESS as old_access, SCOPE as old_scope, change
    db = tmp_path / "upgrade.sqlite"
    before = create_old_database(db, 1)
    with MemoryStore(db) as store:
        for table, rows in before.items():
            after = [tuple(row) for row in store._db.execute(f"SELECT * FROM {table}")]
            expected = [(*row, None) for row in rows] if table == "origins" else [(*row, None, None) for row in rows] if table == "operations" else [(*row, "explicit", None, 3, None, None) for row in rows] if table == "memories" else rows
            assert after == schema19_rows(table, expected)
        assert store.detail(old_access, "saved").memory.text == "synthetic unicode 日本語 café"
        assert store.remember(old_access, old_scope, operation_id="remember", item_id="one", text="synthetic unicode 日本語 café", source=change().source, now_ms=2).replayed
        assert store._db.execute("SELECT schema_version FROM store_state").fetchone()[0] != 1  # v0.1.2's open guard rejects this version
        store.register_recall_use(old_access, store.recall(old_access, "synthetic", now_ms=2).candidates,
                                  source=SourceSpan("synthetic-host", "answer", 1), now_ms=2)
    with sqlite3.connect(db) as connection:
        connection.execute("UPDATE store_state SET schema_version=21")
        connection.execute("DROP TABLE recall_uses")
    with pytest.raises(MemoryValidationError, match="unsupported_schema"):
        MemoryStore(db)
    with sqlite3.connect(db) as connection:
        assert connection.execute("SELECT schema_version FROM store_state").fetchone()[0] == 21
        assert not connection.execute("SELECT 1 FROM sqlite_master WHERE name='recall_uses'").fetchone()


@pytest.mark.parametrize("mutation", ["correct", "forget"])
def test_known_output_dependencies_inherit_into_ordinary_history_and_fence_mutation(tmp_path, mutation):
    db = tmp_path / "inherit.sqlite"
    first_output = SourceSpan("synthetic-host", "lookup-answer", 1)
    ordinary_output = SourceSpan("synthetic-host", "ordinary-follow-up", 1)
    late_output = SourceSpan("synthetic-host", "late-follow-up", 1)
    with MemoryStore(db) as store:
        saved = save(store)
        item = candidate(store, saved)
        store.register_recall_use(ACCESS, (item,), source=first_output, now_ms=2)
        partial = replace(first_output, start_cp=2, end_cp=9)
        sources = (partial, first_output, SourceSpan("synthetic-host", "unknown", 1))
        # Resolving and carrying dependencies must not read memory bodies.
        store._db.set_authorizer(lambda action, table, column, *_:
            sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_READ and table == "memories" and column == "text" else sqlite3.SQLITE_OK)
        try:
            references = store.recall_use_dependencies(ACCESS, sources, now_ms=3)
            assert references == (RecallReference(saved.memory_id, 1),)
            assert set(asdict(references[0])) == {"memory_id", "row_version"}
            store.register_recall_use(ACCESS, references, source=ordinary_output, now_ms=3)
        finally:
            # Python 3.10 requires a callable here.
            store._db.set_authorizer(lambda *_: sqlite3.SQLITE_OK)
        inherited = store.recall_use_dependencies(ACCESS, (ordinary_output,), now_ms=4)
        assert inherited == references
        prepare = store.prepare_mutation(ACCESS, saved.memory_id, 1,
                    operation_id=mutation, item_id="one", kind=mutation)
        assert set(prepare.source_spans) == {first_output, ordinary_output}
        if mutation == "correct":
            store.correct(ACCESS, saved.memory_id, 1, operation_id=mutation, item_id="one",
                          text="lookup corrected", mode="error", now_ms=5)
            assert {item.source for item in store.source_retirements(ACCESS)} == {first_output, ordinary_output}
        else:
            store.forget(ACCESS, saved.memory_id, 1, operation_id=mutation, item_id="one", now_ms=5)
            assert set(store.source_exclusions(ACCESS)) == {first_output, ordinary_output}
        for output in (first_output, ordinary_output):
            with pytest.raises(MemoryConflict):
                store.recall_use_dependencies(ACCESS, (output,), now_ms=6)
        # References captured before the first model call cannot authorize an
        # ordinary or lookup answer after a mutation during generation.
        with pytest.raises(MemoryConflict, match="stale_memory_version"):
            store.register_recall_use(ACCESS, inherited, source=late_output, now_ms=6)
    with MemoryStore(db) as store:
        with pytest.raises(MemoryConflict):
            store.recall_use_dependencies(ACCESS, (ordinary_output,), now_ms=7)
        assert not store.recall_use_dependencies(ACCESS, (late_output,), now_ms=7)


def test_dependency_resolution_authority_and_partially_masked_history(tmp_path):
    with MemoryStore(tmp_path / "partial.sqlite") as store:
        project = save(store, scope=MemoryScope("project", ACCESS.user_id, ACCESS.character_id, ACCESS.project_id))
        output = SourceSpan("synthetic-host", "project-answer", 1)
        store.register_recall_use(ACCESS, (candidate(store, project),), source=output, now_ms=2)
        with pytest.raises(MemoryConflict, match="stale_memory_version"):
            store.recall_use_dependencies(replace(ACCESS, project_id="other"), (output,), now_ms=3)
        assert not store.recall_use_dependencies(replace(ACCESS, user_id="other"), (output,), now_ms=3)
        origin = SourceSpan("synthetic-host", "partially-masked-original", 1, 2, 8)
        old = save(store, "lookup partial", item="partial", source=origin)
        store.forget(ACCESS, old.memory_id, 1, operation_id="forget", item_id="partial", now_ms=3)
        assert not store.recall_use_dependencies(ACCESS, (replace(origin, start_cp=8, end_cp=20),), now_ms=4)
        with pytest.raises(MemoryConflict, match="source_unavailable"):
            store.recall_use_dependencies(ACCESS, (replace(origin, start_cp=0, end_cp=3),), now_ms=4)
        shared = save(store, "lookup shared", item="shared", scope=MemoryScope("shared", ACCESS.user_id))
        shared_output = SourceSpan("synthetic-host", "shared-answer", 1)
        store.register_recall_use(ACCESS, (candidate(store, shared),), source=shared_output, now_ms=4)
        assert store.recall_use_dependencies(replace(ACCESS, character_id="other"), (shared_output,), now_ms=5) == (RecallReference(shared.memory_id, 1),)



def test_accumulated_history_dependencies_remain_registerable_above_lookup_limit(tmp_path):
    outputs = tuple(SourceSpan("synthetic-host", f"answer-{index}", 1) for index in range(101))
    merged_output = SourceSpan("synthetic-host", "ordinary-merged-answer", 1)
    with MemoryStore(tmp_path / "accumulated.sqlite") as store:
        saved = []
        for index, output in enumerate(outputs):
            result = save(store, f"lookup independent {index}", item=str(index))
            saved.append(result)
            store.register_recall_use(ACCESS, (RecallReference(result.memory_id, result.row_version),),
                                      source=output, now_ms=2)
        references = store.recall_use_dependencies(ACCESS, outputs, now_ms=3)
        assert len(references) == 101
        store.register_recall_use(ACCESS, references, source=merged_output, now_ms=3)
        assert store.recall_use_dependencies(ACCESS, (merged_output,), now_ms=4) == references
        store.register_recall_use(ACCESS, tuple(reversed(references)), source=merged_output, now_ms=4)
        preview = store.preview_forget(ACCESS, saved[0].memory_id, 1)
        assert {item.memory_id for item in preview.targets} == {saved[0].memory_id}
        assert set(preview.source_exclusions) == {outputs[0], merged_output}
        store.forget(ACCESS, saved[0].memory_id, 1, operation_id="forget", item_id="one", now_ms=5)
        assert set(store.source_exclusions(ACCESS)) == {outputs[0], merged_output}
        assert len(store.recall_use_dependencies(ACCESS, outputs[1:], now_ms=6)) == 100
        assert store.detail(ACCESS, saved[-1].memory_id).memory.state == "active"
        with pytest.raises(MemoryConflict):
            store.recall_use_dependencies(ACCESS, (merged_output,), now_ms=6)
        with pytest.raises(MemoryConflict, match="stale_memory_version"):
            store.register_recall_use(ACCESS, references, source=SourceSpan("synthetic-host", "late", 1), now_ms=6)
