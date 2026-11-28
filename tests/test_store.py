from dataclasses import asdict, replace
import hashlib
import json
from pathlib import Path
import sqlite3
import threading
import time

import pytest

from eidema import (
    AccessScope, MemoryScope, SourceSpan, SourceRetirement, MemoryStore, MemoryConflict,
    MemoryNotFound, MemoryValidationError,
)


ACCESS = AccessScope("synthetic-user", "character-a", "project-a")
SCOPE = MemoryScope("character", ACCESS.user_id, ACCESS.character_id)


class SyntheticEmbedder:
    """Controlled concepts, not a language-model quality measurement."""
    version = "synthetic-concepts-v1"
    dimensions = 3

    def split_passage(self, text):
        return [text[i:i+64] for i in range(0, len(text), 64)]

    def _vector(self, text):
        if any(word in text for word in ("面接", "面试", "interview")):
            return [1.0, 0.0, 0.0]
        if any(word in text for word in ("茶", "tea")):
            return [0.0, 1.0, 0.0]
        return [0.0, 0.0, 1.0]

    def embed_passages(self, texts):
        return [self._vector(text) for text in texts]

    def embed_query(self, query):
        return self._vector(query)


def save(store, text="coffee preference", *, op="remember", item="one", access=ACCESS, scope=SCOPE, source=None, now=1):
    return store.remember(access, scope, operation_id=op, item_id=item, text=text,
                          now_ms=now, kind="preference", source=source)


def test_save_receipt_retry_restart_and_detail(tmp_path):
    db = tmp_path / "memory.sqlite"
    with MemoryStore(db) as store:
        first = save(store)
        repeated = save(store, now=999)
        assert first.memory_id == repeated.memory_id
        assert repeated.replayed and repeated.status == "saved"
        assert store._db.execute("SELECT count(*) FROM receipts").fetchone()[0] == 1
        assert store.recall(ACCESS, "coffee", now_ms=2).candidates[0].memory_id == first.memory_id
        assert store.status(ACCESS).semantic == "unavailable"
        assert asdict(store.detail(ACCESS, first.memory_id))["memory"]["text"] == "coffee preference"
    with MemoryStore(db) as store:
        assert save(store).memory_id == first.memory_id
        assert len(store.list_memories(ACCESS)) == 1
        # No Host source is required; receipt alone survives chat deletion.
        assert store.detail(ACCESS, first.memory_id).memory.source is None


def test_live_key_conflict_and_atomic_write_failure(tmp_path):
    with MemoryStore(tmp_path / "memory.sqlite") as store:
        save(store)
        with pytest.raises(MemoryConflict, match="operation_key_reused"):
            save(store, "different text")
        store._db.execute("CREATE TRIGGER reject_receipt BEFORE INSERT ON receipts BEGIN SELECT RAISE(ABORT,'synthetic'); END")
        with pytest.raises(sqlite3.IntegrityError):
            save(store, "must rollback", op="fail")
        assert len(store.list_memories(ACCESS)) == 1
        assert store._db.execute("SELECT count(*) FROM operations").fetchone()[0] == 1
        assert not store.recall(ACCESS, "rollback", now_ms=2).candidates


@pytest.mark.parametrize("mode,state", [("change", "superseded"), ("error", "retracted")])
def test_correction_versions_scope_and_history(tmp_path, mode, state):
    with MemoryStore(tmp_path / "memory.sqlite", embedder=SyntheticEmbedder(), semantic_threshold=.5) as store:
        original = save(store)
        store.run_index_batch()
        stale = store.recall(ACCESS, "coffee", now_ms=2).candidates
        new = store.correct(ACCESS, original.memory_id, 1, operation_id="correct", item_id="one",
                            text="tea preference", mode=mode, now_ms=3)
        assert store.detail(ACCESS, original.memory_id).memory.state == state
        assert store.detail(ACCESS, original.memory_id).memory.status_reason == ("preference_changed" if mode == "change" else "corrected_by_user")
        assert [m.state for m in store.detail(ACCESS, new.memory_id).history] == [state, "active"]
        assert store.detail(ACCESS, new.memory_id).memory.scope == SCOPE
        assert not store.revalidate(ACCESS, stale, now_ms=4).candidates
        assert not store.recall(ACCESS, "coffee", now_ms=4).candidates
        assert store.recall(ACCESS, "tea", now_ms=4).candidates[0].memory_id == new.memory_id
        with pytest.raises(MemoryConflict, match="stale_memory_version"):
            store.correct(ACCESS, original.memory_id, 1, operation_id="stale", item_id="one",
                          text="something", mode=mode, now_ms=4)
        assert store.correct(ACCESS, original.memory_id, 1, operation_id="correct", item_id="one",
                             text="tea preference", mode=mode, now_ms=99).memory_id == new.memory_id


def test_family_forget_retired_replays_independent_origin_and_physical_cleanup(tmp_path):
    db = tmp_path / "memory.sqlite"
    secret = "UniqueSyntheticForgetContent924762"
    source = SourceSpan("synthetic-host", json.dumps(["session", "record", "projection-v1"]), 7, 4, 12)
    other_source = replace(source, start_cp=20, end_cp=27)
    with MemoryStore(db, embedder=SyntheticEmbedder()) as store:
        old = save(store, secret, source=source)
        sibling = save(store, "independent fact", item="two", source=other_source)
        new = store.correct(ACCESS, old.memory_id, 1, operation_id="correct", item_id="one",
                            text=secret + " successor", mode="change", now_ms=2)
        family_hashes = [row[0] for row in store._db.execute("SELECT fingerprint FROM operations WHERE memory_id IN (?,?)", (old.memory_id,new.memory_id))]
        store.run_index_batch()
        candidates = store.recall(ACCESS, secret, now_ms=3).candidates
        outcome = store.forget(ACCESS, new.memory_id, 1, operation_id="forget", item_id="one", now_ms=4)
        assert outcome.status == "forgotten" and not outcome.cleanup_pending
        assert store.detail(ACCESS, sibling.memory_id).memory.text == "independent fact"
        for mid in (old.memory_id, new.memory_id):
            with pytest.raises(MemoryNotFound):
                store.detail(ACCESS, mid)
        assert store.source_exclusions(ACCESS) == (source,)
        assert save(store, secret, source=source).status == "retired"
        assert store.correct(ACCESS, old.memory_id, 1, operation_id="correct", item_id="one",
                             text=secret + " successor", mode="change", now_ms=2).status == "retired"
        repeated_forget = store.forget(ACCESS, new.memory_id, 1, operation_id="forget", item_id="one", now_ms=4)
        assert repeated_forget.status == "forgotten" and repeated_forget.replayed
        assert all(c.memory_id not in (old.memory_id, new.memory_id) for c in store.revalidate(ACCESS, candidates, now_ms=5).candidates)
        assert all(row[0] is None for row in store._db.execute("SELECT fingerprint FROM operations WHERE memory_id IN (?,?)", (old.memory_id, new.memory_id)))
        store.rebuild_fts()
        store.run_index_batch()
        assert all(c.memory_id == sibling.memory_id for c in store.recall(ACCESS, secret, now_ms=5).candidates)
    for file in tmp_path.iterdir():
        if file.is_file():
            assert secret.encode() not in file.read_bytes(), file
            assert secret.lower().encode() not in file.read_bytes(), file
            assert not any(fp.encode() in file.read_bytes() for fp in family_hashes), file
    with MemoryStore(db, embedder=SyntheticEmbedder()) as store:
        assert save(store, secret, source=source).status == "retired"
        assert store.source_exclusions(AccessScope(ACCESS.user_id, "other-character", "other-project")) == (source,)
        assert not store.source_exclusions(AccessScope("other-user", ACCESS.character_id))
        assert len(store.list_memories(ACCESS, include_history=True)) == 1


def test_scope_prefilter_before_topk_and_scope_filter_before_list_limit(tmp_path):
    embedder = SyntheticEmbedder()
    with MemoryStore(tmp_path / "memory.sqlite", embedder=embedder, semantic_threshold=.5) as store:
        for n in range(30):
            other = AccessScope(ACCESS.user_id, f"other-character-{n}", ACCESS.project_id)
            save(store, "面接の練習 interview", op=f"foreign-{n}", access=other,
                 scope=MemoryScope("character", other.user_id, other.character_id))
        wanted = save(store, "面接を練習したい", op="allowed")
        shared = save(store, "shared tea", op="shared", scope=MemoryScope("shared", ACCESS.user_id), now=999)
        project = save(store, "project tea", op="project", scope=MemoryScope("project", ACCESS.user_id, ACCESS.character_id, ACCESS.project_id))
        for _ in range(5):
            store.run_index_batch()
        found = store.recall(ACCESS, "面试练习", now_ms=2, limit=1)
        assert found.candidates[0].memory_id == wanted.memory_id
        assert found.coverage.semantic == "ready"
        assert store.list_memories(ACCESS, scope_kind="character", limit=1)[0].memory_id == wanted.memory_id
        other = AccessScope(ACCESS.user_id, "new-character", ACCESS.project_id)
        assert [m.memory_id for m in store.list_memories(other)] == [shared.memory_id]
        changed_project = replace(ACCESS, project_id="different-project")
        assert project.memory_id not in {m.memory_id for m in store.list_memories(changed_project)}
        assert not store.list_memories(replace(ACCESS, user_id="different-user"))
        with pytest.raises(MemoryValidationError, match="unauthorized_scope"):
            save(store, "bad", op="bad", scope=MemoryScope("project", ACCESS.user_id, None, ACCESS.project_id))


def test_cn_query_jp_memory_semantic_only_and_cold_degraded(tmp_path):
    with MemoryStore(tmp_path / "memory.sqlite") as store:
        saved = save(store, "週末は面接の練習をしたいです")
        assert not store.recall(ACCESS, "面试练习", now_ms=2).candidates
        store.configure_embedder(SyntheticEmbedder())
        before = store.recall(ACCESS, "面试练习", now_ms=2)
        assert before.coverage.semantic == "partial" and not before.candidates
        assert store.run_index_batch().indexed == 1
        after = store.recall(ACCESS, "面试练习", now_ms=2)
        assert after.candidates[0].memory_id == saved.memory_id
        assert after.coverage.semantic == "ready"


def test_version_rebuild_and_failed_embedding_restart_retry(tmp_path):
    class Broken(SyntheticEmbedder):
        def embed_passages(self, texts):
            raise RuntimeError("provider echoed synthetic input")
    db = tmp_path / "memory.sqlite"
    with MemoryStore(db, embedder=Broken()) as store:
        save(store, "面接の練習")
        assert store.run_index_batch().failed == 1
        assert store.status(ACCESS).failed_memories == 1
        assert store.run_index_batch().attempted == 0
        assert "provider echoed" not in str(list(store._db.execute("SELECT index_error FROM memories")))
    with MemoryStore(db, embedder=SyntheticEmbedder()) as store:
        # Failed no-version work is recoverable on restart; no durable raw job.
        assert store.run_index_batch(retry_failed=True).indexed == 1
        newer = SyntheticEmbedder()
        newer.version = "synthetic-concepts-v2"
        store.configure_embedder(newer)
        assert store.status(ACCESS).pending_memories == 1
        assert store._db.execute("SELECT count(*) FROM embeddings").fetchone()[0] == 0
        assert store.run_index_batch().indexed == 1
        assert store.status(ACCESS).semantic == "ready"


def test_late_index_cannot_resurrect_after_forget(tmp_path):
    entered, release = threading.Event(), threading.Event()
    class Paused(SyntheticEmbedder):
        def embed_passages(self, texts):
            entered.set()
            assert release.wait(5)
            return super().embed_passages(texts)
    with MemoryStore(tmp_path / "memory.sqlite", embedder=Paused()) as store:
        old = save(store)
        results = []
        worker = threading.Thread(target=lambda: results.append(store.run_index_batch()))
        worker.start()
        assert entered.wait(5)
        assert store.recall(ACCESS, "coffee", now_ms=2).coverage.semantic == "busy"
        store.forget(ACCESS, old.memory_id, 1, operation_id="forget", item_id="one", now_ms=3)
        release.set()
        worker.join(5)
        assert not worker.is_alive()
        assert results[0].stale == 1
        assert store._db.execute("SELECT count(*) FROM embeddings").fetchone()[0] == 0
        assert not store.recall(ACCESS, "coffee", now_ms=4).candidates


def test_late_index_cannot_replace_corrected_value(tmp_path):
    class Correcting(SyntheticEmbedder):
        def embed_passages(self, texts):
            if not hasattr(self, "done"):
                self.done = True
                store.correct(ACCESS, old.memory_id, 1, operation_id="correct", item_id="one",
                              text="tea", mode="error", now_ms=3)
            return super().embed_passages(texts)
    with MemoryStore(tmp_path / "memory.sqlite", embedder=Correcting()) as store:
        old = save(store)
        assert store.run_index_batch().stale == 1
        assert store.run_index_batch().indexed == 1
        assert {r[0] for r in store._db.execute("SELECT memory_id FROM embeddings")} != {old.memory_id}


def test_no_silent_truncation_explicit_chunk_budget_and_scan_coverage(tmp_path):
    class Truncates(SyntheticEmbedder):
        def split_passage(self, text):
            return [text[:5]]
    with MemoryStore(tmp_path / "memory.sqlite", embedder=Truncates()) as store:
        save(store, "a longer explicit value")
        assert store.run_index_batch().failed == 1
        assert not store._db.execute("SELECT * FROM embeddings").fetchall()
        store.configure_embedder(SyntheticEmbedder())
        store.run_index_batch(retry_failed=True)
        save(store, "x" * 200, op="long")
        assert store.run_index_batch(max_chunks=1).failed == 1
        assert store.detail(ACCESS, store.list_memories(ACCESS)[0].memory_id).memory.text
    with MemoryStore(tmp_path / "memory.sqlite", embedder=SyntheticEmbedder(), scan_timeout_ms=0) as store:
        store.run_index_batch(retry_failed=True)
        result = store.recall(ACCESS, "synthetic-query", now_ms=4)
        assert result.coverage.scan_limited
        assert result.coverage.semantic == "partial"


def test_revalidation_uses_database_content_and_budget(tmp_path):
    with MemoryStore(tmp_path / "memory.sqlite") as store:
        save(store)
        candidate = store.recall(ACCESS, "coffee", now_ms=2).candidates[0]
        forged = replace(candidate, text="caller cannot replace authority", scope=MemoryScope("shared", ACCESS.user_id))
        assert store.revalidate(ACCESS, [forged], now_ms=3).candidates[0] == candidate
        bounded = store.revalidate(ACCESS, [candidate], now_ms=3, max_chars=1)
        assert not bounded.candidates and bounded.coverage.budget_omitted == 1
        assert not store.revalidate(replace(ACCESS, character_id="foreign"), [candidate], now_ms=3).candidates


def test_exclusion_overlap_and_revision_are_not_reinterpreted(tmp_path):
    source = SourceSpan("synthetic", "record+projection-v1", 1, 0, 5)
    with MemoryStore(tmp_path / "memory.sqlite") as store:
        old = save(store, source=source)
        store.forget(ACCESS, old.memory_id, 1, operation_id="forget", item_id="one", now_ms=2)
        for blocked in (source, replace(source, revision=2), replace(source, start_cp=None, end_cp=None)):
            with pytest.raises(MemoryValidationError, match="excluded_source"):
                save(store, "new content", op="new", source=blocked)
        save(store, "unrelated span", op="unrelated", source=replace(source, start_cp=10, end_cp=15))


def test_cleanup_pending_recovers_after_restart(tmp_path, monkeypatch):
    db = tmp_path / "memory.sqlite"
    store = MemoryStore(db)
    old = save(store)
    real_cleanup = store.cleanup
    monkeypatch.setattr(store, "cleanup", lambda: False)
    result = store.forget(ACCESS, old.memory_id, 1, operation_id="forget", item_id="one", now_ms=3)
    assert result.cleanup_pending and store.status(ACCESS).cleanup_pending
    store.close()
    with MemoryStore(db) as restarted:
        assert not restarted.status(ACCESS).cleanup_pending
        assert not restarted.list_memories(ACCESS)


def test_fts_query_is_literal_and_cjk_normalized(tmp_path):
    with MemoryStore(tmp_path / "memory.sqlite") as store:
        save(store, "我喜欢咖啡和 Python")
        assert store.recall(ACCESS, "咖啡", now_ms=2).candidates
        assert store.recall(ACCESS, '" OR * NEAR(foo)', now_ms=2).coverage.semantic == "unavailable"


def test_one_managed_owner_and_live_replay_scope(tmp_path):
    db = tmp_path / "memory.sqlite"
    with MemoryStore(db) as store:
        save(store)
        with pytest.raises(MemoryConflict, match="store_already_owned"):
            MemoryStore(db)
        with pytest.raises(MemoryNotFound):
            save(store, access=replace(ACCESS, character_id="other"), scope=replace(SCOPE, character_id="other"))
    with MemoryStore(db) as reopened:
        assert len(reopened.list_memories(ACCESS)) == 1


def test_overlap_preview_requires_exact_confirmation_and_preserves_disjoint(tmp_path):
    source = SourceSpan("synthetic", "record+projection-v1", 1, 0, 8)
    with MemoryStore(tmp_path / "memory.sqlite") as store:
        chosen = save(store, "chosen fact", source=source)
        linked = save(store, "independent linked fact", item="two", source=replace(source, start_cp=4, end_cp=12))
        untouched = save(store, "disjoint independent fact", item="three", source=replace(source, start_cp=20, end_cp=30))
        preview = store.preview_forget(ACCESS, chosen.memory_id, 1)
        assert {t.memory_id for t in preview.targets} == {chosen.memory_id, linked.memory_id}
        with pytest.raises(MemoryConflict, match="forget_confirmation_required"):
            store.forget(ACCESS, chosen.memory_id, 1, operation_id="forget", item_id="one", now_ms=2)
        with pytest.raises(MemoryConflict, match="forget_preview_stale"):
            store.forget(ACCESS, chosen.memory_id, 1, operation_id="forget", item_id="one", now_ms=2,
                         confirmed_targets=preview.targets[:1])
        assert len(store.list_memories(ACCESS)) == 3
        store.forget(ACCESS, chosen.memory_id, 1, operation_id="forget", item_id="one", now_ms=2,
                     confirmed_targets=preview.targets)
        assert [m.memory_id for m in store.list_memories(ACCESS)] == [untouched.memory_id]
        assert save(store, "independent linked fact", item="two", source=replace(source, start_cp=4, end_cp=12)).status == "retired"


def test_new_overlap_or_corrected_preview_conflicts_and_foreign_link_fails_closed(tmp_path):
    source = SourceSpan("synthetic", "record+projection-v1", 1)
    with MemoryStore(tmp_path / "memory.sqlite") as store:
        chosen = save(store, "chosen", source=source)
        preview = store.preview_forget(ACCESS, chosen.memory_id, 1)
        second = save(store, "later linked", item="two", source=source)
        with pytest.raises(MemoryConflict, match="forget_preview_stale"):
            store.forget(ACCESS, chosen.memory_id, 1, operation_id="forget", item_id="one", now_ms=2,
                         confirmed_targets=preview.targets)
        preview = store.preview_forget(ACCESS, chosen.memory_id, 1)
        store.correct(ACCESS, second.memory_id, 1, operation_id="correct", item_id="two", text="new linked",
                      mode="change", now_ms=3)
        with pytest.raises(MemoryConflict, match="forget_preview_stale"):
            store.forget(ACCESS, chosen.memory_id, 1, operation_id="forget", item_id="one", now_ms=4,
                         confirmed_targets=preview.targets)
        other = replace(ACCESS, character_id="other")
        save(store, "unavailable scope fact", op="other", access=other, scope=replace(SCOPE, character_id="other"), source=source)
        with pytest.raises(MemoryConflict, match="forget_linked_scope_unavailable"):
            store.preview_forget(ACCESS, chosen.memory_id, 1)
        assert len(store.list_memories(ACCESS)) == 2


def test_checkpoint_busy_keeps_pending_until_recovered(tmp_path):
    db = tmp_path / "memory.sqlite"
    with MemoryStore(db) as store:
        old = save(store)
        reader = sqlite3.connect(db)
        reader.execute("BEGIN")
        reader.execute("SELECT * FROM memories").fetchall()
        try:
            result = store.forget(ACCESS, old.memory_id, 1, operation_id="forget", item_id="one", now_ms=2)
            assert result.cleanup_pending
            assert not store.list_memories(ACCESS)
        finally:
            reader.close()
        assert store.cleanup()
        assert not store.status(ACCESS).cleanup_pending


def test_query_failure_and_threshold_coverage(tmp_path):
    class BrokenQuery(SyntheticEmbedder):
        def embed_query(self, query):
            raise ValueError("synthetic provider echo")
    with MemoryStore(tmp_path / "memory.sqlite", embedder=BrokenQuery(), semantic_threshold=.9) as store:
        save(store)
        store.run_index_batch()
        result = store.recall(ACCESS, "coffee", now_ms=2)
        assert result.candidates and result.coverage.semantic == "failed"
        assert result.coverage.semantic_threshold == .9


def test_keyset_pages_reach_older_memories_and_filter_before_paging(tmp_path):
    with MemoryStore(tmp_path / "memory.sqlite") as store:
        expected = set()
        # More than the default page, with equal timestamps across page edges.
        for n in range(113):
            result = save(store, f"synthetic preference {n}", op=f"page-{n}", now=n // 30)
            expected.add(result.memory_id)
        shared = save(store, "shared entry", op="shared", scope=MemoryScope("shared", ACCESS.user_id), now=999)
        other = replace(ACCESS, character_id="other")
        for n in range(5):
            save(store, "foreign entry", op=f"foreign-{n}", access=other,
                 scope=replace(SCOPE, character_id="other"), now=1000)
        assert len(store.list_memories(ACCESS, scope_kind="character")) == 100
        seen = []
        cursor = None
        while True:
            page = store.list_memories(ACCESS, scope_kind="character", limit=7, before=cursor)
            if not page:
                break
            seen.extend(page)
            cursor = [page[-1].updated_at_ms, page[-1].memory_id]
        assert len(seen) == len(expected) and {m.memory_id for m in seen} == expected
        assert seen == sorted(seen, key=lambda m: (-m.updated_at_ms,m.memory_id))
        assert shared.memory_id not in {m.memory_id for m in seen}
        # Old entries remain directly manageable after reaching them by cursor.
        oldest = seen[-1]
        assert store.detail(ACCESS, oldest.memory_id).memory == oldest
        corrected = store.correct(ACCESS, oldest.memory_id, oldest.row_version,
                                  operation_id="old-correct", item_id="one",
                                  text="corrected old entry", mode="change", now_ms=2000)
        store.forget(ACCESS, corrected.memory_id, 1, operation_id="old-forget", item_id="one", now_ms=2001)
        with pytest.raises(MemoryNotFound):
            store.detail(ACCESS, oldest.memory_id)
        assert store.list_memories(ACCESS, limit=1)[0].memory_id == shared.memory_id


@pytest.mark.parametrize("cursor", [[], [1], [1,"id",2], "1,id", {"time":1},
                                    [-1,"id"], [2**63,"id"], [True,"id"],
                                    ["1","id"], [1,None], [1," "], [1,"x"*2049]])
def test_invalid_list_cursor_rejected(tmp_path, cursor):
    with MemoryStore(tmp_path / "memory.sqlite") as store:
        with pytest.raises(MemoryValidationError, match="invalid_list_cursor"):
            store.list_memories(ACCESS, before=cursor)


@pytest.mark.parametrize("mode,reason", [("change","preference_changed"), ("error","corrected_by_user")])
def test_correction_source_retirement_is_derived_scoped_and_separate_from_forget(tmp_path, mode, reason):
    source = SourceSpan("synthetic", "record+projection-v1", 1, 0, 8)
    unrelated_source = replace(source, start_cp=20, end_cp=30)
    db = tmp_path / "memory.sqlite"
    with MemoryStore(db) as store:
        original = save(store, "coffee", source=source)
        unrelated = save(store, "unrelated fact", item="two", source=unrelated_source)
        assert not store.source_retirements(ACCESS)
        successor = store.correct(ACCESS, original.memory_id, 1, operation_id="correct", item_id="one",
                                  text="tea", mode=mode, now_ms=2)
        expected = (SourceRetirement(source,reason),)
        assert store.source_retirements(ACCESS) == expected
        assert store.source_retirements(replace(ACCESS, character_id="other", project_id="other")) == expected
        assert not store.source_retirements(replace(ACCESS, user_id="other-user"))
        assert not store.source_exclusions(ACCESS)
        assert store.detail(ACCESS, unrelated.memory_id).memory.source == unrelated_source
        assert store.detail(ACCESS, original.memory_id).memory.status_reason == reason
        # This view is computed after restart from the same lifecycle/origin rows.
    with MemoryStore(db) as store:
        assert store.source_retirements(ACCESS) == expected
        store.forget(ACCESS, successor.memory_id, 1, operation_id="forget", item_id="one", now_ms=3)
        assert not store.source_retirements(ACCESS)
        assert store.source_exclusions(ACCESS) == (source,)
        assert store.detail(ACCESS, unrelated.memory_id).memory.source == unrelated_source


def test_regular_owner_checkpoint_recycles_sustained_wal(tmp_path):
    db = tmp_path / "memory.sqlite"
    with MemoryStore(db) as store:
        assert store._db.execute("PRAGMA synchronous").fetchone()[0] == 2
        assert store._db.execute("PRAGMA wal_autocheckpoint").fetchone()[0] == 256
        sizes = []
        for n in range(600):
            save(store, "synthetic sustained WAL entry " + str(n), op=f"wal-{n}")
            if n in (199, 399, 599):
                sizes.append(Path(str(db) + "-wal").stat().st_size)
        # Many more committed pages than the threshold must reuse the WAL,
        # without requiring close/forget/manual cleanup to make progress.
        assert max(sizes) < 2 * 1024 * 1024
        assert sizes[-1] <= sizes[0] + 128 * 1024
        assert len(store.list_memories(ACCESS, limit=1000)) == 600


def test_forget_purges_managed_bytes_without_full_vacuum(tmp_path):
    db = tmp_path / "memory.sqlite"
    secret = "SyntheticPurgeNoVacuum987654321"
    with MemoryStore(db, embedder=SyntheticEmbedder()) as store:
        old = save(store, secret)
        store.run_index_batch()
        statements = []
        store._db.set_trace_callback(statements.append)
        result = store.forget(ACCESS, old.memory_id, 1, operation_id="purge", item_id="one", now_ms=2)
        assert not result.cleanup_pending
        assert not any(s.lstrip().upper().startswith("VACUUM") for s in statements)
        assert not store._db.execute("SELECT * FROM embeddings").fetchall()
        assert not store._db.execute("SELECT * FROM search_documents").fetchall()
        for path in tmp_path.iterdir():
            if path.is_file() and path.suffix != ".owner":
                assert secret.encode() not in path.read_bytes()
                assert secret.lower().encode() not in path.read_bytes()


def test_query_takes_next_small_embedding_unit_and_late_index_stays_safe(tmp_path):
    entered, release = threading.Event(), threading.Event()
    calls = []

    class FairEmbedder(SyntheticEmbedder):
        blocking = False

        def embed_passages(self, texts):
            assert len(texts) == 1
            calls.append("passage")
            if self.blocking and not entered.is_set():
                entered.set()
                assert release.wait(5)
            return super().embed_passages(texts)

        def embed_query(self, query):
            calls.append("query")
            return super().embed_query(query)

    embedder = FairEmbedder()
    with MemoryStore(tmp_path / "memory.sqlite", embedder=embedder) as store:
        wanted = save(store, "coffee")
        store.run_index_batch()
        embedder.blocking = True
        pending = save(store, "late indexing text " * 12, op="late")
        indexed, recalled = [], []
        indexer = threading.Thread(target=lambda: indexed.append(store.run_index_batch()))
        indexer.start()
        assert entered.wait(5)
        query = threading.Thread(target=lambda: recalled.append(store.recall(ACCESS, "coffee", now_ms=3)))
        query.start()
        deadline = time.monotonic() + 2
        while not store._embedding_lock._queries and time.monotonic() < deadline:
            time.sleep(.001)
        assert store._embedding_lock._queries == 1
        store.forget(ACCESS, pending.memory_id, 1, operation_id="forget-late", item_id="one", now_ms=4)
        release.set()
        query.join(5)
        indexer.join(5)
        assert not query.is_alive() and not indexer.is_alive()
        assert recalled[0].coverage.semantic != "busy"
        assert wanted.memory_id in {c.memory_id for c in recalled[0].candidates}
        assert calls[1:3] == ["passage", "query"]
        assert indexed[0].stale == 1


def test_raw_query_is_prepared_and_relevance_evidence_survives_revalidation(tmp_path):
    class Prepared(SyntheticEmbedder):
        def prepare_query(self, query, *, context=()):
            assert query == "code/path.py::value;" * 100
            assert context == ("optional recent input",)
            return "面试"

        def embed_query(self, query):
            assert query == "面试"
            return super().embed_query(query)

    with MemoryStore(tmp_path / "memory.sqlite", embedder=Prepared()) as store:
        saved = save(store, "日本語の面接を練習したい")
        store.run_index_batch()
        result = store.recall(ACCESS, "code/path.py::value;" * 100, now_ms=2,
                              recent_context=("optional recent input",))
        candidate = result.candidates[0]
        assert candidate.memory_id == saved.memory_id
        assert candidate.semantic_score == pytest.approx(1.0)
        assert not candidate.lexical_match
        assert store.revalidate(ACCESS, result.candidates, now_ms=3).candidates == result.candidates


@pytest.mark.parametrize("max_chars", [4096, len("面试 distractor-0")])
def test_request_admission_precedes_final_item_and_payload_budgets(tmp_path, max_chars):
    class Distractors(SyntheticEmbedder):
        def _vector(self, text):
            if "distractor" in text:
                return [.7, .714142842854285, 0]
            return [1, 0, 0]

    with MemoryStore(tmp_path / "memory.sqlite", embedder=Distractors()) as store:
        wanted = save(store, "面接の練習")
        for n in range(5):
            save(store, f"面试 distractor-{n}", op=f"distractor-{n}")
        store.run_index_batch()
        raw = store.recall(ACCESS, "面试", now_ms=2, limit=4, max_chars=max_chars)
        assert raw.candidates and wanted.memory_id not in {c.memory_id for c in raw.candidates}
        assert all(c.lexical_match and c.semantic_score < .84 for c in raw.candidates)
        admitted = store.recall(ACCESS, "面试", now_ms=2, limit=4, max_chars=max_chars,
                                minimum_semantic_score=.84)
        assert [c.memory_id for c in admitted.candidates] == [wanted.memory_id]
        assert admitted.candidates[0].semantic_score == pytest.approx(1)
        assert not admitted.candidates[0].lexical_match


def test_request_admission_requires_semantic_evidence_and_keeps_constructor_floor(tmp_path):
    with MemoryStore(tmp_path / "memory.sqlite") as store:
        save(store)
        assert store.recall(ACCESS, "coffee", now_ms=2).candidates
        assert not store.recall(ACCESS, "coffee", now_ms=2, minimum_semantic_score=.84).candidates
        with pytest.raises(MemoryValidationError, match="invalid_recall_options"):
            store.recall(ACCESS, "coffee", now_ms=2, minimum_semantic_score=float("nan"))
        store.configure_embedder(SyntheticEmbedder())
        store.run_index_batch()
        assert store.recall(ACCESS, "coffee", now_ms=2, minimum_semantic_score=.84).candidates
    # A lower per-request floor does not restore vectors excluded by the
    # explicit constructor floor; neither option is a default relevance policy.
    class BelowFloor(SyntheticEmbedder):
        def embed_query(self, query):
            return [0, .4358898943540673, .9]

    with MemoryStore(tmp_path / "memory.sqlite", embedder=BelowFloor(), semantic_threshold=.95) as store:
        store.run_index_batch()
        assert store.recall(ACCESS, "coffee", now_ms=3).candidates[0].lexical_match
        assert not store.recall(ACCESS, "coffee", now_ms=3, minimum_semantic_score=.84).candidates


def test_prepare_snapshot_and_operation_recovery_preserve_receipt_semantics(tmp_path):
    db = tmp_path / "memory.sqlite"
    source = SourceSpan("synthetic", "record", 1, 2, 9)
    with MemoryStore(db) as store:
        saved = save(store, source=source)
        prepare = store.prepare_mutation(ACCESS, saved.memory_id, 1, operation_id="correct", item_id="one", kind="correct")
        assert prepare.source_spans == (source,) and prepare.memory_ids == (saved.memory_id,)
        assert prepare.replay is None
        assert store.operation_status(ACCESS, operation_id="correct", item_id="one") is None
        new = store.correct(ACCESS, saved.memory_id, 1, operation_id="correct", item_id="one", text="tea", mode="change", now_ms=2)
        receipt = store.operation_status(ACCESS, operation_id="remember", item_id="one")
        assert receipt.row_version == 1
        assert store.detail(ACCESS, saved.memory_id).memory.row_version == 2
        policy = store.source_policy(ACCESS)
        assert policy.retirements == (SourceRetirement(source, "preference_changed"),)
        assert not policy.exclusions
        assert policy.change_seq == store.status(ACCESS).change_seq
        with pytest.raises(MemoryNotFound):
            store.operation_status(replace(ACCESS, character_id="foreign"), operation_id="remember", item_id="one")
        prepare = store.prepare_mutation(ACCESS, new.memory_id, 1, operation_id="forget", item_id="one", kind="forget")
        assert prepare.source_spans == (source,) and prepare.memory_ids == (new.memory_id,)
        store.forget(ACCESS, new.memory_id, 1, operation_id="forget", item_id="one", now_ms=3)
    with MemoryStore(db) as store:
        result = store.operation_status(ACCESS, operation_id="forget", item_id="one")
        assert result.status == "forgotten" and result.replayed
        prepared_replay = store.prepare_mutation(ACCESS, new.memory_id, 1, operation_id="forget", item_id="one", kind="forget")
        assert prepared_replay.replay == result and not prepared_replay.source_spans
        assert store.operation_status(ACCESS, operation_id="remember", item_id="one").status == "retired"
        with pytest.raises(MemoryConflict, match="operation_key_reused"):
            save(store, "different action", op="forget")
        # The existing v1 encoding is interpreted intentionally, without relying
        # on a fresh schema or retaining forgotten input fingerprints.
        store._db.execute("UPDATE operations SET outcome='retired' WHERE operation_kind='forget'")
        assert store.operation_status(ACCESS, operation_id="forget", item_id="one").status == "forgotten"
        assert store.source_policy(ACCESS).exclusions == (source,)
