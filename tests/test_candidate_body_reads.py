from schema19_test_support import historical_rows, schema19_rows, reconstruct_historical
"""Exact pending-body ancestry, with preservation on both sides of each boundary."""
from dataclasses import asdict, replace
from pathlib import Path
import hashlib
import json
import os
import sqlite3
import subprocess
import sys

import pytest

from eidema import (AccessScope, CandidateDraft, CandidateReference, Candidates,
    EvidenceQuote, Maintenance, MemoryConflict, MemoryNotFound, MemoryScope,
    MemoryStore, MemoryValidationError, OutputReadSet, RecallReference, SourceSpan,
    BudgetWindow, ExecutorLimits, FormationExecutor, PreparedCall, ProviderResult, Usage)
from test_evidence_delivery import Harness, A, S, h


ERRORS = (MemoryConflict, MemoryNotFound, MemoryValidationError)


def proposal(h):
    a = h.feed("a", text="blue bag; independent suffix")
    b = h.feed("b", text="password amber")
    task = h.m.prepare(A, "stream", "pipeline")
    attempt = h.m.reserve_attempt(A, task.task_id, reservation_key="one", window_id="budget", reserved=Usage(1,1,1), now_ms=1).attempt
    ref = h.c.commit(A, attempt.attempt_id, [CandidateDraft("one", "blue bag password amber", "hypothesis",
        (EvidenceQuote(a, "blue bag"),))], canonical_texts={item.source: h.texts[item.source] for item in task.inputs}, now_ms=2).candidates[0]
    return a, b, ref


def consume(h, key, ref, **reads):
    captured = h.store.capture_read_set(A, candidates=(ref,), review_pending=True, now_ms=3, **reads)
    source = SourceSpan("outputs", key, 1)
    h.store.register_output_use(A, captured, source=source, now_ms=3, review_pending=True)
    return source, captured


def valid(h, output):
    assert h.store.capture_read_set(A, outputs=(output,), now_ms=20).outputs == (output,)


def unavailable(h, output):
    with pytest.raises(ERRORS):
        h.store.capture_read_set(A, outputs=(output,), now_ms=20)


def test_body_edge_is_exact_and_source_only_delivery_remains_distinct(h):
    a, b, ref = proposal(h)
    delivery = h.assemble([ref], review_pending=True)
    assert delivery.read_set == OutputReadSet(sources=(h.pin(a),))
    saved = h.saved()
    root, reads = consume(h, "body", ref, sources=delivery.read_set.sources, memories=(saved,))
    raw, raw_reads = h.output("raw-a", sources=delivery.read_set.sources)
    unrelated, _ = h.output("unrelated", memories=(saved,))
    child, _ = h.output("child", outputs=(root,))
    assert reads.candidates == (ref,) and reads.sources == (h.pin(a),)
    assert not raw_reads.candidates and b not in [s.source for s in reads.sources]
    assert h.store._output_direct_reads(A.user_id, root) == reads
    assert [r[1] for r in h.store._db.execute("PRAGMA table_info(output_candidate_reads)")] == [
        "user_id", "namespace", "record_key", "revision", "candidate_id", "row_version"]
    h.c.exclude_sources(A, "stream", [b])
    assert h.c.detail(A, ref.candidate_id).state == "invalidated"
    unavailable(h, root)
    unavailable(h, child)
    valid(h, raw)
    valid(h, unrelated)
    assert h.store.detail(A, saved.memory_id).memory.text == "independent explicit"


def test_independently_formed_candidate_and_output_survive(h):
    independent = h.feed("independent", text="independent")
    c = h.form([CandidateDraft("independent", "independent", "fact", (EvidenceQuote(independent, "independent"),))])[0]
    branch, _ = consume(h, "independent", CandidateReference(c.candidate_id, 1))
    a, b, ref = proposal(h)
    root, _ = consume(h, "target", ref)
    h.c.exclude_sources(A, "stream", [b])
    unavailable(h, root)
    valid(h, branch)
    assert h.c.detail(A, c.candidate_id).text == "independent"


@pytest.mark.parametrize("change", ["evidence", "unquoted", "disjoint", "withdraw", "policy", "purpose", "lookup"])
def test_ordinary_retirement_and_privacy_keep_their_existing_scope(h, change):
    a, b, ref = proposal(h)
    output, _ = consume(h, "body", ref)
    if change == "evidence": h.feed("a", revision=2)
    elif change == "unquoted": h.feed("b", revision=2)
    elif change == "disjoint":
        saved = h.saved(source=replace(a, start_cp=10, end_cp=20))
        h.store.correct(A, saved.memory_id, 1, operation_id="correct", item_id="one", text="new", mode="error", now_ms=4)
    elif change == "withdraw": h.feed(b, action="withdraw", formation=False, lookup=False)
    elif change == "policy": h.feed(b, policy="new")
    elif change == "purpose": h.feed(b, mask=0)
    else: h.feed(a, lookup=False)
    if change in ("unquoted", "disjoint", "purpose", "lookup"):
        assert h.c.detail(A, ref.candidate_id).state == "pending"
        valid(h, output)
    else:
        assert h.c.detail(A, ref.candidate_id).state == "invalidated"
        unavailable(h, output)


@pytest.mark.parametrize("decision", ["reject", "accept", "publish"])
def test_review_closes_old_version_without_rebinding_to_new_memory(h, decision):
    a, b, ref = proposal(h)
    output, reads = consume(h, "old", ref)
    child, _ = h.output("child", outputs=(output,))
    if decision == "publish":
        auth = h.c.register_derived_policy(A, "stream", policy_id="p", policy_version="1", pipeline_version="pipeline")
        auth = h.c.set_derived_policy_enabled(A, auth.authorization_id, auth.generation, enabled=True)
        result = h.c.publish_derived(A, ref.candidate_id, 1, authorization_id=auth.authorization_id,
            expected_generation=auth.generation, operation_id="review", item_id="one", memory_kind="fact", uses=("lookup",), now_ms=4)
    else:
        result = getattr(h.c, decision)(A, ref.candidate_id, 1, operation_id="review", item_id="one", now_ms=4,
            **({"memory_kind": "fact"} if decision == "accept" else {}))
    unavailable(h, output)
    unavailable(h, child)
    with pytest.raises(ERRORS):
        h.store.register_output_use(A, reads, source=SourceSpan("outputs", "late", 1), review_pending=True, now_ms=5)
    if result.memory_id:
        memory = RecallReference(result.memory_id, result.row_version)
        fresh, _ = h.output("fresh-memory", memories=(memory,))
        valid(h, fresh)
        assert h.store.detail(A, memory.memory_id).memory.text == "blue bag password amber"
    h.c.exclude_sources(A, "stream", [b])
    assert {output, child} <= set(h.store.source_exclusions(A))
    if result.memory_id:
        if decision == "accept":
            valid(h, fresh)
            assert h.store.detail(A, memory.memory_id).memory.text == "blue bag password amber"
        else:
            unavailable(h, fresh)
            assert h.store.detail(A, memory.memory_id).memory.text is None
    # Re-review replay does not resurrect a retired body edge.
    if decision != "publish":
        assert getattr(h.c, decision)(A, ref.candidate_id, 1, operation_id="review", item_id="one", now_ms=6,
            **({"memory_kind": "fact"} if decision == "accept" else {})).replayed
    unavailable(h, output)


def test_direct_review_is_explicit_but_lookup_history_does_not_reconsent(h):
    a, b, ref = proposal(h)
    for review, purpose in ((False, "lookup"), (True, "ordinary")):
        with pytest.raises(MemoryValidationError, match="pending_requires_lookup_review"):
            h.store.capture_read_set(A, candidates=(ref,), review_pending=review, purpose=purpose, now_ms=3)
    with pytest.raises(MemoryValidationError, match="pending_requires_lookup_review"):
        h.store.register_output_use(A, OutputReadSet(candidates=(ref,)), source=SourceSpan("out", "no-review", 1), now_ms=3)
    root, _ = consume(h, "review", ref)
    child, _ = h.output("lookup-history", outputs=(root,))
    valid(h, child)
    for output in (root, child):
        with pytest.raises(MemoryConflict, match="candidate_read_set_lookup_only"):
            h.store.capture_read_set(A, outputs=(output,), purpose="ordinary", now_ms=4)
        with pytest.raises(MemoryConflict, match="unified_read_set_required"):
            h.store.recall_use_dependencies(A, (output,), now_ms=4)


@pytest.mark.parametrize("access", [replace(A, user_id="foreign"), replace(A, character_id="foreign"), replace(A, project_id="foreign")])
def test_foreign_candidate_scope_and_history_are_rejected(h, access):
    h.m.register_stream(A, "project-stream", MemoryScope("project", A.user_id, A.character_id, A.project_id))
    source = h.feed("project", stream="project-stream", scope=MemoryScope("project", A.user_id, A.character_id, A.project_id))
    task = h.m.prepare(A, "project-stream", "pipeline")
    attempt = h.m.reserve_attempt(A, task.task_id, reservation_key="one", window_id="budget", reserved=Usage(1,1,1), now_ms=1).attempt
    ref = h.c.commit(A, attempt.attempt_id, [CandidateDraft("one", "project", "fact", (EvidenceQuote(source, "source"),))], canonical_texts=h.texts, now_ms=2).candidates[0]
    root, _ = consume(h, "project-body", ref)
    with pytest.raises(ERRORS): h.store.capture_read_set(access, candidates=(ref,), review_pending=True, now_ms=3)
    if access.user_id == A.user_id:
        with pytest.raises(ERRORS): h.store.capture_read_set(access, outputs=(root,), now_ms=3)
    else:
        assert not h.store.capture_read_set(access, outputs=(root,), now_ms=3).outputs


def test_candidate_history_cannot_expand_scope_or_publish_ordinary(h):
    a, b, ref = proposal(h)
    root, _ = consume(h, "root", ref)
    shared = MemoryScope("shared", A.user_id)
    h.feed(root, stream="wide", scope=shared, text="history", mask=3)
    with pytest.raises(ERRORS): h.m.lookup_input(A, "wide", root)
    with pytest.raises(ERRORS): h.m.prepare(A, "wide", "wide-pipeline")


def test_same_scope_history_formation_preserves_lookup_and_blocks_ordinary_publication(h):
    a, b, ref = proposal(h)
    root, _ = consume(h, "root", ref)
    h.feed(root, text="history", mask=3)
    candidate = h.form([CandidateDraft("child", "formed history", "fact", (EvidenceQuote(root, "history"),))], pipeline="child-pipeline")[0]
    auth = h.c.register_derived_policy(A, "stream", policy_id="p", policy_version="1", pipeline_version="child-pipeline")
    auth = h.c.set_derived_policy_enabled(A, auth.authorization_id, auth.generation, enabled=True)
    with pytest.raises(MemoryConflict, match="candidate_read_set_lookup_only"):
        h.c.publish_derived(A, candidate.candidate_id, 1, authorization_id=auth.authorization_id,
            expected_generation=auth.generation, operation_id="ordinary", item_id="one", memory_kind="fact", uses=("ordinary",), now_ms=4)
    result = h.c.publish_derived(A, candidate.candidate_id, 1, authorization_id=auth.authorization_id,
        expected_generation=auth.generation, operation_id="lookup", item_id="one", memory_kind="fact", uses=("lookup",), now_ms=4)
    ordinary_task = h.m.prepare(A, "stream", "ordinary-filter", target_uses=("ordinary",))
    assert root not in [item.source for item in ordinary_task.inputs]
    memory = RecallReference(result.memory_id, 1)
    memory_output, _ = h.output("formed-memory", memories=(memory,))
    h.c.exclude_sources(A, "stream", [b])
    unavailable(h, memory_output)
    assert h.store.detail(A, memory.memory_id).memory.text is None


@pytest.mark.parametrize("bad", [None, "candidate", RecallReference("wrong-kind", 1), CandidateReference("", 1), CandidateReference("id", 0), CandidateReference("id", True)])
def test_malformed_candidate_references(h, bad):
    with pytest.raises(MemoryValidationError):
        h.store.capture_read_set(A, candidates=(bad,), review_pending=True, now_ms=3)


def test_dedup_conflict_stale_capture_and_race_are_atomic(h):
    a, b, ref = proposal(h)
    output, reads = consume(h, "exact", ref)
    assert h.store.capture_read_set(A, candidates=(ref, ref), review_pending=True, now_ms=3).candidates == (ref,)
    with pytest.raises(MemoryConflict, match="stale_candidate_reference"):
        h.store.capture_read_set(A, candidates=(ref, replace(ref, row_version=2)), review_pending=True, now_ms=3)
    with pytest.raises(MemoryConflict, match="stale_candidate_reference"):
        h.store.capture_read_set(A, candidates=(replace(ref, row_version=2),), review_pending=True, now_ms=3)
    before = h.store.source_policy(A).change_seq
    h.store.register_output_use(A, reads, source=output, review_pending=True, now_ms=4)
    assert h.store.source_policy(A).change_seq == before
    with pytest.raises(MemoryConflict, match="reused"):
        h.store.register_output_use(A, OutputReadSet(memories=(h.saved(),)), source=output, now_ms=4)
    h.c.reject(A, ref.candidate_id, 1, operation_id="reject", item_id="one", now_ms=4)
    late = SourceSpan("outputs", "late", 1)
    with pytest.raises(MemoryConflict, match="stale_candidate_reference"):
        h.store.register_output_use(A, reads, source=late, review_pending=True, now_ms=5)
    assert not h.store._known_output(A.user_id, late)


def test_future_candidate_version_change_never_rebinds_old_consumers(h):
    a, b, ref = proposal(h)
    root, reads = consume(h, "old-version", ref)
    child, _ = h.output("child", outputs=(root,))
    # Synthetic future version transition: no current public API edits a body.
    # The exact-version contract must still fail closed without a new guard.
    h.store._db.execute("UPDATE candidates SET row_version=row_version+1 WHERE candidate_id=?", (ref.candidate_id,))
    unavailable(h, root)
    unavailable(h, child)
    with pytest.raises(MemoryConflict, match="stale_candidate_reference"):
        h.store.register_output_use(A, reads, source=SourceSpan("outputs", "late", 1), review_pending=True, now_ms=4)
    fresh, _ = consume(h, "new-version", replace(ref, row_version=2))
    valid(h, fresh)
    h.c.exclude_sources(A, "stream", [b])
    assert {root, child, fresh} <= set(h.store.source_exclusions(A))


def test_mid_write_rolls_back_every_edge_type(h):
    a, b, ref = proposal(h)
    memory = h.saved()
    parent, _ = h.output("parent", memories=(memory,))
    reads = h.store.capture_read_set(A, memories=(memory,), sources=(h.pin(a),), outputs=(parent,),
        candidates=(ref,), review_pending=True, now_ms=3)
    before = {t: list(h.store._db.execute("SELECT * FROM " + t)) for t in (
        "output_bindings", "recall_uses", "output_source_reads", "output_parent_reads", "output_candidate_reads")}
    h.store._db.execute("CREATE TRIGGER fail_body BEFORE INSERT ON output_candidate_reads BEGIN SELECT RAISE(ABORT,'synthetic'); END")
    with pytest.raises(sqlite3.DatabaseError):
        h.store.register_output_use(A, reads, source=SourceSpan("out", "rollback", 1), review_pending=True, now_ms=3)
    for table, rows in before.items(): assert list(h.store._db.execute("SELECT * FROM " + table)) == rows


def test_current_and_privacy_only_paths_to_same_ancestor_are_both_checked(h):
    a, b, ref = proposal(h)
    root, _ = consume(h, "root", ref)
    h.feed(root, text="history")
    independent = h.feed("independent", text="independent")
    candidates = h.form([
        CandidateDraft("loose", "independent", "fact", (EvidenceQuote(independent, "independent"),)),
        CandidateDraft("strict", "history", "fact", (EvidenceQuote(root, "history"),))], pipeline="next")
    refs = {c.item_key: CandidateReference(c.candidate_id, 1) for c in candidates}
    loose, _ = consume(h, "loose", refs["loose"])
    strict, _ = consume(h, "strict", refs["strict"])
    # The loose node first queues root privacy-only; the explicit root path
    # must still enforce current availability in the same traversal.
    h.c.reject(A, ref.candidate_id, 1, operation_id="reject", item_id="one", now_ms=4)
    valid(h, loose)
    unavailable(h, strict)
    with pytest.raises(ERRORS): h.store.capture_read_set(A, outputs=(loose, root), now_ms=5)
    with pytest.raises(ERRORS): h.store.capture_read_set(A, outputs=(root, loose), now_ms=5)
    h.c.exclude_sources(A, "stream", [b])
    unavailable(h, loose)


def test_graph_bound_rolls_back_transition_and_no_recursion_is_used(h, monkeypatch):
    from eidema import store as module
    a, b, ref = proposal(h)
    root, _ = consume(h, "root", ref)
    child, _ = h.output("child", outputs=(root,))
    before = h.store.source_policy(A).change_seq
    with monkeypatch.context() as limited:
        limited.setattr(module, "_MAX_OUTPUT_GRAPH", 1)
        with pytest.raises(MemoryConflict, match="output_invalidation_limit"):
            h.c.reject(A, ref.candidate_id, 1, operation_id="reject", item_id="one", now_ms=4)
    assert h.c.detail(A, ref.candidate_id).state == "pending"
    assert h.store.source_policy(A).change_seq == before
    valid(h, child)
    with monkeypatch.context() as limited:
        limited.setattr(module, "_MAX_OUTPUT_GRAPH", 3)
        with pytest.raises(MemoryConflict, match="output_dependency_limit"):
            h.store.capture_read_set(A, outputs=(child,), now_ms=5)


def test_candidate_output_cycle_uses_the_same_iterative_walker(h):
    source = h.feed(SourceSpan("outputs", "cycle", 1), text="cycle source")
    candidate = h.form([CandidateDraft("cycle", "candidate", "fact", (EvidenceQuote(source, "cycle source"),))])[0]
    ref = CandidateReference(candidate.candidate_id, 1)
    reads = h.store.capture_read_set(A, candidates=(ref,), review_pending=True, now_ms=3)
    h.store.register_output_use(A, reads, source=source, review_pending=True, now_ms=3)
    valid(h, source)
    assert h.c.detail(A, ref.candidate_id).state == "pending"
    h.c.exclude_sources(A, "stream", [source])
    unavailable(h, source)


def test_new_process_preserves_body_version_and_invalidation(h):
    a, b, ref = proposal(h)
    root, _ = consume(h, "root", ref)
    independent = h.saved()
    branch, _ = h.output("independent", memories=(independent,))
    h.store.close()
    script = '''
import json,sys
from eidema import *
access=AccessScope(**json.loads(sys.argv[2]))
root,branch=(SourceSpan(**v) for v in json.loads(sys.argv[3]))
with MemoryStore(sys.argv[1]) as store:
    assert store.capture_read_set(access,outputs=(root,),now_ms=6).outputs==(root,)
    Candidates(store).exclude_sources(access,'stream',[SourceSpan(**json.loads(sys.argv[4]))])
with MemoryStore(sys.argv[1]) as store:
    try:store.capture_read_set(access,outputs=(root,),now_ms=7)
    except (MemoryConflict,MemoryNotFound,MemoryValidationError):pass
    else:raise AssertionError('retired body survived new process')
    assert store.capture_read_set(access,outputs=(branch,),now_ms=7).outputs==(branch,)
print('new-process candidate ancestry preserved')
'''
    env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1", "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src")}
    child = subprocess.run([sys.executable, "-B", "-X", "utf8", "-c", script, str(h.path),
        json.dumps(asdict(A)), json.dumps([asdict(root), asdict(branch)]), json.dumps(asdict(b))],
        env=env, text=True, encoding="utf-8", capture_output=True, timeout=30)
    assert child.returncode == 0, child.stdout + child.stderr
    h.store = MemoryStore(h.path)
    h.m, h.c = Maintenance(h.store), Candidates(h.store)
    unavailable(h, root)
    valid(h, branch)


@pytest.mark.parametrize("fault", [False, True])
def test_actual_schema13_upgrade_and_legacy_rows_are_transactional(tmp_path, monkeypatch, fault):
    from eidema import store as module
    frozen = (Path(__file__).parent / "fixtures/schema-13.sql").read_text(encoding="utf-8")
    assert hashlib.sha256(frozen.encode("utf-8")).hexdigest() == "3264b644116b4322dd719757422413938b22781912bc00102718a193f95b1b5d"
    seed = Harness(tmp_path / "seed.sqlite")
    path = tmp_path / "schema13.sqlite"
    try:
        source = seed.feed("old", text="old source")
        memory = seed.saved()
        raw, _ = seed.output("raw", sources=(seed.pin(source),))
        parent, _ = seed.output("parent", memories=(memory,))
        history, _ = seed.output("history", outputs=(raw, parent))
        legacy = SourceSpan("legacy", "memory", 1)
        seed.store._db.execute("INSERT INTO recall_uses VALUES(?,?,?,?,?,?)", (A.user_id, memory.memory_id, 1, legacy.namespace, legacy.record_key, 1))
        with sqlite3.connect(path) as db:
            db.executescript(frozen)
            tables = [r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'") if not r[0].startswith(("sqlite_", "memory_fts", "retrieval_fts"))]
            for table in tables:
                rows = historical_rows(seed.store._db, db, table)
                if table == "store_state": rows = [(1, 13, *rows[0][2:])]
                db.execute("DELETE FROM " + table)
                if rows: db.executemany("INSERT INTO " + table + " VALUES(" + ",".join("?" for _ in rows[0]) + ")", rows)
            before = {table: db.execute("SELECT * FROM " + table).fetchall() for table in tables}
    finally: seed.store.close()
    real_files = module.files
    if fault:
        class Broken:
            def joinpath(self, _): return self
            def read_text(self, **kwargs): return real_files("eidema").joinpath("schema.sql").read_text(**kwargs) + "\nINVALID SYNTHETIC SQL;"
        monkeypatch.setattr(module, "files", lambda _: Broken())
        with pytest.raises(sqlite3.DatabaseError): MemoryStore(path)
        with sqlite3.connect(path) as db:
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='output_candidate_reads'").fetchone()
            for table, rows in before.items(): assert db.execute("SELECT * FROM " + table).fetchall() == rows
        monkeypatch.setattr(module, "files", real_files)
    for _ in range(2):
        with MemoryStore(path) as store:
            assert store._db.execute("SELECT schema_version FROM store_state").fetchone()[0] == 20
            assert not store._db.execute("PRAGMA foreign_key_check").fetchall()
            for table, rows in before.items():
                expected = [(1, 19, *rows[0][2:])] if table == "store_state" else rows
                assert [tuple(r) for r in store._db.execute("SELECT * FROM " + table)] == schema19_rows(table, expected)
            assert store.recall_use_dependencies(A, (legacy,), now_ms=9) == (memory,)
            assert store.capture_read_set(A, outputs=(history,), now_ms=9).outputs == (history,)


def test_public_fake_provider_and_consumer_original_case(tmp_path):
    # This journey uses only public APIs and records exactly what the fake
    # consumer saw. SQL assertions elsewhere test metadata, not this outcome.
    from test_persistent_host import PersistentHost
    access = AccessScope("public-body-fixture", "role")
    with PersistentHost(tmp_path / "host.sqlite", tmp_path / "memory.sqlite", enabled=True) as host:
        host.register_session("input", access)
        host.register_session("answer", access)
        a = host.put("input", "a", "blue bag", recorded_at_ms=1, derived_use_mask=1)
        b = host.put("input", "b", "password amber", recorded_at_ms=2, derived_use_mask=1)
        host.synchronize()
        class Provider:
            pipeline_version = "public-body-v1"
            def prepare(self, sources, **kwargs):
                self.inputs = [asdict(s) for s in sources]
                return PreparedCall(self.pipeline_version, json.dumps(self.inputs).encode(), Usage(100,100,1000))
            def generate(self, payload, **kwargs):
                assert json.loads(payload)[1]["text"] == "password amber"
                return ProviderResult(json.dumps(dict(complete=True, items=[dict(statement="blue bag password amber",
                    kind="hypothesis", support=[dict(source_id="s0", quote="blue bag")])])), actual=Usage(20,10,100))
        provider = Provider()
        host.maintenance.configure_budget(BudgetWindow("fixture",0,1000,1,Usage(100,100,1000)))
        executor = FormationExecutor(host.store, host, provider, authorized=host.authorized, clock=lambda:100,
            limits=ExecutorLimits(max_usage=Usage(100,100,1000)))
        step = executor.step(access,"input",provider.pipeline_version,window_id="fixture",target_uses=("lookup",),
            max_attempts=1,retry=False,max_events=10,max_sources=10)
        ref = step.candidates[0]
        candidate = Candidates(host.store).detail(access,ref.candidate_id)
        evidence = host.evidence("input", [ref], now_ms=100, review_pending=True)
        actual_consumer_input = {"candidate": candidate.text, "evidence": json.loads(evidence.payload)}
        assert "amber" in actual_consumer_input["candidate"]
        assert "amber" not in json.dumps(actual_consumer_input["evidence"])
        reads = host.store.capture_read_set(access, candidates=(ref,), sources=evidence.read_set.sources,
            review_pending=True, now_ms=100)
        root = host.record_output("answer","body","amber",reads,review_pending=True,now_ms=100,
            formation_allowed=True,lookup_allowed=True)
        raw = host.record_output("answer","raw","blue bag",evidence.read_set,now_ms=100)
        child_reads = host.store.capture_read_set(access,outputs=(root,),now_ms=100)
        child = host.record_output("answer","history","amber again",child_reads,now_ms=100)
        host.synchronize()
        assert host.pin("answer", root).source == root
        Candidates(host.store).exclude_sources(access,"input",[b])
        host.withdraw("input","b")
        host.synchronize()
        for output in (root,child):
            with pytest.raises(ERRORS): host.store.capture_read_set(access,outputs=(output,),now_ms=101)
        with pytest.raises(ERRORS): host.pin("answer",root)
        assert host.store.capture_read_set(access,outputs=(raw,),now_ms=101).outputs == (raw,)
        (tmp_path / "actual-fake-consumer-input.json").write_text(json.dumps(actual_consumer_input,indent=2),encoding="utf-8")
        observation = dict(real_provider_calls=0, real_embedding_calls=0,
            formation_inputs=provider.inputs, consumed_read_set=asdict(reads),
            source_only_read_set=asdict(evidence.read_set),
            excluded_source=asdict(b), candidate_state=Candidates(host.store).detail(access,ref.candidate_id).state,
            candidate_output_unavailable=True, descendant_unavailable=True,
            known_raw_history_unavailable=True, raw_A_only_output_available=True)
        (tmp_path / "public-case-result.json").write_text(json.dumps(observation,indent=2),encoding="utf-8")
