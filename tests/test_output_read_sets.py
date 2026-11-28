from schema19_test_support import historical_rows, schema19_rows, reconstruct_historical
"""Source/Memory/history output bindings share one directed lifecycle."""
from dataclasses import replace
from pathlib import Path
import hashlib
import sqlite3

import pytest

from eidema import (SourceSpan, SourceInput, RecallReference, OutputReadSet, MemoryScope,
    MemoryStore, Maintenance, Candidates, CandidateDraft, CandidateReference,
    EvidenceQuote, Retrieval, Usage, MemoryConflict, MemoryNotFound, MemoryValidationError)
from test_evidence_delivery import Harness, A, S, h


def unavailable(h, output):
    with pytest.raises((MemoryConflict,MemoryNotFound,MemoryValidationError)):
        h.store.capture_read_set(A,outputs=[output],now_ms=20)


def test_mixed_binding_exact_replay_conflicts_and_atomic_rollback(h):
    raw=h.pin(h.feed("raw"))
    memory=h.saved()
    reads=h.store.capture_read_set(A,memories=[memory],sources=[raw],now_ms=2)
    output=SourceSpan("output","mixed",1)
    bad=replace(reads,memories=(replace(memory,row_version=2),))
    with pytest.raises(MemoryConflict):h.store.register_output_use(A,bad,source=output,now_ms=3)
    for table in ("output_bindings","recall_uses","output_source_reads","output_parent_reads"):
        assert not h.store._db.execute("SELECT 1 FROM "+table).fetchone()
    h.store.register_output_use(A,reads,source=output,now_ms=3)
    before=h.store.source_policy(A).change_seq
    h.store.register_output_use(A,reads,source=output,now_ms=4)
    assert h.store.source_policy(A).change_seq==before
    for changed in (OutputReadSet(memories=(memory,)),OutputReadSet(sources=(raw,))):
        with pytest.raises(MemoryConflict,match="reused"):h.store.register_output_use(A,changed,source=output,now_ms=5)
    with pytest.raises(MemoryConflict,match="reused"):h.store.register_recall_use(A,[memory],source=output,now_ms=5)
    for purpose in ("lookup","ordinary"):
        with pytest.raises(MemoryConflict,match="unified_read_set_required"):
            h.store.recall_use_dependencies(A,[replace(output,start_cp=3,end_cp=8)],now_ms=5,purpose=purpose)
    with pytest.raises(MemoryConflict,match="lookup_only"):
        h.store.capture_read_set(A,outputs=[output],now_ms=5,purpose="ordinary")
    assert not h.store._db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name LIKE '%content%'").fetchone()
    assert all("text" not in row[1] and "hash" not in row[1] for table in ("output_bindings","output_source_reads","output_parent_reads") for row in h.store._db.execute("PRAGMA table_info("+table+")"))


def test_mid_write_failure_rolls_back_mixed_header_memory_and_source_edges(h):
    raw=h.pin(h.feed("raw"))
    memory=h.saved()
    reads=OutputReadSet(memories=(memory,),sources=(raw,))
    h.store._db.execute("CREATE TRIGGER fail_source_read BEFORE INSERT ON output_source_reads BEGIN SELECT RAISE(ABORT,'synthetic'); END")
    with pytest.raises(sqlite3.DatabaseError):
        h.store.register_output_use(A,reads,source=SourceSpan("out","rollback",1),now_ms=3)
    for table in ("output_bindings","recall_uses","output_source_reads","output_parent_reads"):
        assert not h.store._db.execute("SELECT 1 FROM "+table).fetchone()


@pytest.mark.parametrize("change",["revision","clock","lookup","policy","withdraw","exclude"])
def test_two_output_layers_and_candidate_derived_propagation(h,change):
    raw=h.feed("raw",text="raw body")
    independent=h.feed("independent",text="independent body")
    saved=h.saved()
    first,_=h.output("first",sources=[h.pin(raw)],memories=[saved])
    second,_=h.output("second",outputs=[replace(first,start_cp=1,end_cp=2)])
    h.feed(second,text="history answer")
    candidate=h.form([CandidateDraft("dependent","derived","fact",(EvidenceQuote(second,"history answer"),)),
                      CandidateDraft("independent","independent","fact",(EvidenceQuote(independent,"independent body"),))])
    target=next(c for c in candidate if c.item_key=="dependent")
    sibling=next(c for c in candidate if c.item_key=="independent")
    # A raw-bearing history can form a lookup-bound dependent, never ordinary.
    auth=h.c.register_derived_policy(A,"stream",policy_id="policy",policy_version="1",pipeline_version="pipeline")
    auth=h.c.set_derived_policy_enabled(A,auth.authorization_id,auth.generation,enabled=True)
    result=h.c.publish_derived(A,target.candidate_id,1,authorization_id=auth.authorization_id,expected_generation=auth.generation,
        operation_id="publish",item_id="one",memory_kind="fact",uses=("lookup",),now_ms=3)
    if change=="revision":h.feed("raw",revision=2,text="new")
    elif change=="clock":h.feed(raw,text="raw body",recorded=1)
    elif change=="lookup":h.feed(raw,text="raw body",lookup=False)
    elif change=="policy":h.feed(raw,text="raw body",policy="changed")
    elif change=="withdraw":h.feed(raw,text="raw body",action="withdraw",formation=False,lookup=False)
    else:h.c.exclude_sources(A,"stream",[replace(raw,start_cp=4,end_cp=7)])
    unavailable(h,first)
    unavailable(h,second)
    assert h.store.detail(A,result.memory_id).memory.text is None
    assert h.store.detail(A,saved.memory_id).memory.text=="independent explicit"
    assert h.pin(independent).source==independent
    # Privacy covers the formation read set; ordinary changes keep an
    # independently evidenced sibling even when the same task read history.
    expected="pending" if change in ("revision","clock") else "invalidated"
    assert h.c.detail(A,sibling.candidate_id).state==expected
    policy=h.store.source_policy(A)
    unavailable_sources={r.source for r in policy.retirements}|set(policy.exclusions)
    assert {first,second}<=unavailable_sources
    with pytest.raises(MemoryNotFound):h.m.lookup_input(A,"stream",second)
    with pytest.raises(MemoryNotFound):h.m.formation_input(A,second)


def test_withdraw_does_not_revoke_independent_explicit_memory_only_output(h):
    raw=h.feed("chat",text="chat text")
    saved=h.saved(source=raw)
    memory_output=SourceSpan("output","memory-only",1)
    h.store.register_recall_use(A,[saved],source=memory_output,now_ms=3)
    raw_output,_=h.output("raw",sources=[h.pin(raw)])
    assert h.store.output_read_set(A, memory_output) == OutputReadSet(memories=(saved,))
    resolved = h.store.resolve_output_ancestry(A, (raw_output, memory_output))
    assert set(resolved.current_outputs) == {raw_output, memory_output}
    assert resolved.read_set.memories == (saved,) and resolved.read_set.sources == (h.pin(raw),)
    with pytest.raises(MemoryConflict, match="lookup_only"):
        h.store.resolve_output_ancestry(A, (raw_output,), purpose="ordinary")
    h.feed(raw,text="chat text",action="withdraw",formation=False,lookup=False)
    unavailable(h,raw_output)
    with pytest.raises(MemoryConflict):
        h.store.output_read_set(A, raw_output)
    unknown = SourceSpan("output", "independent-host-history", 1)
    assert h.store.filter_output_read_sets(A, (raw_output, memory_output, unknown), now_ms=5) == (
        (memory_output, OutputReadSet(memories=(saved,), outputs=(memory_output,))),)
    assert h.store.recall_use_dependencies(A,[memory_output],now_ms=5)==(saved,)
    assert h.store.detail(A,saved.memory_id).memory.text=="independent explicit"


def test_lookup_revoke_preserves_independent_derived_memory(h):
    raw=h.feed("raw",text="raw")
    candidate=h.form([CandidateDraft("one","derived","fact",(EvidenceQuote(raw,"raw"),))])[0]
    auth=h.c.register_derived_policy(A,"stream",policy_id="p",policy_version="1",pipeline_version="pipeline")
    auth=h.c.set_derived_policy_enabled(A,auth.authorization_id,1,enabled=True)
    result=h.c.publish_derived(A,candidate.candidate_id,1,authorization_id=auth.authorization_id,expected_generation=auth.generation,
        operation_id="publish",item_id="one",memory_kind="fact",uses=("lookup","ordinary"),now_ms=3)
    memory=RecallReference(result.memory_id,1)
    mem_output=SourceSpan("output","derived-only",1)
    h.store.register_recall_use(A,[memory],source=mem_output,now_ms=4)
    raw_output,_=h.output("raw-only",sources=[h.pin(raw)])
    h.feed(raw,text="raw",lookup=False)
    unavailable(h,raw_output)
    assert h.store.detail(A,memory.memory_id).memory.text=="derived"
    assert h.store.recall_use_dependencies(A,[mem_output],now_ms=5)==(memory,)


def test_history_parent_scope_and_lookup_only_cannot_be_washed_by_later_feed(h):
    private=h.feed("private",text="raw")
    output,_=h.output("private-output",sources=[h.pin(private)])
    shared=MemoryScope("shared",A.user_id)
    h.feed(output,text="public surface",stream="shared",scope=shared,mask=3)
    with pytest.raises(MemoryNotFound):h.m.lookup_input(A,"shared",output)
    # A formation pin is not itself a target scope; a later narrow context
    # consumer may be legitimate. Planning into this wide stream is denied.
    h.m.formation_input(A,output)
    with pytest.raises((MemoryConflict,MemoryNotFound,MemoryValidationError)):
        h.m.prepare(A,"shared","wide-formation")
    with pytest.raises((MemoryConflict,MemoryNotFound,MemoryValidationError)):
        h.store.capture_read_set(replace(A,character_id="other"),outputs=[output],now_ms=4)
    with pytest.raises(MemoryConflict,match="lookup_only"):
        h.store.capture_read_set(A,outputs=[output],now_ms=4,purpose="ordinary")


def test_forget_preview_correction_and_no_reverse_deletion(h):
    source=h.feed("source",text="abcdefghi")
    co_used=h.saved(item="co-used")
    forgotten=h.saved(source=replace(source,start_cp=0,end_cp=2),item="target")
    first,_=h.output("first",sources=[h.pin(source)],memories=[co_used])
    second,_=h.output("second",outputs=[first])
    preview=h.store.prepare_mutation(A,forgotten.memory_id,1,operation_id="forget",item_id="one",kind="forget")
    assert {first,second}<=set(preview.source_spans)
    assert co_used.memory_id not in preview.memory_ids
    h.store.forget(A,forgotten.memory_id,1,operation_id="forget",item_id="one",now_ms=5)
    unavailable(h,first)
    unavailable(h,second)
    assert h.store.detail(A,co_used.memory_id).memory.text=="independent explicit"
    assert {first,second}<=set(h.store.source_exclusions(A))


def test_correct_preview_reports_raw_read_descendants_and_does_not_forget_sources(h):
    source=h.feed("raw",text="raw body")
    origin=replace(source,start_cp=0,end_cp=3)
    target=h.saved(source=origin)
    independent=h.saved(item="co-used-correct")
    first,_=h.output("first",sources=[h.pin(source)],memories=[independent])
    second,_=h.output("second",outputs=[first])
    preview=h.store.prepare_mutation(A,target.memory_id,1,operation_id="correct",item_id="one",kind="correct")
    assert {origin,first,second}<=set(preview.source_spans)
    assert preview.memory_ids==(target.memory_id,)
    h.store.correct(A,target.memory_id,1,operation_id="correct",item_id="one",text="corrected",mode="error",now_ms=5)
    assert not h.store.source_exclusions(A)
    assert {first,second}<={r.source for r in h.store.source_retirements(A)}


def test_forget_old_revision_preview_includes_newer_whole_record_readers(h):
    old=h.feed("raw",text="old")
    saved=h.saved(source=old)
    current=h.feed("raw",revision=2,text="new")
    output,_=h.output("new-raw-reader",sources=[h.pin(current)])
    preview=h.store.prepare_mutation(A,saved.memory_id,1,operation_id="forget",item_id="one",kind="forget")
    assert output in preview.source_spans
    h.store.forget(A,saved.memory_id,1,operation_id="forget",item_id="one",now_ms=5)
    unavailable(h,output)


def test_diamond_cycle_privacy_crosses_normally_retired_node_and_independent_source(h):
    raw=h.feed("raw",text="raw")
    sibling=h.feed("sibling",text="sibling")
    root,_=h.output("root",sources=[h.pin(raw)])
    left,_=h.output("left",outputs=[root])
    right,_=h.output("right",outputs=[root])
    leaf,_=h.output("leaf",outputs=[left,right])
    # A Host identity reused as an earlier canonical record can make a cycle.
    # Exercise the persisted graph directly as a synthetic corruption fixture;
    # both readers and lifecycle walkers must still terminate deterministically.
    h.store._db.execute("INSERT INTO output_parent_reads VALUES(?,?,?,?,?,?,?)",(A.user_id,root.namespace,root.record_key,root.revision,leaf.namespace,leaf.record_key,leaf.revision))
    h.feed(leaf,text="leaf")
    candidate=h.form([CandidateDraft("one","independent proposal","fact",(EvidenceQuote(sibling,"sibling"),))])[0]
    h.feed("raw",revision=2,text="new raw")
    assert h.c.detail(A,candidate.candidate_id).state=="pending"
    assert all(h.store._db.execute("SELECT invalid_reason FROM output_bindings WHERE record_key=?",(s.record_key,)).fetchone()[0] for s in (root,left,right,leaf))
    h.c.exclude_sources(A,"stream",[replace(raw,start_cp=0,end_cp=1)])
    assert h.c.detail(A,candidate.candidate_id).state=="invalidated"
    assert {root,left,right,leaf}<=set(h.store.source_exclusions(A))
    assert h.pin(sibling).source==sibling


@pytest.mark.parametrize("change",["lookup","withdraw","clock"])
def test_restart_aba_never_revives_old_output_and_late_registration(h,change):
    raw=h.feed("raw",text="body")
    item=h.pin(raw)
    output,reads=h.output("old",sources=[item])
    if change=="lookup":
        h.feed(raw,text="body",lookup=False)
        h.feed(raw,text="body",lookup=True)
    elif change=="withdraw":
        h.feed(raw,text="body",action="withdraw",formation=False,lookup=False)
        h.feed("raw",revision=2,text="body")
    else:
        h.feed(raw,text="body",recorded=1)
        h.feed(raw,text="body",recorded=None)
    for _ in range(2):
        h.store.close()
        h.store=MemoryStore(h.path)
        h.m,h.c=Maintenance(h.store),Candidates(h.store)
        unavailable(h,output)
        with pytest.raises((MemoryConflict,MemoryNotFound)):
            h.store.register_output_use(A,reads,source=output,now_ms=5)
        with pytest.raises((MemoryConflict,MemoryNotFound)):
            h.store.register_output_use(A,reads,source=SourceSpan("out","late",1),now_ms=5)


@pytest.mark.parametrize("operation",["exclude","forget"])
def test_explicit_exclusion_output_identity_covers_existing_future_revisions_and_history(h,operation):
    raw=h.feed("private-raw",text="raw")
    target=h.saved(source=raw,item="forget-target") if operation=="forget" else None
    independent=h.feed("independent",text="independent")
    first,_=h.output("same-output",sources=[h.pin(raw)])
    second=replace(first,revision=2)
    reads=h.store.capture_read_set(A,sources=[h.pin(independent)],now_ms=3)
    h.store.register_output_use(A,reads,source=second,now_ms=3)
    h.feed(second,text="same canonical identity revision two")
    pinned=h.pin(second)
    retrieval=Retrieval(h.store)
    cached=retrieval.materialize_source(A,pinned,h.texts[second])
    followup,_=h.output("followup",outputs=[second])
    candidate=h.form([CandidateDraft("one","independent support","fact",(EvidenceQuote(independent,"independent"),))])[0]
    if operation=="exclude":h.c.exclude_sources(A,"stream",[replace(raw,start_cp=0,end_cp=1)])
    else:h.store.forget(A,target.memory_id,1,operation_id="forget",item_id="one",now_ms=5)
    unavailable(h,first)
    unavailable(h,second)
    unavailable(h,followup)
    assert h.c.detail(A,candidate.candidate_id).state=="invalidated"
    assert h.pin(independent).source==independent
    assert not h.store._db.execute("SELECT 1 FROM retrieval_documents WHERE document_key=?",(cached.document_key,)).fetchone()
    future=replace(first,revision=3)
    h.feed(future,text="late higher revision")
    with pytest.raises(MemoryNotFound):h.pin(future)
    with pytest.raises((MemoryConflict,MemoryNotFound,MemoryValidationError)):h.m.formation_input(A,future)
    with pytest.raises((MemoryConflict,MemoryNotFound,MemoryValidationError)):
        h.store.capture_read_set(A,outputs=[future],now_ms=5)
    saved=h.saved(item="independent saved")
    with pytest.raises((MemoryConflict,MemoryNotFound,MemoryValidationError)):
        h.store.register_output_use(A,OutputReadSet(memories=(saved,)),source=future,now_ms=5)


def test_ordinary_output_retirement_is_revision_specific_and_new_revision_is_usable(h):
    raw=h.feed("raw",text="old")
    first,_=h.output("same-output",sources=[h.pin(raw)])
    h.feed(first,text="old output")
    current=h.feed("raw",revision=2,text="new")
    unavailable(h,first)
    assert not h.store.source_exclusions(A)
    second=replace(first,revision=2)
    reads=h.store.capture_read_set(A,sources=[h.pin(current)],now_ms=4)
    h.store.register_output_use(A,reads,source=second,now_ms=4)
    h.feed(second,text="new output")
    assert h.pin(second).source==second
    assert h.store.capture_read_set(A,outputs=[second],now_ms=5).outputs==(second,)


@pytest.mark.parametrize("change",["lookup","withdraw","policy"])
def test_permission_privacy_cleanup_does_not_permanently_exclude_independent_new_output_revision(h,change):
    raw=h.feed("raw",text="old")
    first,_=h.output("rebuildable",sources=[h.pin(raw)])
    h.feed(first,text="old output")
    if change=="lookup":h.feed(raw,text="old",lookup=False)
    elif change=="withdraw":h.feed(raw,text="old",action="withdraw",formation=False,lookup=False)
    else:h.feed(raw,text="old",policy="new-policy")
    unavailable(h,first)
    assert not h.store.source_exclusions(A)
    assert first in {r.source for r in h.store.source_retirements(A)}
    fresh_parent=h.saved(item="fresh-independent")
    second=replace(first,revision=2)
    h.store.register_recall_use(A,[fresh_parent],source=second,now_ms=6)
    h.feed(second,text="new independent output")
    assert h.pin(second).source==second
    assert h.store.recall_use_dependencies(A,[second],now_ms=7)==(fresh_parent,)
    unavailable(h,first)


def test_more_than_1000_memory_dependencies_remain_registerable_and_inheritable(h):
    refs=[h.saved(item="memory-"+str(i)) for i in range(1001)]
    output=SourceSpan("out","many-memories",1)
    h.store.register_recall_use(A,refs,source=output,now_ms=2)
    inherited=h.store.recall_use_dependencies(A,[output],now_ms=3)
    assert len(inherited)==1001 and set(inherited)==set(refs)
    next_output=SourceSpan("out","next-many",1)
    h.store.register_recall_use(A,inherited,source=next_output,now_ms=4)
    assert h.store.recall_use_dependencies(A,[next_output],now_ms=5)==inherited


def test_1000_direct_sources_register_and_immediately_revalidate(h):
    # Ingest a bounded feed once, rather than introducing background work.
    from eidema import SourceChange
    sources=[SourceSpan("capacity",str(i),1) for i in range(1000)]
    h.m.append_changes(A,"stream",[SourceChange(i+1,s,"upsert",True,"p",None,True,3) for i,s in enumerate(sources)])
    inputs=[h.pin(s) for s in sources]
    output,_=h.output("capacity",sources=inputs)
    assert h.store.capture_read_set(A,outputs=[output],now_ms=5).outputs==(output,)


def test_prospective_root_and_direct_boundary_use_same_graph_capacity(h,monkeypatch):
    from eidema import store as module
    monkeypatch.setattr(module,"_MAX_OUTPUT_GRAPH",4)
    raw=h.pin(h.feed("raw"))
    first,_=h.output("first",sources=[raw])
    second,_=h.output("second",outputs=[first])
    third,_=h.output("third",outputs=[second])
    assert h.store.capture_read_set(A,outputs=[third],now_ms=5).outputs==(third,)
    with pytest.raises(MemoryConflict,match="output_dependency_limit"):
        h.output("overflow",outputs=[third])
    assert not h.store._db.execute("SELECT 1 FROM output_bindings WHERE record_key='overflow'").fetchone()
    independent=[h.pin(h.feed("direct-"+str(i))) for i in range(4)]
    # The first three raw identities plus root fit; one more would be accepted
    # as a capture but must fail registration before any relation is persisted.
    fits,_=h.output("direct-fits",sources=independent[:3])
    assert h.store.capture_read_set(A,outputs=[fits],now_ms=5).outputs==(fits,)
    with pytest.raises(MemoryConflict,match="output_dependency_limit"):
        h.output("direct-overflow",sources=independent)


def test_invalidation_limit_rolls_back_the_entire_source_mutation(h,monkeypatch):
    from eidema import store as module
    raw=h.feed("raw")
    first,_=h.output("first",sources=[h.pin(raw)])
    second,_=h.output("second",outputs=[first])
    third,_=h.output("third",outputs=[second])
    seq=h.store.source_policy(A).change_seq
    with monkeypatch.context() as limited:
        limited.setattr(module,"_MAX_OUTPUT_GRAPH",2)
        with pytest.raises(MemoryConflict,match="output_invalidation_limit"):
            h.feed("raw",revision=2)
    assert h.store.source_policy(A).change_seq==seq
    assert h.pin(raw).source==raw
    assert not h.store._db.execute("SELECT 1 FROM output_bindings WHERE invalid_reason IS NOT NULL").fetchone()
    assert h.store.capture_read_set(A,outputs=[third],now_ms=5).outputs==(third,)


def schema11_database(path,seed):
    """Build the real frozen schema11; never downgrade a new schema marker."""
    frozen=(Path(__file__).parent/"fixtures/schema-11.sql").read_text(encoding="utf-8")
    assert hashlib.sha256(frozen.encode()).hexdigest()=="15262cd80cdacbde4498518091d8b3b1f04e8aa27ae1594faddf2b0c07658329"
    h=Harness(seed)
    try:
        source=h.feed("schema11",text="old canonical",recorded=7)
        memory=h.saved(source=source)
        h.form([CandidateDraft("one","old proposal","fact",(EvidenceQuote(source,"canonical"),))])
        task=h.m.prepare(A,"stream","cold-pipeline",work_class="cold")
        attempt=h.m.reserve_attempt(A,task.task_id,reservation_key="cold",window_id="budget",reserved=Usage(2,3,1),now_ms=100).attempt
        h.m.validate_dispatch(A,attempt.attempt_id,now_ms=101)
        h.m.finish_attempt(A,attempt.attempt_id,outcome="failed",actual=Usage(1,1,0))
        Retrieval(h.store).materialize_source(A,h.pin(source),h.texts[source])
        output=SourceSpan("out","legacy",1)
        h.store._db.execute("INSERT INTO recall_uses VALUES(?,?,?,?,?,?)",(A.user_id,memory.memory_id,1,output.namespace,output.record_key,output.revision))
        with sqlite3.connect(path) as db:
            db.executescript(frozen)
            tables=[r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")
                    if not r[0].startswith(('sqlite_','memory_fts','retrieval_fts'))]
            for table in tables:
                rows=historical_rows(h.store._db,db,table)
                if table=='store_state':rows=[(1,11,*rows[0][2:])]
                db.execute('DELETE FROM '+table)
                if rows:db.executemany('INSERT INTO '+table+' VALUES('+','.join('?' for _ in rows[0])+')',rows)
            before={table:db.execute('SELECT * FROM '+table).fetchall() for table in tables}
        return before,memory,output,source
    finally:h.store.close()


@pytest.mark.parametrize("fault",[False,True])
def test_real_schema11_migration_rollback_reopen_and_legacy_set_sealing(tmp_path,monkeypatch,fault):
    from eidema import store as module
    path=tmp_path/'real-schema11.sqlite'
    before,memory,output,source=schema11_database(path,tmp_path/'seed.sqlite')
    real_files=module.files
    if fault:
        class Broken:
            def joinpath(self,_):return self
            def read_text(self,**kwargs):return real_files('eidema').joinpath('schema.sql').read_text(**kwargs)+'\nINVALID SYNTHETIC SQL;'
        monkeypatch.setattr(module,'files',lambda _:Broken())
        with pytest.raises(sqlite3.DatabaseError):MemoryStore(path)
        with sqlite3.connect(path) as db:
            assert db.execute('SELECT schema_version FROM store_state').fetchone()[0]==11
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='output_bindings'").fetchone()
            for table,rows in before.items():assert db.execute('SELECT * FROM '+table).fetchall()==rows
        monkeypatch.setattr(module,'files',real_files)
    for _ in range(2):
        with MemoryStore(path) as store:
            assert store._db.execute('SELECT schema_version FROM store_state').fetchone()[0]==19
            assert not store._db.execute('PRAGMA foreign_key_check').fetchall()
            for table,rows in before.items():
                expected=[(1,19,*rows[0][2:])] if table=='store_state' else rows
                assert [tuple(r) for r in store._db.execute('SELECT * FROM '+table)]==schema19_rows(table,expected)
            assert store.recall_use_dependencies(A,[output],now_ms=102)==(memory,)
            source_input=Maintenance(store).lookup_input(A,'stream',source)
            with pytest.raises(MemoryConflict,match='reused'):
                store.register_output_use(A,OutputReadSet(memories=(memory,),sources=(source_input,)),source=output,now_ms=102)
            store.register_recall_use(A,[memory],source=output,now_ms=102)
