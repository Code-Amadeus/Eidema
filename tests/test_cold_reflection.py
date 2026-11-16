"""C0 engineering contracts: fresh synthetic materials and handcrafted providers."""
from dataclasses import asdict, replace
from concurrent.futures import ThreadPoolExecutor
import hashlib
from importlib.resources import files
import json
import sqlite3
import threading

import pytest

from eidema import (
    AccessScope, MemoryScope, SourceSpan, SourceChange, MemoryStore, Maintenance,
    Candidates, Retrieval, Comparisons, ColdReflectionExecutor, ComparisonExecutor,
    FormationExecutor, ColdStatus, SourceContent, PreparedCall, ProviderResult,
    AdoptionDecision, BudgetWindow, Usage, RecallReference,
    MemoryConflict, MemoryNotFound, MemoryValidationError,
)

DAY = 86_400_000
A = AccessScope("synthetic-cold-owner", "night-reporter", "lab")
B = AccessScope("synthetic-other-owner", "day-reporter", "lab")
OLD = "2026-11-10，岑报告：蓝色培养箱夜间设定18℃。条件：仅限夜间试验😀。"
NEW = "2026-11-12，岑报告：同一蓝色培养箱夜间设定改为20℃。"
OTHER = "2026-11-12，柏报告：橙色培养箱昼间仍设18℃，只用于昼间观察。"
UNKNOWN = "2026-11-12，岑转述：有人说那台夜间还是18℃，未说明是哪台。"


class Reader:
    def __init__(self, h): self.h, self.calls, self.hook = h, [], None
    def read(self, source, **limits):
        assert not self.h.store._db.in_transaction
        self.calls.append(source)
        if self.hook: self.hook()
        return SourceContent(source.source, self.h.texts[source.source], "user", "synthetic-attributed-reporter")


class Provider:
    pipeline_version = "synthetic-cold-comparison-v1"
    def __init__(self, h):
        self.h, self.prepares, self.calls, self.hook = h, [], [], None
        self.content, self.finish, self.actual = '{"complete":true,"items":[]}', "stop", Usage(5, 3, 1)
    def prepare(self, sources, **limits):
        assert not self.h.store._db.in_transaction
        payload = json.dumps([asdict(item) for item in sources], ensure_ascii=False).encode()
        self.prepares.append((sources, payload))
        return PreparedCall(self.pipeline_version, payload, Usage(20, 20, 3))
    def generate(self, payload, **limits):
        assert not self.h.store._db.in_transaction and payload is self.prepares[-1][1]
        self.calls.append(payload)
        if self.hook: self.hook()
        return ProviderResult(self.content, self.finish, self.actual)


class Harness:
    def __init__(self, path):
        self.path, self.now = path, 2*DAY
        self.store = MemoryStore(path)
        self.m, self.c = Maintenance(self.store), Candidates(self.store)
        self.r, self.views = Retrieval(self.store), Comparisons(self.store)
        self.m.configure_budget(BudgetWindow("broad", 0, 100*DAY, 100, Usage(10000, 10000, 10000)))
        self.texts = {}
        self.reader, self.provider = Reader(self), Provider(self)
        self.executor = ColdReflectionExecutor(self.store, self.reader, self.provider,
            authorized=lambda:True, clock=lambda:self.now)
    def feed(self, key, *, stream="cold", access=A, text=NEW, formation=True, revision=1, recorded=None):
        scope = MemoryScope("character", access.user_id, access.character_id)
        self.m.register_stream(access, stream, scope)
        source = SourceSpan("synthetic-cold",key,revision)
        position = self.m.progress(access,stream,self.provider.pipeline_version).received_position+1
        self.m.append_changes(access,stream,[SourceChange(position,source,"upsert",formation,"cold-policy",recorded,True,3)])
        self.texts[source] = text
        return source
    def task(self, stream="cold", *, access=A, pipeline=None, work_class="cold", max_attempts=2):
        return self.m.prepare(access,stream,pipeline or self.provider.pipeline_version,
            work_class=work_class,max_attempts=max_attempts)
    def reserve(self, task, *, access=A, limit=1, key="first", window="broad"):
        return self.m.reserve_attempt(access,task.task_id,reservation_key=key,window_id=window,
            reserved=Usage(20,20,3),now_ms=self.now,cold_max_runs=limit).attempt
    def run(self, *, stream="cold", access=A, **options):
        return self.executor.step(access,stream,self.provider.pipeline_version,window_id="broad",**options)
    def artifact(self):
        self.now=4*DAY
        old = self.feed("night-20261110",stream="archive",text=OLD,recorded=DAY)
        new = self.feed("night-20261112",text=NEW,recorded=3*DAY)
        other = self.feed("day-other-20261112",text=OTHER,recorded=3*DAY)
        unknown = self.feed("unattributed-20261112",text=UNKNOWN,recorded=3*DAY)
        def item(statement, kind, left, lquote, right, rquote, support=()):
            return {"statement":statement,"comparison_kind":kind,
                "left":{"source_id":left,"quote":lquote},"right":{"source_id":right,"quote":rquote},
                "support":[{"source_id":s,"quote":q} for s,q in support]}
        self.provider.content = json.dumps({"complete":True,"items":[
            item("岑报告同一蓝色培养箱夜间设定由18℃改为20℃；仅限夜间试验。","reported_change",
                 "s3","夜间设定18℃","s0","夜间设定改为20℃",[("s3","仅限夜间试验😀")]),
            item("蓝色培养箱夜间20℃与橙色培养箱昼间18℃是不同对象和条件的报告。","coexisting",
                 "s0","蓝色培养箱夜间设定改为20℃","s1","橙色培养箱昼间仍设18℃"),
            item("转述未说明是哪台，不能确定其与蓝色培养箱新设定的关系。","unresolved",
                 "s0","同一蓝色培养箱夜间设定改为20℃","s2","那台夜间还是18℃，未说明是哪台"),
        ]},ensure_ascii=False)
        return old,new,other,unknown,self.m.formation_input(A,old)


@pytest.fixture
def h(tmp_path):
    value=Harness(tmp_path/"cold.sqlite")
    try: yield value
    finally: value.store.close()


def test_constructor_is_pure_and_defaults_remain_warm(h):
    class Untouchable:
        def __getattribute__(self, name): raise AssertionError("constructor performed I/O")
    ColdReflectionExecutor(Untouchable(),Untouchable(),Untouchable())
    source=h.feed("default-warm")
    task=h.m.prepare(A,"cold","ordinary-v2")
    assert task.work_class=="warm" and task.inputs[0].source==source
    assert h.m.cold_status(h.now)==ColdStatus(0,1,1,0,h.now)


@pytest.mark.parametrize("limit",[True,False,0,3,-1,1.0,None,"2"])
def test_host_limit_is_exact_positive_integer_at_status_reserve_dispatch_and_executor(h,limit):
    h.feed("bounded-limit")
    task=h.task()
    with pytest.raises(MemoryValidationError,match="invalid_cold_max_runs"): h.m.cold_status(h.now,max_runs=limit)
    with pytest.raises(MemoryValidationError,match="invalid_cold_max_runs"): h.reserve(task,limit=limit)
    attempt=h.reserve(task)
    with pytest.raises(MemoryValidationError,match="invalid_cold_max_runs"):
        h.m.validate_dispatch(A,attempt.attempt_id,now_ms=h.now,cold_max_runs=limit)
    h.executor.max_runs=limit
    assert h.run().code=="invalid_cold_max_runs"
    assert not h.reader.calls and not h.provider.prepares and not h.provider.calls


def test_default_one_slot_exact_boundary_and_status_does_not_advance_clock(h):
    h.feed("first")
    first=h.run()
    assert first.generated and len(h.provider.calls)==1
    anchor=h.now
    h.feed("second")
    before=(len(h.reader.calls),len(h.provider.prepares))
    h.now+=DAY-1
    assert h.run().code=="cold_quota_exhausted"
    assert (len(h.reader.calls),len(h.provider.prepares))==before
    assert h.m.cold_status(h.now)==ColdStatus(1,0,1,0,anchor+DAY)
    assert h.m.cold_status(h.now+2*DAY).remaining==1
    assert h.store._db.execute("SELECT last_reservation_ms FROM maintenance_clock").fetchone()[0]==anchor
    h.now+=1
    assert h.run().generated and len(h.provider.calls)==2


def test_two_global_slots_span_owners_roles_streams_pipelines_and_fixed_windows(h):
    h.m.configure_budget(BudgetWindow("next",100*DAY,101*DAY,10,Usage(1000,1000,1000)))
    h.now=100*DAY-10
    h.feed("a",stream="owner-a")
    one=h.reserve(h.task("owner-a"),limit=2)
    h.m.validate_dispatch(A,one.attempt_id,now_ms=h.now,cold_max_runs=2)
    h.m.finish_attempt(A,one.attempt_id,outcome="failed",actual=Usage())
    h.now=100*DAY
    h.feed("b",stream="owner-b",access=B)
    two=h.reserve(h.task("owner-b",access=B,pipeline="different-cold"),access=B,limit=2,window="next")
    h.m.validate_dispatch(B,two.attempt_id,now_ms=h.now,cold_max_runs=2)
    h.m.finish_attempt(B,two.attempt_id,outcome="unknown")
    h.feed("c",stream="third")
    with pytest.raises(MemoryConflict,match="cold_quota_exhausted"):
        h.reserve(h.task("third",pipeline="third-pipeline"),limit=2,window="next")
    assert h.m.cold_status(h.now,max_runs=2)==ColdStatus(2,0,2,0,101*DAY-10)
    assert h.m.budget_status("next").calls==1


def test_pending_slot_never_expires_and_delayed_dispatch_sets_fresh_anchor(h):
    h.feed("slow-reservation")
    attempt=h.reserve(h.task())
    reserved=h.now
    h.now+=3*DAY
    assert h.m.cold_status(h.now)==ColdStatus(1,0,1,1,None)
    h.m.validate_dispatch(A,attempt.attempt_id,now_ms=h.now)
    checkpoint=h.now
    with pytest.raises(MemoryConflict,match="cold_attempt_already_dispatched"):
        h.m.validate_dispatch(A,attempt.attempt_id,now_ms=h.now+1)
    h.m.finish_attempt(A,attempt.attempt_id,outcome="truncated",actual=Usage())
    row=h.store._db.execute("SELECT reserved_at_ms,cold_dispatched_at_ms FROM formation_attempts").fetchone()
    assert tuple(row)==(reserved,checkpoint)
    assert h.m.cold_status(checkpoint+DAY-1).earliest_ms==checkpoint+DAY
    assert h.m.cold_status(checkpoint+DAY).remaining==1
    h.m.settle_usage(A,attempt.attempt_id,Usage())
    assert tuple(h.store._db.execute("SELECT reserved_at_ms,cold_dispatched_at_ms FROM formation_attempts").fetchone())==(reserved,checkpoint)


def test_stricter_dispatch_limit_counts_own_reservation_without_extra_charge(h):
    attempts=[]
    for index in range(2):
        stream="stricter-"+str(index)
        h.feed(stream,stream=stream)
        attempts.append(h.reserve(h.task(stream),limit=2))
    with pytest.raises(MemoryConflict,match="cold_quota_exhausted"):
        h.m.validate_dispatch(A,attempts[0].attempt_id,now_ms=h.now,cold_max_runs=1)
    assert h.m.cold_status(h.now,max_runs=2)==ColdStatus(2,0,2,2,None)
    assert h.m.cold_status(h.now)==ColdStatus(2,0,1,2,None)
    h.m.finish_attempt(A,attempts[1].attempt_id,outcome="failed",actual=Usage())
    assert h.m.cold_status(h.now,max_runs=2).earliest_ms==h.now+DAY
    h.now+=DAY
    h.m.validate_dispatch(A,attempts[0].attempt_id,now_ms=h.now)
    assert h.m.budget_status("broad").calls==2


def test_lowering_limit_to_one_waits_for_enough_terminal_expiries(h):
    anchors=[]
    for index in range(2):
        stream="lower-terminal-"+str(index)
        h.feed(stream,stream=stream)
        attempt=h.reserve(h.task(stream),limit=2)
        h.m.validate_dispatch(A,attempt.attempt_id,now_ms=h.now,cold_max_runs=2)
        h.m.finish_attempt(A,attempt.attempt_id,outcome="failed",actual=Usage())
        anchors.append(h.now)
        h.now+=100
    assert h.m.cold_status(h.now)==ColdStatus(2,0,1,0,anchors[1]+DAY)
    assert h.m.cold_status(anchors[0]+DAY)==ColdStatus(1,0,1,0,anchors[1]+DAY)
    assert h.m.cold_status(anchors[1]+DAY).remaining==1


def test_atomic_concurrent_reservations_admit_at_most_two(h):
    tasks=[]
    for index in range(4):
        stream="parallel-"+str(index)
        h.feed(stream,stream=stream)
        tasks.append(h.task(stream))
    barrier=threading.Barrier(4)
    def reserve(task):
        barrier.wait()
        try: return h.reserve(task,limit=2).outcome
        except MemoryConflict as error: return str(error)
    with ThreadPoolExecutor(max_workers=4) as pool:
        results=list(pool.map(reserve,tasks))
    assert results.count("reserved")==2 and results.count("cold_quota_exhausted")==2
    assert h.m.cold_status(h.now,max_runs=2).pending_reservations==2


def test_cold_waiting_does_not_block_warm_and_pipeline_class_is_immutable(h):
    h.feed("quota-used",stream="used")
    h.run(stream="used")
    h.feed("waiting")
    assert h.run().code=="cold_quota_exhausted"
    cold=h.m.list_tasks(A,"cold",h.provider.pipeline_version)[0]
    warm=ComparisonExecutor(h.store,h.reader,h.provider,authorized=lambda:True,clock=lambda:h.now)
    assert warm.step(A,"cold",h.provider.pipeline_version,window_id="broad").code=="task_work_class_conflict"
    h.provider.pipeline_version="warm-comparison-v1"
    assert warm.step(A,"cold",h.provider.pipeline_version,window_id="broad").generated
    assert h.m.task(A,cold.task_id).state=="pending"
    assert h.m.task(A,cold.task_id).work_class=="cold"
    with pytest.raises(MemoryConflict,match="task_work_class_conflict"):
        h.task("cold",pipeline="warm-comparison-v1",work_class="cold")
    assert h.m.cold_status(h.now).used==1


def test_work_class_and_limit_are_captured_for_one_step(h):
    h.feed("captured-first")
    assert h.run().generated
    h.feed("captured-second")
    h.executor.max_runs=2
    def changed_configuration():
        h.executor.max_runs=1
        h.executor._work_class="warm"
    h.reader.hook=changed_configuration
    result=h.run()
    assert result.generated and h.m.task(A,result.task_id).work_class=="cold"
    assert h.m.cold_status(h.now,max_runs=2).used==2


@pytest.mark.parametrize("dispatched",[False,True])
def test_restart_unknown_preserves_original_anchor_and_replay_is_read_only(tmp_path,dispatched):
    h=Harness(tmp_path/"restart.sqlite")
    h.feed("restart")
    task=h.task()
    attempt=h.reserve(task)
    reserved=h.now
    if dispatched:
        h.now+=100
        h.m.validate_dispatch(A,attempt.attempt_id,now_ms=h.now)
    anchor=h.now if dispatched else reserved
    h.store.close()
    with MemoryStore(h.path) as store:
        m=Maintenance(store)
        assert m.attempt(A,attempt.attempt_id).outcome=="unknown"
        assert m.cold_status(anchor+1)==ColdStatus(1,0,1,0,anchor+DAY)
        replay=m.reserve_attempt(A,task.task_id,reservation_key="first",window_id="broad",reserved=Usage(20,20,3),now_ms=0)
        assert replay.replayed
        result=ColdReflectionExecutor(store,None,None,authorized=lambda:True).resume(A,task.task_id)
        assert not result.generated and result.attempt.outcome=="unknown"
        m.settle_usage(A,attempt.attempt_id,Usage(1,0,0))
        assert m.cold_status(anchor+DAY).remaining==1


def test_retry_requires_explicit_new_key_task_allowance_and_new_rolling_slot(h):
    h.feed("retry")
    h.provider.content="malformed synthetic output"
    first=h.run(max_attempts=2)
    assert first.generated and first.attempt.outcome=="failed"
    assert not h.run(reservation_key="retry",max_attempts=2).generated
    assert h.run(reservation_key="retry",retry=True,max_attempts=2).code=="cold_quota_exhausted"
    assert len(h.provider.calls)==1
    h.now+=DAY
    h.provider.content='{"complete":true,"items":[]}'
    second=h.run(reservation_key="retry",retry=True,max_attempts=2)
    assert second.generated and h.m.budget_status("broad").calls==2
    assert not h.run(reservation_key="retry",retry=True,max_attempts=2).generated


def test_clock_rollback_rejected_atomically_at_status_reservation_and_dispatch(h):
    h.feed("clock")
    task=h.task()
    attempt=h.reserve(task)
    with pytest.raises(MemoryConflict,match="clock_rollback"): h.m.cold_status(h.now-1)
    with pytest.raises(MemoryConflict,match="clock_rollback"):
        h.m.validate_dispatch(A,attempt.attempt_id,now_ms=h.now-1)
    assert h.store._db.execute("SELECT cold_dispatched_at_ms FROM formation_attempts").fetchone()[0] is None
    h.m.finish_attempt(A,attempt.attempt_id,outcome="failed")
    with pytest.raises(MemoryConflict,match="clock_rollback"):
        h.m.reserve_attempt(A,task.task_id,reservation_key="retry",window_id="broad",reserved=Usage(),now_ms=h.now-1)
    h.now-=1
    assert h.run(reservation_key="new",retry=True,max_attempts=2).code=="clock_rollback"
    assert not h.reader.calls


@pytest.mark.parametrize("mode",["no-work","withdraw-only","source-denied","unauthorized","busy"])
def test_pre_reservation_no_work_denial_and_busy_consume_no_slot(h,mode):
    if mode!="no-work":
        source=h.feed("pre-reservation",formation=mode!="source-denied")
        if mode=="withdraw-only":
            h.m.append_changes(A,"cold",[SourceChange(2,source,"withdraw",False,"cold-policy",None,False,0)])
    else:
        h.m.register_stream(A,"cold",MemoryScope("character",A.user_id,A.character_id))
    if mode=="unauthorized": h.executor.authorized=lambda:False
    if mode=="busy": h.executor.ready=lambda:False
    result=h.run()
    assert not result.generated and h.m.cold_status(h.now).used==0
    assert not h.reader.calls and not h.provider.prepares


@pytest.mark.parametrize("loss",["resource","permission"])
def test_post_reservation_loss_consumes_zero_usage_slot(h,monkeypatch,loss):
    h.feed("lost-resource")
    original=h.m.reserve_attempt
    def reserve(*args,**kwargs):
        result=original(*args,**kwargs)
        if loss=="resource": h.executor.ready=lambda:False
        else: h.executor.authorized=lambda:False
        return result
    monkeypatch.setattr(h.executor.maintenance,"reserve_attempt",reserve)
    result=h.run()
    assert not result.generated and result.code==("resource_busy" if loss=="resource" else "execution_not_authorized")
    assert result.attempt.actual==Usage() and result.attempt.outcome=="failed"
    assert h.m.cold_status(h.now)==ColdStatus(1,0,1,0,h.now+DAY)


@pytest.mark.parametrize("finish",["length","unknown","invalid"])
def test_truncated_unknown_and_invalid_output_keep_cost_and_slot(h,finish):
    h.feed("unsuccessful")
    h.provider.finish=finish if finish!="invalid" else "stop"
    if finish=="invalid": h.provider.content="invalid"
    result=h.run()
    assert result.generated and not result.candidates
    assert h.m.cold_status(h.now).used==1
    assert h.m.budget_status("broad").usage==Usage(5,3,1)
    h.now+=2*DAY
    h.m.settle_usage(A,result.attempt.attempt_id,Usage(5,3,1))
    assert h.m.cold_status(h.now).used==0


@pytest.mark.parametrize("action",["source-edit","forget"])
def test_source_change_or_forget_during_generation_rejects_late_output_without_slot_refund(h,action):
    old,new,other,unknown,context=h.artifact()
    def interrupt():
        if action=="source-edit": h.feed(new.record_key,revision=2,text="合成新版本，不再包含旧温度。")
        else:
            saved=h.store.remember(A,MemoryScope("character",A.user_id,A.character_id),operation_id="privacy-root",item_id="one",text="合成被遗忘来源。",source=old,now_ms=h.now)
            h.store.forget(A,saved.memory_id,1,operation_id="forget-now",item_id="one",now_ms=h.now)
    h.provider.hook=interrupt
    result=h.run(context_inputs=[context],materialize_raw=True)
    assert result.generated and not result.candidates and not result.published
    assert h.m.cold_status(h.now).used==1 and h.m.budget_status("broad").usage==Usage(5,3,1)
    assert not h.c.list(A)


def test_cross_time_artifact_handcrafted_reports_publish_query_correct_discard_and_privacy(h):
    old,new,other,unknown,context=h.artifact()
    pending=h.run(context_inputs=[context],materialize_raw=True)
    assert len(pending.candidates)==3 and not pending.published and len(h.provider.calls)==1
    task=h.m.task(A,pending.task_id)
    assert task.work_class=="cold" and task.input_roles==("incremental",)*3+("context",)
    assert all(item.recorded_at_ms<=h.now for item in task.inputs)
    candidates=[h.c.detail(A,ref.candidate_id) for ref in pending.candidates]
    assert {c.comparison.kind for c in candidates}=={"reported_change","coexisting","unresolved"}
    change=next(c for c in candidates if c.comparison.kind=="reported_change")
    assert change.comparison.left==replace(old,start_cp=OLD.index("夜间设定18℃"),end_cp=OLD.index("夜间设定18℃")+len("夜间设定18℃"))
    assert len(change.evidence)==3
    auth=h.c.register_derived_policy(A,"cold",policy_id="handcrafted-qualified-policy",policy_version="1",pipeline_version=h.provider.pipeline_version)
    auth=h.c.set_derived_policy_enabled(A,auth.authorization_id,auth.generation,enabled=True)
    h.executor.selector=lambda candidate:AdoptionDecision(auth.authorization_id,auth.generation,"event",("lookup",))
    completed=h.executor.resume(A,pending.task_id)
    assert len(completed.published)==3 and len(h.provider.calls)==1
    found=h.views.find(A,[new]).items
    assert len(found)==3 and h.views.find(A,[new],purpose="ordinary").items==()
    assert h.views.find(B,[new]).items==()
    refs={v.comparison.kind:RecallReference(v.memory.memory_id,v.memory.row_version) for v in found}
    assert all(h.r.detail(A,raw).source is not None for raw in pending.raw)
    original=h.views.detail(A,refs["reported_change"])
    corrected=h.store.correct(A,original.memory.memory_id,1,operation_id="correct-interpretation",item_id="one",text="合成用户仅更正比较解释。",mode="error",now_ms=h.now)
    assert h.m.formation_input(A,old) and h.m.formation_input(A,new)
    assert len(h.views.find(A,[other]).items)==1
    h.views.discard(A,refs["unresolved"],operation_id="discard",item_id="one",now_ms=h.now)
    assert h.store.source_exclusions(A)==() and h.m.formation_input(A,unknown)
    h.store.forget(A,corrected.memory_id,1,operation_id="true-forget",item_id="one",now_ms=h.now)
    with pytest.raises(MemoryNotFound): h.m.formation_input(A,old)
    assert not h.views.find(A,[new]).items
    assert h.m.cold_status(h.now).used==1 and len(h.provider.calls)==1


@pytest.mark.parametrize("fault",[False,True])
def test_schema9_migration_preserves_comparison_content_indexes_fees_and_warm_defaults(tmp_path,monkeypatch,fault):
    import test_comparisons as legacy
    from eidema import store as module
    schema=(__import__("pathlib").Path(__file__).parent / "fixtures/schema-11.sql").read_text(encoding="utf-8")
    schema9=schema.replace("VALUES(1,11);","VALUES(1,9);")
    schema9=schema9.replace("    work_class TEXT NOT NULL DEFAULT 'warm' CHECK(work_class IN ('warm','cold')),\n    target_use_mask INTEGER NOT NULL DEFAULT 0 CHECK(target_use_mask BETWEEN 0 AND 3)\n","    work_class TEXT NOT NULL DEFAULT 'warm' CHECK(work_class IN ('warm','cold'))\n")
    schema9=schema9.replace("    current_attempt_id TEXT,\n    work_class TEXT NOT NULL DEFAULT 'warm' CHECK(work_class IN ('warm','cold'))\n","    current_attempt_id TEXT\n")
    schema9=schema9.replace("formation_tasks(stream_id,work_class)","formation_tasks(stream_id)").replace("    cold_dispatched_at_ms INTEGER,\n","")
    # Hash the exact historical read_text representation (universal newlines).
    assert hashlib.sha256(schema9.encode()).hexdigest()=="b25a346d4071c0ef9208dae82458ce4171c9388bca29b619e20480b9f894db67"
    path=tmp_path/"historical-schema9.sqlite"
    old=legacy.Harness(path,embedder=legacy.Embedder())
    published,left,_,_=legacy.create(old,"schema9-dependent")
    explicit,_,_,_=legacy.create(old,"schema9-explicit",explicit=True)
    old.store.run_index_batch(access=legacy.A,references=[published,explicit])
    raw=old.r.materialize_source(legacy.A,old.m.lookup_input(legacy.A,"comparison-schema9-dependent",left),legacy.OLD)
    old.r.run_index_batch(access=legacy.A,references=[raw])
    for state in ("pending","reserved","unknown"):
        source=old.feed("schema9-"+state,stream="schema9-"+state,scope=legacy.PRIVATE)
        task=old.m.prepare(legacy.A,"schema9-"+state,"schema9-pipeline",max_attempts=2)
        if state!="pending":
            old.clock+=1
            attempt=old.m.reserve_attempt(legacy.A,task.task_id,reservation_key="first",window_id="comparison-budget",reserved=Usage(2,2,1),now_ms=old.clock).attempt
            if state=="unknown": old.m.finish_attempt(legacy.A,attempt.attempt_id,outcome="unknown")
    old.store.close()
    with sqlite3.connect(path) as db:
        # These are ordinary warm rows. Strip schema10/11 controls to retain
        # actual historical schema9 columns/index, with the frozen SQL above.
        db.execute("DROP INDEX formation_one_active")
        db.execute("ALTER TABLE formation_tasks DROP COLUMN target_use_mask")
        db.execute("ALTER TABLE formation_tasks DROP COLUMN work_class")
        db.execute("CREATE UNIQUE INDEX formation_one_active ON formation_tasks(stream_id) WHERE state NOT IN ('done','stale')")
        db.execute("ALTER TABLE formation_attempts DROP COLUMN cold_dispatched_at_ms")
        db.execute("UPDATE store_state SET schema_version=9")
        # FTS shadow generation counters change on the existing secure-delete
        # initialization command. Preserve logical FTS rows and MATCH behavior,
        # alongside all authority/embedding rows, rather than physical segments.
        tables=[r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")
                if not r[0].startswith(("memory_fts_","retrieval_fts_"))]
        before={name:db.execute("SELECT * FROM "+name).fetchall() for name in tables}
        matches={name:db.execute("SELECT rowid FROM "+name+" WHERE "+name+" MATCH ? ORDER BY rowid",("展示",)).fetchall()
                 for name in ("memory_fts","retrieval_fts")}
        assert all(matches.values()) and before["embeddings"] and before["retrieval_embeddings"]
        columns={name:db.execute("PRAGMA table_info("+name+")").fetchall() for name in tables}
        index=db.execute("SELECT sql FROM sqlite_master WHERE name='formation_one_active'").fetchone()[0]
    real_files=module.files
    if fault:
        class Broken:
            def joinpath(self,name): return self
            def read_text(self,**options): return real_files("eidema").joinpath("schema.sql").read_text(**options)+"\nINVALID SYNTHETIC SQL;"
        monkeypatch.setattr(module,"files",lambda package:Broken())
        with pytest.raises(sqlite3.DatabaseError): MemoryStore(path)
        with sqlite3.connect(path) as db:
            assert all(db.execute("SELECT * FROM "+name).fetchall()==rows for name,rows in before.items())
            assert all(db.execute("PRAGMA table_info("+name+")").fetchall()==data for name,data in columns.items())
            assert db.execute("SELECT sql FROM sqlite_master WHERE name='formation_one_active'").fetchone()[0]==index
        monkeypatch.setattr(module,"files",real_files)
    for _ in range(2):
        with MemoryStore(path) as store:
            for name,rows in before.items():
                expected=[]
                for row in rows:
                    data=list(row)
                    if name=="store_state": data[1]=14
                    if name=="formation_tasks":
                        if data[5]=="reserved": data[5]="unknown"
                        data.append("warm")
                        data.append(0)
                    if name=="formation_attempts":
                        if data[10]=="reserved": data[10]="unknown"
                        data.append(None)
                    expected.append(tuple(data))
                assert [tuple(r) for r in store._db.execute("SELECT * FROM "+name)]==expected
            for name,rowids in matches.items():
                assert [tuple(r) for r in store._db.execute("SELECT rowid FROM "+name+" WHERE "+name+" MATCH ? ORDER BY rowid",("展示",))]==rowids
            m=Maintenance(store)
            assert m.cold_status(1000).used==0
            assert len(Comparisons(store).find(legacy.A,[left]).items)==1
            assert store.recall(legacy.A,"合成",now_ms=1000).candidates
            assert not store._db.execute("PRAGMA foreign_key_check").fetchall()
