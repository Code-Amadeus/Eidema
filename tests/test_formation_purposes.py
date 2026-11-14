"""Prospective use planning; synthetic inputs, fake provider, no semantic score."""
from dataclasses import asdict,replace
from datetime import datetime,timezone
import hashlib
from importlib.resources import files
import json
import sqlite3

import pytest

from eidema import (AccessScope,MemoryScope,SourceSpan,SourceChange,MemoryStore,Maintenance,
    Candidates,Retrieval,CandidateDraft,EvidenceQuote,FormationExecutor,ComparisonExecutor,
    ColdReflectionExecutor,SourceContent,PreparedCall,ProviderResult,Usage,BudgetWindow,
    AdoptionDecision,RecallReference,MemoryConflict,MemoryNotFound,MemoryValidationError)

DAY=86_400_000
BASE=int(datetime(2026,11,10,tzinfo=timezone.utc).timestamp()*1000)
A=AccessScope('synthetic-purpose-owner','greenhouse-role','purpose-project')
PRIVATE=MemoryScope('character',A.user_id,A.character_id)
SHARED=MemoryScope('shared',A.user_id)
OLD='2026-11-10，安报告：蓝色土壤传感器A装在北架，红色湿度表B在南架。'
NEW='2026-11-12，安说：它今晚先不用校准，保持盖着；这句话没有点名对象。'
COUNTER='2026-11-12，私密反例：此处它是红色湿度表B，并不是蓝色A。'


class Reader:
    def __init__(self,h): self.h,self.calls,self.hook=h,[],None
    def read(self,source,**limits):
        assert not self.h.store._db.in_transaction
        self.calls.append(source)
        if self.hook:self.hook(source)
        return SourceContent(source.source,self.h.texts[source.source],'user','synthetic-reporter')


class Provider:
    pipeline_version='synthetic-purpose-v1'
    def __init__(self,h):
        self.h,self.prepares,self.calls,self.hook,self.prepare_hook=h,[],[],None,None
        self.content='{"complete":true,"items":[]}'
    def prepare(self,sources,**limits):
        assert not self.h.store._db.in_transaction
        assert all('target_uses' not in asdict(source) for source in sources)
        payload=json.dumps([asdict(source) for source in sources],ensure_ascii=False).encode()
        self.prepares.append((sources,payload))
        if self.prepare_hook:self.prepare_hook()
        return PreparedCall(self.pipeline_version,payload,Usage(30,30,3))
    def generate(self,payload,**limits):
        assert not self.h.store._db.in_transaction and payload is self.prepares[-1][1]
        self.calls.append(payload)
        if self.hook:self.hook()
        return ProviderResult(self.content,'stop',Usage(5,3,1))


class Harness:
    def __init__(self,path):
        self.path,self.now,self.texts=path,BASE+3*DAY,{}
        self.store=MemoryStore(path)
        self.m=Maintenance(self.store)
        self.m.configure_budget(BudgetWindow('purpose-budget',BASE-1,BASE+100*DAY,1000,Usage(100000,100000,100000)))
        self.reader,self.provider=Reader(self),Provider(self)
        self.reset()
    def reset(self,executor=FormationExecutor):
        self.m,self.c,self.r=Maintenance(self.store),Candidates(self.store),Retrieval(self.store)
        self.executor=executor(self.store,self.reader,self.provider,authorized=lambda:True,clock=lambda:self.now)
    def reopen(self,executor=FormationExecutor):
        self.store.close();self.store=MemoryStore(self.path);self.reset(executor)
    def feed(self,key,*,stream='work',mask=3,lookup=True,formation=True,text=NEW,revision=1,scope=PRIVATE,recorded=None):
        self.m.register_stream(A,stream,scope)
        source=key if isinstance(key,SourceSpan) else SourceSpan('synthetic-purpose',key,revision)
        pos=self.m.progress(A,stream,self.provider.pipeline_version).received_position+1
        self.m.append_changes(A,stream,[SourceChange(pos,source,'upsert',formation,'purpose-source-policy',
            self.now-DAY if recorded is None else recorded,lookup,mask)])
        self.texts[source]=text
        return source
    def run(self,**options):
        return self.executor.step(A,'work',self.provider.pipeline_version,window_id='purpose-budget',**options)
    def prepare(self,**options):
        return self.m.prepare(A,'work',self.provider.pipeline_version,**options)
    def reserve(self,task,key='first'):
        return self.m.reserve_attempt(A,task.task_id,reservation_key=key,window_id='purpose-budget',reserved=Usage(30,30,3),now_ms=self.now).attempt
    def authorize(self,uses=('ordinary',)):
        auth=self.c.register_derived_policy(A,'work',policy_id='fake-purpose-policy',policy_version='1',pipeline_version=self.provider.pipeline_version)
        if not auth.enabled:auth=self.c.set_derived_policy_enabled(A,auth.authorization_id,auth.generation,enabled=True)
        self.executor.selector=lambda candidate:AdoptionDecision(auth.authorization_id,auth.generation,'event',uses)
        return auth
    def one_item(self):
        self.provider.content=json.dumps({'complete':True,'items':[{'statement':'合成记录只报告它暂不校准，对象仍未确定。',
            'kind':'proposal','support':[{'source_id':'s0','quote':'它今晚先不用校准'}]}]},ensure_ascii=False)


@pytest.fixture
def h(tmp_path):
    value=Harness(tmp_path/'purposes.sqlite')
    try:yield value
    finally:value.store.close()


@pytest.mark.parametrize('value',['ordinary','explicit_lookup',True,False,0,1,{},set(),iter(['ordinary']),['bad'],['lookup',False],[[]]])
def test_invalid_target_shape_precedes_metadata_body_and_provider_work(h,value):
    h.feed('shape')
    for call in (lambda:h.prepare(target_uses=value),):
        with pytest.raises(MemoryValidationError,match='invalid_target_uses'):call()
    report=h.run(target_uses=value)
    assert report.code=='invalid_target_uses' and not report.generated
    assert not h.reader.calls and not h.provider.prepares
    assert not h.store._db.execute('SELECT 1 FROM formation_tasks').fetchone()
    assert not h.store._db.execute('SELECT 1 FROM formation_cursors').fetchone()
    assert not h.store._db.execute('SELECT 1 FROM formation_attempts').fetchone()


@pytest.mark.parametrize('target,expected',[(None,{0,1,2,3}),([],{0,1,2,3}),((),{0,1,2,3}),(['lookup'],{1,3}),(['ordinary'],{2,3}),(['ordinary','lookup','lookup'],{3})])
def test_targets_select_capability_intersection_not_raw_permission(h,target,expected):
    sources={mask:h.feed('mask-'+str(mask),mask=mask,lookup=mask!=2) for mask in range(4)}
    h.feed('formation-denied',mask=3,formation=False)
    source_before=[tuple(r) for r in h.store._db.execute('SELECT * FROM source_states')]
    result=h.run(target_uses=target,materialize_raw=True)
    task=h.m.task(A,result.task_id)
    assert {i.source for i in task.inputs}=={sources[m] for m in expected}
    assert {i.source for i in h.reader.calls}=={sources[m] for m in expected}
    assert all(i.source!=sources[2] for i in [h.r.detail(A,r) for r in result.raw])
    assert [tuple(r) for r in h.store._db.execute('SELECT * FROM source_states')]==source_before
    processed={r[0] for r in h.store._db.execute('SELECT record_key FROM formation_processed_sources')}
    assert processed=={sources[m].record_key for m in expected}
    assert h.m.progress(A,'work',h.provider.pipeline_version).processed_position==5
    assert h.m.progress(A,'work','other-purpose').processed_position==0
    assert h.store.source_exclusions(A)==()
    if target is not None and len(target):
        assert task.target_uses==tuple(p for p in ('lookup','ordinary') if p in target)
    else:assert task.target_uses==()


def test_omitted_raw_cache_is_unchanged_and_independently_available(h):
    public=h.feed('allowed',mask=3)
    omitted=h.feed('lookup-original',mask=1,text=COUNTER)
    raw=h.r.materialize_source(A,h.m.lookup_input(A,'work',omitted),COUNTER)
    before=h.r.detail(A,raw)
    result=h.run(target_uses=['ordinary'],materialize_raw=True)
    assert [x.source for x in h.reader.calls]==[public]
    assert h.r.detail(A,raw)==before
    assert all(h.r.detail(A,r).source!=omitted for r in result.raw)
    assert h.m.formation_input(A,omitted).source==omitted
    assert h.m.lookup_input(A,'work',omitted).source==omitted


@pytest.mark.parametrize('state',['pending','done','released','stale'])
def test_none_inherits_binding_across_all_task_states_and_restart(h,state):
    source=h.feed('binding',mask=3)
    first=h.prepare(target_uses=['ordinary','ordinary'])
    if state=='done':h.m.complete_no_candidates(A,h.reserve(first).attempt_id,actual=Usage())
    elif state=='released':h.m.release_unattempted(A,first.task_id)
    elif state=='stale':h.feed(source.record_key,mask=3,revision=2)
    h.reopen()
    if state=='done':h.feed('next-batch',mask=3)
    inherited=h.prepare()
    assert inherited.target_uses==('ordinary',)
    if state=='pending':assert inherited.task_id==first.task_id
    count=h.store._db.execute('SELECT count(*) FROM formation_tasks').fetchone()[0]
    for explicit in ([],(),['lookup'],['lookup','ordinary']):
        with pytest.raises(MemoryConflict,match='task_target_uses_conflict'):h.prepare(target_uses=explicit)
    assert h.store._db.execute('SELECT count(*) FROM formation_tasks').fetchone()[0]==count
    assert not h.reader.calls and not h.provider.calls


def test_new_pipeline_can_select_other_uses_after_current_work_finishes(h):
    wide=h.feed('public',mask=3)
    limited=h.feed('limited',mask=1)
    task=h.prepare(target_uses=['ordinary'])
    with pytest.raises(MemoryConflict,match='stream_task_active'):
        h.m.prepare(A,'work','lookup-pipeline',target_uses=['lookup'])
    h.m.complete_no_candidates(A,h.reserve(task).attempt_id,actual=Usage())
    other=h.m.prepare(A,'work','lookup-pipeline',target_uses=['lookup'])
    assert {i.source for i in other.inputs}=={wide,limited}
    assert h.m.progress(A,'work',h.provider.pipeline_version).processed_position==2
    assert h.m.progress(A,'work','lookup-pipeline').processed_position==0


def test_explicit_unconstrained_binding_cannot_be_silently_reclassified(h):
    h.feed('unconstrained',mask=0)
    task=h.prepare(target_uses=[])
    assert task.target_uses==() and h.prepare().task_id==task.task_id
    with pytest.raises(MemoryConflict,match='task_target_uses_conflict'):h.prepare(target_uses=['ordinary'])


def test_event_segment_never_refills_from_later_eligible_sources(h):
    h.feed('not-ordinary-1',mask=1)
    h.feed('not-ordinary-2',mask=0)
    eligible=h.feed('ordinary-later',mask=2)
    first=h.run(target_uses=['ordinary'],max_events=2,max_sources=2)
    assert not first.generated and not h.reader.calls
    assert h.m.progress(A,'work',h.provider.pipeline_version).processed_position==2
    assert not h.store._db.execute('SELECT 1 FROM formation_processed_sources').fetchone()
    second=h.run(max_events=2,max_sources=2)
    assert second.generated and [s.source for s in h.reader.calls]==[eligible]


def test_source_count_boundary_and_no_future_revision_substitution(h):
    source=h.feed('later-grant',mask=1)
    other=h.feed('other',mask=2)
    granted=h.feed(source.record_key,mask=2,revision=2)
    first=h.run(target_uses=['ordinary'],max_sources=1)
    assert not first.generated and h.m.progress(A,'work',h.provider.pipeline_version).processed_position==1
    assert not h.reader.calls
    second=h.run(max_events=1)
    assert second.generated and [i.source for i in h.reader.calls]==[other]
    third=h.run()
    assert third.generated and h.reader.calls[-1].source==granted


@pytest.mark.parametrize('target',[['ordinary'],['lookup','ordinary']])
def test_compatible_context_is_fixed_and_does_not_advance_other_stream(h,target):
    old=h.feed('context',stream='archive',text=OLD,mask=3,recorded=BASE)
    context=h.m.formation_input(A,old)
    current=h.feed('delta',mask=3)
    task=h.prepare(target_uses=target,context_inputs=[context])
    assert task.input_roles==('incremental','context') and tuple(i.source for i in task.inputs)==(current,old)
    assert h.prepare().inputs==task.inputs
    result=h.run()
    assert result.generated and h.m.progress(A,'archive',h.provider.pipeline_version).processed_position==0


@pytest.mark.parametrize('target',[['ordinary'],['lookup','ordinary']])
def test_incompatible_context_including_overlap_is_not_silently_dropped(h,target):
    omitted=h.feed('context-overlap',mask=1)
    context=h.m.formation_input(A,omitted)
    h.feed('allowed-delta',mask=3)
    with pytest.raises(MemoryConflict,match='context_target_uses_not_allowed'):
        h.prepare(target_uses=target,context_inputs=[context])
    result=h.run(target_uses=target,context_inputs=[context])
    assert result.code=='context_target_uses_not_allowed'
    assert not h.reader.calls and not h.provider.prepares
    assert not h.store._db.execute('SELECT 1 FROM formation_tasks').fetchone()


def test_context_dedup_cannot_change_role_and_unused_context_is_not_work(h):
    limited=h.feed('only-ineligible',mask=1)
    context=h.m.formation_input(A,limited)
    empty=h.run(target_uses=['ordinary'],context_inputs=[context])
    assert not empty.generated and not h.m.task(A,empty.task_id).inputs
    assert h.m.cold_status(h.now).used==0
    wide=h.feed('overlap-eligible',mask=3)
    task=h.prepare(context_inputs=[h.m.formation_input(A,wide)])
    assert tuple(i.source for i in task.inputs)==(wide,) and task.input_roles==('incremental',)


def test_inherited_stale_context_keeps_original_snapshot_error(h):
    old=h.feed('old-context',stream='archive',text=OLD)
    h.feed('delta')
    context=h.m.formation_input(A,old)
    task=h.prepare(target_uses=['ordinary'],context_inputs=[context])
    h.feed(old.record_key,stream='archive',mask=1,text=OLD)
    with pytest.raises(MemoryConflict,match='context_snapshot_stale'):h.prepare()
    assert not h.reader.calls and not h.provider.prepares
    assert h.m.task(A,task.task_id).target_uses==('ordinary',)


def test_scope_errors_still_fail_even_when_target_source_mask_would_skip(h):
    private=h.feed('private-context',stream='archive',mask=1)
    context=h.m.formation_input(A,private)
    h.feed('shared-delta',scope=SHARED,mask=3)
    with pytest.raises(MemoryValidationError,match='source_scope_expansion'):
        h.prepare(target_uses=['ordinary'],context_inputs=[context])
    assert not h.store._db.execute('SELECT 1 FROM formation_tasks').fetchone()


def known_output(h,uses=('lookup',),*,surface_scope=PRIVATE):
    source=h.feed('parent-input',stream='parent',mask=3,text='合成已登记父记忆来源。')
    task=h.m.prepare(A,'parent','parent-pipeline')
    attempt=h.reserve(task)
    result=h.c.commit(A,attempt.attempt_id,[CandidateDraft('one','合成父记忆。','proposal',(EvidenceQuote(source,h.texts[source]),))],canonical_texts={source:h.texts[source]},now_ms=h.now)
    auth=h.c.register_derived_policy(A,'parent',policy_id='parent-policy',policy_version='1',pipeline_version='parent-pipeline')
    auth=h.c.set_derived_policy_enabled(A,auth.authorization_id,auth.generation,enabled=True)
    parent=h.c.publish_derived(A,result.candidates[0].candidate_id,1,authorization_id=auth.authorization_id,expected_generation=auth.generation,
        operation_id='parent-publish',item_id='one',memory_kind='fact',uses=uses,now_ms=h.now)
    output=SourceSpan('synthetic-purpose','known-output',1)
    h.store.register_recall_use(A,[RecallReference(parent.memory_id,1)],source=output,now_ms=h.now,purpose=uses[0])
    h.feed(output,mask=3,scope=surface_scope,text='合成已知父输出，表面用途为both。')
    return parent,output


@pytest.mark.parametrize('uses,expected',[(('lookup',),False),(('ordinary',),True),(('lookup','ordinary'),True)])
def test_known_parent_use_cannot_be_laundered_by_broad_source_flags(h,uses,expected):
    parent,output=known_output(h,uses)
    task=h.prepare(target_uses=['ordinary'])
    assert bool(task.inputs)==expected
    if not expected:
        other=h.m.prepare(A,'work','unconstrained-parent-analysis')
        assert [i.source for i in other.inputs]==[output] and other.target_uses==()
    assert h.store.detail(A,parent.memory_id).memory.text=='合成父记忆。'


def test_known_parent_scope_error_is_not_skipped_as_a_purpose_failure(h):
    known_output(h,('lookup',),surface_scope=SHARED)
    with pytest.raises(MemoryConflict,match='derived_output_scope_expansion'):h.prepare(target_uses=['ordinary'])


def test_unknown_validator_error_is_not_caught_as_not_eligible(h,monkeypatch):
    h.feed('unknown-validator',mask=3)
    original=h.m._source_scope
    def scope(*args,**kwargs):
        if kwargs.get('purpose') is not None:raise MemoryConflict('synthetic_unexpected_contract_error')
        return original(*args,**kwargs)
    monkeypatch.setattr(h.m,'_source_scope',scope)
    with pytest.raises(MemoryConflict,match='synthetic_unexpected_contract_error'):h.prepare(target_uses=['ordinary'])


@pytest.mark.parametrize('when',['reader','generate'])
def test_parent_change_without_source_flag_change_blocks_old_result_and_keeps_charge(h,when):
    parent,output=known_output(h,('lookup','ordinary'))
    h.provider.content=json.dumps({'complete':True,'items':[{'statement':'已登记输出的合成报告。','kind':'proposal',
        'support':[{'source_id':'s0','quote':h.texts[output]}]}]},ensure_ascii=False)
    source_before=[tuple(r) for r in h.store._db.execute('SELECT * FROM source_states WHERE record_key=?',(output.record_key,))]
    def mutate(*args):
        h.store.correct(A,parent.memory_id,1,operation_id='parent-correct',item_id='one',text='合成父更正。',mode='error',now_ms=h.now)
    if when=='reader':h.reader.hook=mutate
    else:h.provider.hook=mutate
    result=h.run(target_uses=['ordinary'])
    assert result.code=='source_snapshot_changed' and not result.candidates and not result.published
    assert len(h.provider.calls)==int(when=='generate')
    assert h.m.budget_status('purpose-budget').calls==1+int(when=='generate')
    assert [tuple(r) for r in h.store._db.execute('SELECT * FROM source_states WHERE record_key=?',(output.record_key,))]==source_before


def test_target_request_is_captured_before_host_callbacks(h):
    public=h.feed('captured-public',mask=3)
    h.feed('captured-lookup',mask=1)
    requested=['ordinary']
    def allowed():
        requested.clear()
        return True
    h.executor.authorized=allowed
    result=h.run(target_uses=requested)
    assert h.m.task(A,result.task_id).target_uses==('ordinary',)
    assert [i.source for i in h.reader.calls]==[public]


def test_unconstrained_formation_only_candidate_can_be_explicitly_saved_but_not_published(h):
    h.feed('formation-not-derived',mask=0,lookup=False)
    h.one_item()
    result=h.run()
    candidate=result.candidates[0]
    auth=h.authorize(('ordinary',))
    with pytest.raises(MemoryConflict,match='stale_derived_input'):
        h.c.publish_derived(A,candidate.candidate_id,1,authorization_id=auth.authorization_id,expected_generation=auth.generation,
            operation_id='no-derived-grant',item_id='one',memory_kind='event',uses=('ordinary',),now_ms=h.now)
    saved=h.c.accept(A,candidate.candidate_id,1,operation_id='explicit-user-save',item_id='one',memory_kind='event',now_ms=h.now)
    assert h.store.detail(A,saved.memory_id).memory.retention=='explicit'


@pytest.mark.parametrize('checkpoint',['current','reserve','dispatch'])
def test_grant_revocation_rechecks_owning_path_before_body_access(h,checkpoint):
    source=h.feed('recheck-grant',mask=3)
    task=h.prepare(target_uses=['ordinary'])
    attempt=h.reserve(task) if checkpoint=='dispatch' else None
    h.feed(source.record_key,mask=1)
    assert not h.m.task_current(A,task.task_id)
    if checkpoint=='reserve':
        with pytest.raises(MemoryConflict,match='task_not_reservable'):h.reserve(task)
    elif checkpoint=='dispatch':
        with pytest.raises(MemoryConflict,match='attempt_not_dispatchable'):
            h.m.validate_dispatch(A,attempt.attempt_id,now_ms=h.now)
    assert not h.reader.calls and not h.provider.prepares
    assert h.m.budget_status('purpose-budget').calls==int(checkpoint=='dispatch')


@pytest.mark.parametrize('kind',[FormationExecutor,ComparisonExecutor,ColdReflectionExecutor])
def test_shared_loop_no_eligible_work_costs_no_attempt_or_cold_slot(h,kind):
    h.reset(kind)
    h.feed('only-lookup',mask=1)
    result=h.run(target_uses=['ordinary'])
    assert not result.generated and not h.reader.calls and not h.provider.prepares
    assert not h.store._db.execute('SELECT 1 FROM formation_attempts').fetchone()
    assert h.m.cold_status(h.now).used==0
    assert h.m.task(A,result.task_id).target_uses==('ordinary',)


@pytest.mark.parametrize('action',['source-revoke','forget'])
def test_purpose_or_privacy_change_during_cold_generation_preserves_actual_cost_and_slot(h,action):
    h.reset(ColdReflectionExecutor)
    source=h.feed('cold-race',mask=3)
    independent=h.feed('independent',stream='other',mask=3)
    def revoke():
        if action=='source-revoke':h.feed(source.record_key,mask=1)
        else:
            saved=h.store.remember(A,PRIVATE,operation_id='privacy-root',item_id='one',text='合成待遗忘。',source=source,now_ms=h.now)
            h.store.forget(A,saved.memory_id,1,operation_id='forget-now',item_id='one',now_ms=h.now)
    h.provider.hook=revoke
    result=h.run(target_uses=['ordinary'])
    assert result.generated and not result.candidates
    assert h.m.cold_status(h.now).used==1 and h.m.budget_status('purpose-budget').usage==Usage(5,3,1)
    assert h.m.formation_input(A,independent).source==independent
    assert not h.run().generated


def test_pending_candidates_and_publication_authority_are_separate_from_target(h):
    h.feed('wide',mask=3)
    h.feed('lookup-input',mask=1)
    h.one_item()
    first=h.run(target_uses=['lookup'])
    assert first.candidates and not first.published
    auth=h.authorize(('ordinary',))
    candidate=first.candidates[0]
    with pytest.raises(MemoryConflict,match='stale_derived_input'):
        h.c.publish_derived(A,candidate.candidate_id,1,authorization_id=auth.authorization_id,expected_generation=auth.generation,
            operation_id='no-upgrade',item_id='one',memory_kind='event',uses=('ordinary',),now_ms=h.now)


@pytest.mark.parametrize('target',[['lookup'],['ordinary']])
def test_planning_target_is_neither_publication_grant_nor_artificial_use_ceiling(h,target):
    h.feed('all-authorized',mask=3)
    h.one_item();h.authorize(('lookup','ordinary'))
    result=h.run(target_uses=target)
    assert len(result.published)==1 and h.store.detail(A,result.published[0].memory_id).memory.uses==('lookup','ordinary')


def test_two_date_unknown_pronoun_artifact_omits_private_counterexample_without_host_inference(h):
    old=h.feed('named-objects',stream='archive',text=OLD,mask=3,recorded=BASE)
    public=h.feed('dependent-pronoun',mask=3,text=NEW,recorded=BASE+2*DAY)
    private=h.feed('private-counterexample',mask=1,text=COUNTER,recorded=BASE+2*DAY)
    formation_only=h.feed('formation-only',mask=0,text='合成仅形成资料，不授派生用途。')
    h.one_item();h.authorize(('ordinary',))
    result=h.run(target_uses=['ordinary'],context_inputs=[h.m.formation_input(A,old)],materialize_raw=True)
    assert {i.source for i in h.reader.calls}=={old,public}
    visible=h.provider.prepares[0][0]
    assert [x.text for x in visible]==[NEW,OLD] and all(x.recorded_at_ms<=h.now for x in visible)
    assert len(result.published)==1
    memory=h.store.detail(A,result.published[0].memory_id).memory
    assert memory.text=='合成记录只报告它暂不校准，对象仍未确定。'
    assert h.m.formation_input(A,private) and h.m.formation_input(A,formation_only)
    assert h.r.materialize_source(A,h.m.lookup_input(A,'work',private),COUNTER)
    assert h.m.progress(A,'archive',h.provider.pipeline_version).processed_position==0
    assert h.m.task(A,result.task_id).target_uses==('ordinary',)


@pytest.mark.parametrize('fault',[False,True])
def test_schema10_migration_preserves_cold_dispatch_content_indexes_and_default_unconstrained(tmp_path,monkeypatch,fault):
    import test_comparisons as legacy
    from eidema import store as module
    schema=(__import__('pathlib').Path(__file__).parent / 'fixtures/schema-11.sql').read_text(encoding='utf-8')
    schema10=schema.replace('VALUES(1,11);','VALUES(1,10);').replace(
        "    work_class TEXT NOT NULL DEFAULT 'warm' CHECK(work_class IN ('warm','cold')),\n    target_use_mask INTEGER NOT NULL DEFAULT 0 CHECK(target_use_mask BETWEEN 0 AND 3)\n",
        "    work_class TEXT NOT NULL DEFAULT 'warm' CHECK(work_class IN ('warm','cold'))\n")
    # Exact historical universal-newline SQL; raw schema10 hash is separately
    # 709b6ce9597650c56b985139a1e74d5bc778c5db321a35dc4db45fdf4d8ceca7.
    assert hashlib.sha256(schema10.encode()).hexdigest()=='3d6817c339dfbe76aefd0d36d1b4605b2649c3b3386a5863ad9dcc452f9a1a49'
    path=tmp_path/'historical-schema10.sqlite'
    old=legacy.Harness(path,embedder=legacy.Embedder())
    derived,left,_,_=legacy.create(old,'schema10-dependent')
    explicit,_,_,_=legacy.create(old,'schema10-explicit',explicit=True)
    old.store.run_index_batch(access=legacy.A,references=[derived,explicit])
    raw=old.r.materialize_source(legacy.A,old.m.lookup_input(legacy.A,'comparison-schema10-dependent',left),legacy.OLD)
    old.r.run_index_batch(access=legacy.A,references=[raw])
    context=old.m.formation_input(legacy.A,left)
    for index,state in enumerate(('terminal','reserved')):
        stream='schema10-cold-'+state
        old.feed(stream,stream=stream,scope=legacy.PRIVATE)
        task=old.m.prepare(legacy.A,stream,'schema10-cold',work_class='cold',context_inputs=[context])
        attempt=old.m.reserve_attempt(legacy.A,task.task_id,reservation_key='first',window_id='comparison-budget',reserved=Usage(2,2,1),now_ms=200+100*index,cold_max_runs=2).attempt
        old.m.validate_dispatch(legacy.A,attempt.attempt_id,now_ms=250+100*index,cold_max_runs=2)
        if state=='terminal':old.m.finish_attempt(legacy.A,attempt.attempt_id,outcome='failed',actual=Usage(1,1,0))
    old.store.close()
    with sqlite3.connect(path) as db:
        assert not db.execute('SELECT 1 FROM formation_tasks WHERE target_use_mask<>0').fetchone()
        db.execute('ALTER TABLE formation_tasks DROP COLUMN target_use_mask')
        db.execute('UPDATE store_state SET schema_version=10')
        tables=[r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'") if not r[0].startswith(('memory_fts_','retrieval_fts_'))]
        before={name:db.execute('SELECT * FROM '+name).fetchall() for name in tables}
        columns={name:db.execute('PRAGMA table_info('+name+')').fetchall() for name in tables}
        index_sql=db.execute("SELECT sql FROM sqlite_master WHERE name='formation_one_active'").fetchone()[0]
        matches={name:db.execute('SELECT rowid FROM '+name+' WHERE '+name+' MATCH ? ORDER BY rowid',('展示',)).fetchall() for name in ('memory_fts','retrieval_fts')}
        assert all(matches.values()) and before['embeddings'] and before['retrieval_embeddings']
        cold_clocks=db.execute('SELECT reserved_at_ms,cold_dispatched_at_ms FROM formation_attempts WHERE cold_dispatched_at_ms IS NOT NULL ORDER BY reserved_at_ms').fetchall()
        assert cold_clocks==[(200,250),(300,350)]
    real_files=module.files
    if fault:
        class Broken:
            def joinpath(self,name):return self
            def read_text(self,**options):return real_files('eidema').joinpath('schema.sql').read_text(**options)+'\nINVALID SYNTHETIC SQL;'
        monkeypatch.setattr(module,'files',lambda package:Broken())
        with pytest.raises(sqlite3.DatabaseError):MemoryStore(path)
        with sqlite3.connect(path) as db:
            assert all(db.execute('SELECT * FROM '+name).fetchall()==rows for name,rows in before.items())
            assert all(db.execute('PRAGMA table_info('+name+')').fetchall()==data for name,data in columns.items())
            assert db.execute("SELECT sql FROM sqlite_master WHERE name='formation_one_active'").fetchone()[0]==index_sql
        monkeypatch.setattr(module,'files',real_files)
    for _ in range(2):
        with MemoryStore(path) as store:
            for name,rows in before.items():
                expected=[]
                for row in rows:
                    data=list(row)
                    if name=='store_state':data[1]=12
                    if name=='formation_tasks':
                        if data[5]=='reserved':data[5]='unknown'
                        data.append(0)
                    if name=='formation_attempts' and data[10]=='reserved':data[10]='unknown'
                    expected.append(tuple(data))
                assert [tuple(r) for r in store._db.execute('SELECT * FROM '+name)]==expected
            for name,rowids in matches.items():
                assert [tuple(r) for r in store._db.execute('SELECT rowid FROM '+name+' WHERE '+name+' MATCH ? ORDER BY rowid',('展示',))]==rowids
            m=Maintenance(store)
            assert m.cold_status(500,max_runs=2).used==2
            assert [tuple(r) for r in store._db.execute('SELECT reserved_at_ms,cold_dispatched_at_ms FROM formation_attempts WHERE cold_dispatched_at_ms IS NOT NULL ORDER BY reserved_at_ms')]==cold_clocks
            assert all(m.task(legacy.A,row[0]).target_uses==() for row in store._db.execute('SELECT task_id FROM formation_tasks'))
            assert m.task(legacy.A,store._db.execute("SELECT task_id FROM formation_tasks WHERE stream_id='schema10-cold-reserved'").fetchone()[0]).input_roles==('incremental','context')
            with pytest.raises(MemoryConflict,match='task_target_uses_conflict'):
                m.prepare(legacy.A,'comparison-schema10-dependent','direct-comparison-v1',target_uses=['ordinary'])
            assert not store._db.execute('PRAGMA foreign_key_check').fetchall()
