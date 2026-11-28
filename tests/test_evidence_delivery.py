"""Whole declared records, actual read sets and output lifecycle; no providers."""
from dataclasses import replace
from pathlib import Path
import hashlib
import json
import sqlite3

import pytest

from eidema import (
    AccessScope, MemoryScope, SourceSpan, SourceContent, SourceInput, SourceChange,
    MemoryStore, Maintenance, Candidates, CandidateDraft, CandidateReference,
    EvidenceQuote, ComparisonDraft, RecallReference, OutputReadSet, EvidenceDelivery,
    EvidenceLimits, BudgetWindow, Usage, Retrieval, format_recorded_time,
    MemoryConflict, MemoryNotFound, MemoryValidationError,
)

A = AccessScope("evidence-user", "role", "project")
S = MemoryScope("character", A.user_id, A.character_id)
LIMITS = EvidenceLimits(100, 100000, 400000, 100000)


class Harness:
    def __init__(self, path):
        self.path = path
        self.store = MemoryStore(path)
        self.m, self.c = Maintenance(self.store), Candidates(self.store)
        self.e = EvidenceDelivery(self.store)
        self.m.register_stream(A, "stream", S)
        self.m.configure_budget(BudgetWindow("budget", 0, 100000, 1000, Usage(100000,100000,100000)))
        self.texts, self.calls, self.hook = {}, [], None

    def feed(self, key, *, text="complete source", revision=1, stream="stream", scope=S,
             lookup=True, formation=True, mask=3, action="upsert", recorded=None, policy="p"):
        self.m.register_stream(A, stream, scope)
        source = key if isinstance(key, SourceSpan) else SourceSpan("evidence", key, revision)
        position = self.m.progress(A, stream, "pipeline").received_position + 1
        self.m.append_changes(A, stream, [SourceChange(position,source,action,formation,policy,recorded,lookup,mask)])
        self.texts[source] = text
        return source

    def pin(self, source):
        row = self.store._db.execute("SELECT stream_id FROM source_states WHERE namespace=? AND record_key=?", (source.namespace,source.record_key)).fetchone()
        return self.m.lookup_input(A, row[0], source)

    def read(self, item, **limits):
        assert not self.store._db.in_transaction
        self.calls.append(item)
        if self.hook:
            value = self.hook(item)
            if value is not None: return value
        return SourceContent(item.source,self.texts[item.source],"user","synthetic-sender")

    def assemble(self, refs, **kwargs):
        return self.e.assemble(A, refs, limits=kwargs.pop("limits",LIMITS),reader=self,
            authorized=kwargs.pop("authorized",lambda:True),count_tokens=kwargs.pop("count_tokens",len),now_ms=10,**kwargs)

    def form(self, drafts, *, pipeline="pipeline"):
        task = self.m.prepare(A,"stream",pipeline)
        attempt = self.m.reserve_attempt(A,task.task_id,reservation_key="one",window_id="budget",reserved=Usage(1,1,1),now_ms=1).attempt
        result = self.c.commit(A,attempt.attempt_id,drafts,canonical_texts=self.texts,now_ms=2)
        return [self.c.detail(A,r.candidate_id) for r in result.candidates]

    def saved(self, *, source=None, item="saved"):
        result = self.store.remember(A,S,operation_id=item,item_id="one",text="independent explicit",source=source,now_ms=1)
        return RecallReference(result.memory_id,result.row_version)

    def output(self, key, *, sources=(), memories=(), outputs=()):
        reads = self.store.capture_read_set(A,sources=sources,memories=memories,outputs=outputs,now_ms=3)
        output = SourceSpan("outputs",key,1)
        self.store.register_output_use(A,reads,source=output,now_ms=3)
        return output,reads


@pytest.fixture
def h(tmp_path):
    value=Harness(tmp_path/"evidence.sqlite")
    try: yield value
    finally: value.store.close()


FIXTURE=json.loads((Path(__file__).parent/"fixtures/evidence-selected-p4.json").read_text(encoding="utf-8"))


def test_lookup_preflight_uses_current_store_authority_without_reading_a_body(h):
    note = h.saved()
    raw = h.feed("raw")
    pin = h.pin(raw)
    assert h.e.can_deliver(A, note)
    assert h.e.can_deliver(A, pin)
    assert not h.e.can_deliver(replace(A, character_id="other-role"), note)
    assert not h.e.can_deliver(A, replace(note, row_version=2))
    h.feed(raw, lookup=False)
    assert not h.e.can_deliver(A, pin)
    assert h.e.can_deliver(A, note)
    assert not h.calls


@pytest.mark.parametrize("case",FIXTURE["cases"],ids=lambda c:c["case"])
def test_selected_p4_delivers_exact_declared_records_without_rewriting(h,case):
    assert FIXTURE["source_sha256"]=="919abea2109c0581bee14d65a5cb8f7ea97f7750210636220c5d8ed8b68ea14b"
    by_alias={}
    for record in case["records"]:
        source=h.feed(SourceSpan(**record["source"]),text=record["text"],recorded=record["recorded_at_ms"])
        by_alias[record["source_id"]]=source
    item=case["original_item"]
    def quote(ref): return EvidenceQuote(by_alias[ref["source_id"]],ref["quote"])
    supports=tuple(quote(r) for r in item.get("support",[]))
    comparison=ComparisonDraft(item["comparison_kind"],quote(item["left"]),quote(item["right"])) if "comparison_kind" in item else None
    if comparison and not supports:supports=(comparison.left,comparison.right)
    draft=CandidateDraft("p4",item["statement"],item.get("kind","hypothesis"),supports,
        transitions=tuple(quote(r) for r in item.get("transition_evidence",[])),comparison=comparison)
    candidate=h.form([draft])[0]
    ref=CandidateReference(candidate.candidate_id,candidate.row_version)
    denied=h.assemble([ref])
    assert denied.groups[0].status=="unavailable" and not h.calls
    result=h.assemble([ref],review_pending=True)
    assert result.groups[0].status=="complete"
    assert {i.source.record_key for i in result.read_set.sources}==set(case["expected_records"])
    body=json.loads(result.payload)
    assert {r["text"] for r in body["records"]}=={h.texts[i.source] for i in result.read_set.sources}
    assert not result.read_set.memories
    assert candidate.text==item["statement"] and h.c.detail(A,candidate.candidate_id).state=="pending"
    assert candidate.candidate_id not in result.payload and "namespace" not in result.payload and "recorded_at_ms" not in result.payload
    for edge in result.groups[0].highlights:
        assert h.texts[SourceSpan(edge.source.namespace,edge.source.record_key,edge.source.revision)][edge.source.start_cp:edge.source.end_cp]
    if case["case"]=="invented_event_date":
        assert "2026-10-27T08:04:00Z" in result.payload and "今天" in result.payload
    if case["case"]=="missing_dough_antecedent":
        assert "二倍" not in result.payload


def test_joint_budget_dedup_skip_large_group_and_exact_final_json_count(h):
    a=h.feed("a",text="a"*300)
    b=h.feed("b",text="b"*300)
    c=h.feed("c",text="small")
    drafts=[CandidateDraft("large","unchanged","fact",(EvidenceQuote(a,"a"*300),EvidenceQuote(b,"b"*300))),
            CandidateDraft("small","unchanged","fact",(EvidenceQuote(c,"small"),))]
    candidates=h.form(drafts)
    refs=[CandidateReference(x.candidate_id,x.row_version) for x in candidates]
    result=h.assemble(refs,review_pending=True,limits=replace(LIMITS,max_sources=1))
    assert [g.status for g in result.groups]==["omitted","complete"]
    assert result.read_set.sources==(h.pin(c),) and h.calls==[h.pin(c)]
    single=h.assemble([refs[0]],review_pending=True,limits=replace(LIMITS,max_sources=2))
    assert single.source_count==2
    both=h.assemble([refs[0],refs[0]],review_pending=True,limits=replace(LIMITS,max_sources=2))
    assert both.source_count==2 and len(json.loads(both.payload)["groups"])==2
    counts=[]
    result=h.assemble(refs,review_pending=True,limits=replace(LIMITS,max_tokens=800),count_tokens=lambda text:counts.append(text) or len(text))
    assert result.groups[0].status=="omitted" and result.groups[1].status=="complete"
    assert result.tokens==len(result.payload) and result.utf8_bytes==len(result.payload.encode()) and result.payload in counts


def test_shared_reader_failure_is_not_retried_and_independent_group_survives(h):
    a=h.feed("bad")
    b=h.feed("good")
    def hook(item):
        if item.source==a: raise ValueError("private reader detail")
    h.hook=hook
    result=h.assemble([h.pin(a),h.pin(a),h.pin(b)])
    assert [g.status for g in result.groups]==["unavailable","unavailable","complete"]
    assert sum(i.source==a for i in h.calls)==1 and result.read_set.sources==(h.pin(b),)
    assert "private reader detail" not in str(result)


def test_reader_oversized_return_consumes_input_bound_and_cannot_unlock_more_reads(h):
    a=h.pin(h.feed("a"))
    b=h.pin(h.feed("b"))
    h.hook=lambda item:SourceContent(item.source,"oversized body")
    result=h.assemble([a,b],limits=replace(LIMITS,read_chars=3,read_bytes=3))
    assert len(h.calls)==1 and not result.read_set.sources
    assert result.groups[0].code=="invalid_source_content" and result.groups[1].code=="reader_budget"


@pytest.mark.parametrize("failure",["denied","callback","lookup","exclude","role","ordinary"])
def test_permission_denial_precedes_reader(h,failure):
    source=h.feed("private",lookup=failure!="lookup",mask=3)
    if failure=="lookup":
        row=h.store._db.execute("SELECT * FROM source_states").fetchone()
        ref=SourceInput(source,row["state_version"],row["policy_revision"],row["recorded_at_ms"])
    else:ref=h.pin(source)
    if failure=="exclude":h.c.exclude_sources(A,"stream",[replace(source,start_cp=2,end_cp=4)])
    if failure=="role":
        result=h.e.assemble(replace(A,character_id="other"),[ref],limits=LIMITS,reader=h,authorized=lambda:True,count_tokens=len,now_ms=1)
        assert result.groups[0].status=="unavailable"
    else:
        def fail(): raise ValueError("private callback")
        try:result=h.assemble([ref],authorized=fail if failure=="callback" else lambda:failure!="denied",purpose="ordinary" if failure=="ordinary" else "lookup")
        except (MemoryConflict,MemoryValidationError):pass
        else:assert result.groups[0].status=="unavailable"
    assert not h.calls


@pytest.mark.parametrize("moment",["reader","counter","after"])
@pytest.mark.parametrize("change",["revision","clock","lookup"])
def test_source_snapshot_races_block_old_delivery_or_registration(h,moment,change):
    source=h.feed("race",text="original")
    item=h.pin(source)
    def mutate():
        h.feed("race",revision=2 if change=="revision" else 1,recorded=1 if change=="clock" else None,lookup=change!="lookup")
    def hook(_):mutate()
    if moment=="reader":h.hook=hook
    calls=0
    def count(text):
        nonlocal calls
        calls+=1
        assert not h.store._db.in_transaction
        if moment=="counter" and calls==2:mutate()
        return len(text)
    if moment=="after":
        result=h.assemble([item],count_tokens=count)
        mutate()
        with pytest.raises((MemoryConflict,MemoryNotFound)):
            h.store.register_output_use(A,result.read_set,source=SourceSpan("out","race",1),now_ms=11)
    else:
        with pytest.raises((MemoryConflict,MemoryNotFound)):
            h.assemble([item],count_tokens=count)
    assert not h.store._db.execute("SELECT 1 FROM output_bindings").fetchone()


def test_unrelated_change_and_memory_selection_are_not_actual_memory_reads(h):
    a=h.feed("a",text="first")
    b=h.feed("b",text="second")
    ref=h.saved(source=replace(a,start_cp=0,end_cp=5))
    def count(text):
        if "first" in text:h.feed("b",revision=2,text="changed unrelated")
        return len(text)
    result=h.assemble([ref],count_tokens=count)
    assert result.read_set==OutputReadSet(sources=(h.pin(a),))
    assert b not in {i.source for i in result.read_set.sources}


def test_derived_permission_never_authorizes_raw_memory_evidence(h):
    source=h.feed("derived-only",lookup=False,mask=3)
    ref=h.saved(source=source)
    result=h.assemble([ref])
    assert result.groups[0].status=="unavailable" and not h.calls


def test_counter_change_to_selection_memory_fails_end_revalidation(h):
    source=h.feed("source")
    ref=h.saved(source=source)
    def count(text):
        if "complete source" in text:
            h.store.correct(A,ref.memory_id,1,operation_id="change",item_id="one",text="changed",mode="change",now_ms=5)
        return len(text)
    with pytest.raises((MemoryConflict,MemoryNotFound)):
        h.assemble([ref],count_tokens=count)


@pytest.mark.parametrize("value,expected",[(None,("unknown",None)),(0,("known","1970-01-01T00:00:00Z")),
    (1793088240000,("known","2026-10-27T08:04:00Z")),(1793088240001,("known","2026-10-27T08:04:00.001Z")),
    (253402300799999,("known","9999-12-31T23:59:59.999Z")),(253402300800000,("out_of_range",None)),(2**63-1,("out_of_range",None))])
def test_recorded_time_integer_utc_bounds(value,expected):
    result=format_recorded_time(value)
    assert (result.status,result.utc)==expected


@pytest.mark.parametrize("value",[-1,True,1.5,"0",2**63])
def test_recorded_time_invalid_values_are_content_free(value):
    with pytest.raises(MemoryValidationError,match="invalid_recorded_at_ms"):format_recorded_time(value)


def test_unicode_crlf_unique_quotes_and_bad_projection(h):
    source=h.feed("unicode",text="先🙂\r\n唯一の引用。後")
    candidate=h.form([CandidateDraft("one","unchanged","fact",(EvidenceQuote(source,"🙂\r\n唯一"),))])[0]
    ref=CandidateReference(candidate.candidate_id,1)
    result=h.assemble([ref],review_pending=True)
    assert json.loads(result.payload)["records"][0]["text"]==h.texts[source]
    h.texts[source]="先🙂\r\n唯一 xx 🙂\r\n唯一"
    result=h.assemble([ref],review_pending=True)
    assert result.groups[0].status=="unavailable" and not result.read_set.sources


@pytest.mark.parametrize("failure",["exception","negative","bool","unicode"])
def test_counter_and_reader_errors_are_content_free(h,failure):
    item=h.pin(h.feed("error"))
    if failure=="unicode":
        h.hook=lambda i:SourceContent(i.source,"bad\ud800")
        result=h.assemble([item])
        assert result.groups[0].code=="invalid_source_content"
    else:
        def count(_):
            if failure=="exception":raise ValueError("sensitive")
            return -1 if failure=="negative" else True
        with pytest.raises(MemoryValidationError,match="evidence_token_count_failed"):h.assemble([item],count_tokens=count)
