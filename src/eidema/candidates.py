"""Atomic pending proposals, exact source coordinates and transactional purge.

Pending proposals are not adopted memories or execution authority. A trusted
Host can separately confirm a user's explicit save or rejection.
Full formation read sets remain in formation_inputs, separate from each item's
jointly necessary evidence. No canonical source text or quote is persisted here.
"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Literal
from uuid import uuid4

from .maintenance import Maintenance, Usage, Attempt, BudgetStatus, _integer, _usage
from .models import AccessScope, MemoryScope, SourceSpan, OperationResult, MemoryConflict, MemoryNotFound, MemoryValidationError
from .sources import _identity, _validate_source, locate_source_quote


_MAX_CANDIDATES = 64
_MAX_EVIDENCE = 256
_MAX_BODY_CHARS = 131072
_MAX_QUOTE_CHARS = 131072
_MAX_CANONICAL_CHARS = 1_000_000
_KINDS = ("fact", "preference", "instruction", "event", "proposal", "hypothesis")


@dataclass(frozen=True)
class EvidenceQuote:
    source: SourceSpan
    quote: str


@dataclass(frozen=True)
class CandidateDraft:
    item_key: str
    text: str
    kind: str
    supports: tuple[EvidenceQuote, ...]
    condition: str | None = None
    transitions: tuple[EvidenceQuote, ...] = ()


@dataclass(frozen=True)
class CandidateEvidence:
    role: Literal["support", "transition"]
    group: int
    source: SourceSpan


@dataclass(frozen=True)
class CandidateReference:
    candidate_id: str
    row_version: int


@dataclass(frozen=True)
class Candidate:
    candidate_id: str
    task_id: str
    attempt_id: str
    item_key: str
    scope: MemoryScope
    text: str | None
    kind: str
    condition: str | None
    created_at_ms: int
    row_version: int
    state: str
    invalid_reason: str | None
    index_state: str
    evidence: tuple[CandidateEvidence, ...]
    review_state: Literal["pending", "accepted", "rejected"] = "pending"
    reviewed_at_ms: int | None = None
    memory_id: str | None = None


@dataclass(frozen=True)
class CandidateCommitResult:
    status: str
    candidates: tuple[CandidateReference, ...]
    attempt: Attempt
    budget: BudgetStatus
    replayed: bool


def _purge_targets(store, source_targets, parameters, reason):
    """Private fixed-SQL hook: caller already owns the store transaction."""
    db = store._db
    # Clearing one item's body also clears its batch's content-derived replay
    # fingerprint. Surviving independent items retain their own pending bodies.
    cleared = db.execute("UPDATE candidate_submissions SET fingerprint=NULL WHERE fingerprint IS NOT NULL AND attempt_id IN (SELECT target.attempt_id " + source_targets + ")", parameters).rowcount
    # Filter pending rows inside the source-driven selection. The outer UPDATE
    # then addresses candidate primary keys rather than scanning all pending work.
    purged = db.execute("UPDATE candidates SET text=NULL,condition_text=NULL,state='invalidated',invalid_reason=?,index_state='inactive',row_version=row_version+1 WHERE candidate_id IN (SELECT target.candidate_id " + source_targets + " AND target.state='pending')", (reason, *parameters)).rowcount
    if cleared or purged:
        db.execute("UPDATE store_state SET cleanup_pending=1")
        store._change()


def _invalidate_exclusions(store, access, sources, reason="source_excluded"):
    # Every formation input is whole-record. Existing _check_origin excludes a
    # whole input on any matching record exclusion, conservatively across
    # revisions without a Host-authorized position mapping. Do not add exclusions
    # for the other independent supports whose pending output is being purged.
    for source in sources:
        # CROSS JOIN keeps candidate lookup behind the indexed source read set;
        # otherwise a pending-state index can pull unrelated work into the scan.
        _purge_targets(store, "FROM formation_inputs i JOIN formation_tasks t ON t.task_id=i.task_id JOIN source_streams s ON s.stream_id=t.stream_id CROSS JOIN candidates target WHERE target.task_id=i.task_id AND i.namespace=? AND i.record_key=? AND s.user_id=?",
                     (source.namespace, source.record_key, access.user_id), reason)


def _invalidate_retirements(store, access, sources):
    # This is the exact revision/half-open overlap relation of store._overlap.
    # Unlike privacy exclusions, lifecycle retirement follows each item's own
    # support/transition coordinates and never the rest of its formation read set.
    for source in sources:
        # A whole-record cache contains every fragment of this revision. A
        # disjoint independently evidenced candidate may still remain pending.
        store._db.execute("DELETE FROM retrieval_documents WHERE target_kind='source' AND namespace=? AND record_key=? AND revision=? AND stream_id IN (SELECT stream_id FROM source_streams WHERE user_id=?)",
                          (source.namespace, source.record_key, source.revision, access.user_id))
        _purge_targets(store, "FROM candidate_evidence e JOIN candidates target ON target.candidate_id=e.candidate_id JOIN formation_tasks t ON t.task_id=target.task_id JOIN source_streams s ON s.stream_id=t.stream_id WHERE e.namespace=? AND e.record_key=? AND e.revision=? AND (? IS NULL OR e.start_cp IS NULL OR (e.start_cp<? AND e.end_cp>?)) AND s.user_id=?",
                     (source.namespace, source.record_key, source.revision, source.start_cp, source.end_cp, source.start_cp, access.user_id), "source_retired")


def _invalidate_source_change(store, access, old, change):
    # Called for EACH accepted effective event, including intermediate withdrawal
    # or revocation in a batch. Comparing only the final state would miss ABA.
    privacy = (change.action == "withdraw" or (old is not None and (
        old["formation_allowed"] != int(change.formation_allowed)
        or old["policy_revision"] != change.policy_revision)))
    if privacy:
        _invalidate_exclusions(store, access, (change.source,), "source_withdrawn" if change.action == "withdraw" else "source_policy_changed")
    elif old is not None and (old["revision"] != change.source.revision or old["recorded_at_ms"] != change.recorded_at_ms):
        _invalidate_retirements(store, access, (SourceSpan(change.source.namespace, change.source.record_key, old["revision"]),))


class Candidates:
    """Pending proposals and Host-confirmed, single-item explicit review."""

    def __init__(self, store):
        self._store = store
        self._maintenance = Maintenance(store)

    @property
    def _db(self):
        return self._store._db

    def _receipt(self, access, attempt_id, status, replayed):
        attempt = self._maintenance._attempt(self._maintenance._attempt_row(access, attempt_id))
        references = tuple(CandidateReference(row[0], row[1]) for row in self._db.execute("SELECT candidate_id,row_version FROM candidates WHERE attempt_id=? ORDER BY item_key", (attempt_id,)))
        return CandidateCommitResult(status, references, attempt, self._maintenance._budget(attempt.window_id), replayed)

    def _compile(self, task, drafts, canonical_texts, now_ms):
        if not isinstance(drafts, (list, tuple)):
            raise MemoryValidationError("invalid_candidate_batch")
        drafts = tuple(drafts)
        if not 1 <= len(drafts) <= _MAX_CANDIDATES:
            raise MemoryValidationError("invalid_candidate_batch")
        frozen = []
        for draft in drafts:
            if not isinstance(draft, CandidateDraft) or not isinstance(draft.supports, (list, tuple)) or not isinstance(draft.transitions, (list, tuple)):
                raise MemoryValidationError("invalid_candidate_draft")
            frozen.append(replace(draft, supports=tuple(draft.supports), transitions=tuple(draft.transitions)))
        if not isinstance(canonical_texts, Mapping):
            raise MemoryValidationError("invalid_canonical_sources")
        canonical_texts = dict(canonical_texts)
        fixed = {item.source for item in task.inputs}
        if len(canonical_texts) > len(fixed):
            raise MemoryValidationError("candidate_source_not_in_task")
        canonical_chars = 0
        for source, text in canonical_texts.items():
            _validate_source(source)
            if source not in fixed:
                raise MemoryValidationError("candidate_source_not_in_task")
            if not isinstance(text, str):
                raise MemoryValidationError("invalid_source_text")
            canonical_chars += len(text)
        if canonical_chars > _MAX_CANONICAL_CHARS:
            raise MemoryValidationError("candidate_canonical_limit")
        compiled = []
        keys = set()
        bodies = quotes = evidence_count = 0
        for draft in frozen:
            _identity(draft.item_key)
            if draft.item_key in keys:
                raise MemoryValidationError("duplicate_candidate_item")
            keys.add(draft.item_key)
            if draft.kind not in _KINDS:
                raise MemoryValidationError("invalid_candidate_kind")
            # Reuse M1's text/condition bounds, but kind is an organization label.
            self._store._input(draft.text, draft.condition, "fact", now_ms, None)
            bodies += len(draft.text) + len(draft.condition or "")
            if bodies > _MAX_BODY_CHARS:
                raise MemoryValidationError("candidate_body_limit")
            if not draft.supports:
                raise MemoryValidationError("candidate_support_required")
            evidence = []
            for role, group in (("support", draft.supports), ("transition", draft.transitions)):
                for quotation in group:
                    if not isinstance(quotation, EvidenceQuote):
                        raise MemoryValidationError("invalid_candidate_evidence")
                    source = quotation.source
                    _validate_source(source)
                    if source not in fixed:
                        raise MemoryValidationError("candidate_source_not_in_task")
                    if source not in canonical_texts:
                        raise MemoryValidationError("candidate_source_text_missing")
                    if not isinstance(quotation.quote, str):
                        raise MemoryValidationError("invalid_quote")
                    evidence_count += 1
                    quotes += len(quotation.quote)
                    if evidence_count > _MAX_EVIDENCE or quotes > _MAX_QUOTE_CHARS:
                        raise MemoryValidationError("candidate_evidence_limit")
                    span = locate_source_quote(source, canonical_texts[source], quotation.quote)
                    evidence.append(CandidateEvidence(role, 0, span))
            compiled.append((draft, tuple(evidence)))
        # Item/edge ordering carries no semantics; stable item keys and compiled
        # coordinates define replay. Never hash canonical text or raw quotes.
        fingerprint = self._store._fingerprint([
            [draft.item_key, draft.text, draft.kind, draft.condition,
             sorted([edge.role, edge.group, edge.source.namespace, edge.source.record_key,
                     edge.source.revision, edge.source.start_cp, edge.source.end_cp] for edge in edges)]
            for draft, edges in sorted(compiled, key=lambda item: item[0].item_key)])
        return tuple(compiled), fingerprint

    def commit(self, access: AccessScope, attempt_id: str, drafts: Sequence[CandidateDraft], *,
               canonical_texts: Mapping[SourceSpan, str], now_ms: int, actual: Usage | None = None) -> CandidateCommitResult:
        """Submit one complete NONEMPTY result, pending review, never adoption.

        Final known usage is settled independently before structural validation.
        Bad/stale output therefore cannot erase a real external charge. Database
        failures during body commit leave at least the original reservation.
        """
        if actual is not None:
            _usage(actual)
            self._maintenance.settle_usage(access, attempt_id, actual)
        _integer(now_ms, "now_ms")
        with self._store._lock:
            self._store._check()
            attempt = self._maintenance._attempt_row(access, attempt_id)
            task = self._maintenance._task(self._maintenance._task_row(access, attempt["task_id"]))
            existing = self._db.execute("SELECT fingerprint FROM candidate_submissions WHERE attempt_id=?", (attempt_id,)).fetchone()
            if existing is not None and existing[0] is None:
                return self._receipt(access, attempt_id, "retired", True)
            if attempt["outcome"] == "no_candidates":
                raise MemoryConflict("attempt_completion_kind_conflict")
            if existing is None and attempt["outcome"] != "reserved":
                return self._receipt(access, attempt_id, "stale", True)
        # Freeze and locate outside the owner lock; no model or large quote scan
        # runs inside a write transaction. The fixed task is rechecked below.
        compiled, fingerprint = self._compile(task, drafts, canonical_texts, now_ms)
        with self._store._lock:
            self._store._check()
            with self._store._transaction():
                attempt = self._maintenance._attempt_row(access, attempt_id)
                existing = self._db.execute("SELECT fingerprint FROM candidate_submissions WHERE attempt_id=?", (attempt_id,)).fetchone()
                if existing is not None:
                    if existing[0] is None:
                        return self._receipt(access, attempt_id, "retired", True)
                    if existing[0] != fingerprint:
                        raise MemoryConflict("candidate_submission_conflict")
                    return self._receipt(access, attempt_id, "committed", True)
                if attempt["outcome"] == "no_candidates":
                    raise MemoryConflict("attempt_completion_kind_conflict")
                row = self._maintenance._task_row(access, attempt["task_id"])
                task = self._maintenance._task(row)
                valid = (attempt["outcome"] == "reserved" and task.state == "reserved"
                         and row["current_attempt_id"] == attempt_id and self._maintenance._current(access, task))
                if not valid:
                    if attempt["outcome"] == "reserved":
                        self._db.execute("UPDATE formation_attempts SET outcome='stale' WHERE attempt_id=?", (attempt_id,))
                        if task.state not in ("done", "stale"):
                            self._db.execute("UPDATE formation_tasks SET state='stale' WHERE task_id=?", (task.task_id,))
                    return self._receipt(access, attempt_id, "stale", False)
                self._db.execute("INSERT INTO candidate_submissions(attempt_id,fingerprint) VALUES(?,?)", (attempt_id, fingerprint))
                for draft, edges in compiled:
                    candidate_id = uuid4().hex
                    self._db.execute("INSERT INTO candidates(candidate_id,task_id,attempt_id,item_key,text,kind,condition_text,created_at_ms) VALUES(?,?,?,?,?,?,?,?)", (candidate_id, task.task_id, attempt_id, draft.item_key, draft.text, draft.kind, draft.condition, now_ms))
                    for ordinal, edge in enumerate(edges):
                        source = edge.source
                        self._db.execute("INSERT INTO candidate_evidence(candidate_id,ordinal,role,group_no,namespace,record_key,revision,start_cp,end_cp) VALUES(?,?,?,?,?,?,?,?,?)", (candidate_id, ordinal, edge.role, edge.group, source.namespace, source.record_key, source.revision, source.start_cp, source.end_cp))
                self._db.execute("UPDATE formation_attempts SET outcome='candidates' WHERE attempt_id=?", (attempt_id,))
                self._maintenance._advance(task)
                self._store._change()
                return self._receipt(access, attempt_id, "committed", False)

    def _candidate(self, row):
        edges = tuple(CandidateEvidence(edge["role"], edge["group_no"], SourceSpan(edge["namespace"], edge["record_key"], edge["revision"], edge["start_cp"], edge["end_cp"]))
                      for edge in self._db.execute("SELECT * FROM candidate_evidence WHERE candidate_id=? ORDER BY ordinal", (row["candidate_id"],)))
        review = self._db.execute("SELECT memory_id,reviewed_at_ms FROM operations WHERE candidate_id=?", (row["candidate_id"],)).fetchone()
        return Candidate(row["candidate_id"], row["task_id"], row["attempt_id"], row["item_key"],
                         MemoryScope(row["scope_kind"], row["user_id"], row["character_id"], row["project_id"]),
                         row["text"], row["kind"], row["condition_text"], row["created_at_ms"], row["row_version"],
                         row["state"], row["invalid_reason"], row["index_state"], edges,
                         row["state"] if row["state"] in ("accepted", "rejected") else "pending",
                         review["reviewed_at_ms"] if review else None, review["memory_id"] if review else None)

    def _review_eligible(self, access, candidate):
        """Recheck privacy read-set and necessary evidence, never task cursor.

        Formation is already done. Ordinary changes to independently read
        material don't retire an item; privacy changes still cover the read-set.
        """
        inputs = self._db.execute("SELECT i.*,q.stream_id,q.action,q.formation_allowed,q.policy_revision current_policy,q.revision current_revision,q.recorded_at_ms current_recorded FROM formation_inputs i LEFT JOIN source_states q ON q.namespace=i.namespace AND q.record_key=i.record_key WHERE i.task_id=?", (candidate.task_id,)).fetchall()
        necessary = {(edge.source.namespace, edge.source.record_key) for edge in candidate.evidence}
        stream = self._db.execute("SELECT stream_id FROM formation_tasks WHERE task_id=?", (candidate.task_id,)).fetchone()[0]
        for item in inputs:
            source = SourceSpan(item["namespace"], item["record_key"], item["revision"])
            self._store._check_origin(access, source)
            if (item["stream_id"] != stream or item["action"] != "upsert" or not item["formation_allowed"]
                    or item["current_policy"] != item["policy_revision"]):
                raise MemoryConflict("stale_candidate_reference")
            if (source.namespace, source.record_key) in necessary and (
                    item["current_revision"] != source.revision or item["current_recorded"] != item["recorded_at_ms"]):
                raise MemoryConflict("stale_candidate_reference")
        for retirement in self._store.source_retirements(access):
            retired = retirement.source
            for edge in candidate.evidence:
                source = edge.source
                if (source.namespace == retired.namespace and source.record_key == retired.record_key
                        and source.revision == retired.revision and (retired.start_cp is None
                        or (source.start_cp < retired.end_cp and source.end_cp > retired.start_cp))):
                    raise MemoryConflict("stale_candidate_reference")

    def accept(self, access: AccessScope, candidate_id: str, expected_version: int, *,
               operation_id: str, item_id: str, memory_kind: str, now_ms: int) -> OperationResult:
        """Save exactly the displayed proposal as an independent explicit M1 item.

        The trusted Host authenticates access and confirms the user's decision
        and explicit M1 kind. Candidate category is never a fact certification.
        """
        if memory_kind not in ("fact", "preference", "instruction", "event"):
            raise MemoryValidationError("invalid_kind")
        return self._review(access, candidate_id, expected_version, operation_id, item_id, now_ms, memory_kind)

    def reject(self, access: AccessScope, candidate_id: str, expected_version: int, *,
               operation_id: str, item_id: str, now_ms: int) -> OperationResult:
        """Retire one displayed proposal; do not exclude its source or siblings."""
        return self._review(access, candidate_id, expected_version, operation_id, item_id, now_ms, None)

    def _review(self, access, candidate_id, expected_version, operation_id, item_id, now_ms, memory_kind):
        self._store._access(access)
        self._store._key(operation_id, item_id)
        _identity(candidate_id)
        _integer(expected_version, "expected_version", 1)
        _integer(now_ms, "now_ms")
        decision = "accepted" if memory_kind is not None else "rejected"
        kind = "candidate_accept" if memory_kind is not None else "candidate_reject"
        # No content-derived fingerprint: exact parameter replay stays possible
        # after erasure without retaining a hash of the forgotten assertion.
        fp = self._store._fingerprint([kind, candidate_id, expected_version, memory_kind])
        with self._store._lock:
            self._store._check()
            with self._store._transaction():
                replay = self._store._replay(access, operation_id, item_id, fp, kind)
                if replay:
                    return replay
                candidate = self.detail(access, candidate_id)
                if candidate.state != "pending" or candidate.row_version != expected_version:
                    raise MemoryConflict("stale_candidate_reference")
                mid = None
                if memory_kind is not None:
                    self._review_eligible(access, candidate)
                    self._store._input(candidate.text, candidate.condition, memory_kind, now_ms, None)
                    mid = self._store._insert(candidate.scope, candidate.text, memory_kind, candidate.condition, None, now_ms)
                    self._db.execute("INSERT INTO origins(memory_id,candidate_id) VALUES(?,?)", (mid, candidate_id))
                self._store._record(access, operation_id, item_id, kind, mid, decision, fp,
                                    candidate_id=candidate_id, reviewed_at_ms=now_ms)
                self._db.execute("UPDATE candidates SET state=?,text=NULL,condition_text=NULL,index_state='inactive',row_version=row_version+1 WHERE candidate_id=?", (decision, candidate_id))
                self._db.execute("UPDATE candidate_submissions SET fingerprint=NULL WHERE attempt_id=?", (candidate.attempt_id,))
                self._db.execute("UPDATE store_state SET cleanup_pending=1")
                if mid is None:
                    self._store._change()
            clean = self._store.cleanup()
            return OperationResult(decision, mid, 1 if mid else None, False, "pending" if mid else None, not clean)

    def _read_query(self, access):
        self._store._access(access)
        where, parameters = self._store._where(access, "s")
        return ("SELECT c.*,s.scope_kind,s.user_id,s.character_id,s.project_id FROM candidates c JOIN formation_tasks t ON t.task_id=c.task_id JOIN source_streams s ON s.stream_id=t.stream_id WHERE " + where), parameters

    def detail(self, access: AccessScope, candidate_id: str) -> Candidate:
        _identity(candidate_id)
        with self._store._lock:
            self._store._check()
            sql, parameters = self._read_query(access)
            row = self._db.execute(sql + " AND c.candidate_id=?", (*parameters, candidate_id)).fetchone()
            if row is None:
                raise MemoryNotFound("candidate_not_found")
            return self._candidate(row)

    def list(self, access: AccessScope, *, limit: int = 100) -> tuple[Candidate, ...]:
        _integer(limit, "limit", 1, 1000)
        with self._store._lock:
            self._store._check()
            sql, parameters = self._read_query(access)
            return tuple(self._candidate(row) for row in self._db.execute(sql + " AND c.state='pending' ORDER BY c.created_at_ms,c.candidate_id LIMIT ?", (*parameters, limit)))

    def pending_index(self, access: AccessScope, *, limit: int = 100) -> tuple[CandidateReference, ...]:
        _integer(limit, "limit", 1, 1000)
        with self._store._lock:
            self._store._check()
            sql, parameters = self._read_query(access)
            return tuple(CandidateReference(row["candidate_id"], row["row_version"]) for row in self._db.execute(sql + " AND c.state='pending' AND c.index_state='pending' ORDER BY c.created_at_ms,c.candidate_id LIMIT ?", (*parameters, limit)))

    def exclude_sources(self, access: AccessScope, stream_id: str, sources: Sequence[SourceSpan]) -> bool:
        """Host-confirmed irreversible source exclusion; not M1 memory deletion.

        Returns whether managed cleanup completed. A busy cleanup stays durably
        observable through MemoryStore.status/cleanup and recovers on next owner.
        """
        if not isinstance(sources, (list, tuple)):
            raise MemoryValidationError("invalid_exclusion_batch")
        sources = tuple(sources)
        if not 1 <= len(sources) <= 1000:
            raise MemoryValidationError("invalid_exclusion_batch")
        for source in sources:
            _validate_source(source)
            if source is None:
                raise MemoryValidationError("invalid_source")
            _integer(source.revision, "source_revision", 1)
            if source.start_cp is not None:
                _integer(source.start_cp, "source_start")
                _integer(source.end_cp, "source_end", source.start_cp + 1)
        with self._store._lock:
            self._store._check()
            with self._store._transaction():
                self._maintenance._stream(access, stream_id)
                for source in sources:
                    if not self._db.execute("SELECT 1 FROM source_changes WHERE stream_id=? AND namespace=? AND record_key=? AND revision=? LIMIT 1", (stream_id, source.namespace, source.record_key, source.revision)).fetchone():
                        raise MemoryValidationError("exclusion_source_not_in_stream")
                    prior = self._db.execute("SELECT 1 FROM exclusions WHERE user_id=? AND namespace=? AND record_key=? AND revision=? AND start_cp IS ? AND end_cp IS ?", (access.user_id, source.namespace, source.record_key, source.revision, source.start_cp, source.end_cp)).fetchone()
                    if prior is None:
                        self._db.execute("INSERT INTO exclusions(user_id,namespace,record_key,revision,start_cp,end_cp) VALUES(?,?,?,?,?,?)", (access.user_id, source.namespace, source.record_key, source.revision, source.start_cp, source.end_cp))
                        self._db.execute("UPDATE store_state SET cleanup_pending=1")
                        self._store._change()
                _invalidate_exclusions(self._store, access, sources)
            return self._store.cleanup()
