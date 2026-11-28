"""Opt-in persistent reference Host; no application service or model transport.

This synthetic SQLite Host is an example of the source transaction boundary.
It is not an adapter for Amadeus JSON Sessions. One active Host process owns the
source journal; process restarts reopen the same two explicitly supplied files.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import sqlite3
import threading

from eidema import (
    AccessScope, EvidenceDelivery, EvidenceLimits, Maintenance, MemoryConflict,
    MemoryNotFound, MemoryScope, MemoryStore, MemoryValidationError, Retrieval,
    SourceChange, SourceContent, SourceOutbox, SourceSpan,
)


@dataclass(frozen=True)
class Session:
    stream_id: str
    access: AccessScope
    scope: MemoryScope


class PersistentHost:
    """Canonical records plus an Eidema owner, opened only by explicit opt-in.

    The source lock covers short canonical writes and metadata delivery. Never
    hold it, or a source/checkpoint transaction, across an executor/provider call.
    Executors should use ``authorized`` (composed with actual Host permission)
    so mutations during generation reach Eidema before its commit revalidation.
    """

    def __init__(self, source_path, memory_path, *, enabled=False, embedder=None):
        if enabled is not True:
            raise MemoryConflict("persistent_host_disabled")
        paths = tuple(Path(value) for value in (source_path, memory_path))
        if any(not value.is_absolute() for value in paths):
            raise MemoryValidationError("explicit_absolute_paths_required")
        if paths[0].resolve() == paths[1].resolve():
            raise MemoryValidationError("distinct_host_and_memory_paths_required")
        if any(not value.parent.is_dir() for value in paths):
            raise MemoryValidationError("existing_parent_directory_required")
        self._source_lock = threading.RLock()
        self.db = sqlite3.connect(paths[0], isolation_level=None, check_same_thread=False)
        try:
            self.db.execute("BEGIN")
            self.db.execute("""CREATE TABLE IF NOT EXISTS host_sessions (
                stream_id TEXT PRIMARY KEY, user_id TEXT NOT NULL,
                character_id TEXT, project_id TEXT, scope_kind TEXT NOT NULL,
                scope_character_id TEXT, scope_project_id TEXT,
                position INTEGER NOT NULL DEFAULT 0)""")
            self.db.execute("""CREATE TABLE IF NOT EXISTS host_records (
                stream_id TEXT NOT NULL, record_key TEXT NOT NULL,
                revision INTEGER NOT NULL, body TEXT, action TEXT NOT NULL,
                formation_allowed INTEGER NOT NULL, policy_revision TEXT NOT NULL,
                recorded_at_ms INTEGER, lookup_allowed INTEGER NOT NULL,
                derived_use_mask INTEGER NOT NULL, speaker_role TEXT NOT NULL,
                speaker_ref TEXT, PRIMARY KEY(stream_id,record_key))""")
            self.db.commit()
            self.outbox = SourceOutbox(self.db)
            self.store = MemoryStore(paths[1], embedder=embedder)
        except BaseException:
            self.db.rollback()
            self.db.close()
            raise
        self.maintenance = Maintenance(self.store)
        self.retrieval = Retrieval(self.store)

    @staticmethod
    def _identity(value):
        if not isinstance(value, str) or not value.strip() or len(value) > 1000:
            raise MemoryValidationError("invalid_host_identity")

    @staticmethod
    def _source(stream_id, key, revision):
        return SourceSpan("reference-host:" + stream_id, key, revision)

    def _session(self, stream_id):
        row = self.db.execute("SELECT * FROM host_sessions WHERE stream_id=?", (stream_id,)).fetchone()
        if row is None:
            raise MemoryNotFound("host_session_not_found")
        return Session(row[0], AccessScope(*row[1:4]), MemoryScope(row[4], row[1], *row[5:7]))

    def sessions(self):
        with self._source_lock:
            return tuple(self._session(row[0]) for row in self.db.execute(
                "SELECT stream_id FROM host_sessions ORDER BY stream_id").fetchall())

    def register_session(self, stream_id, access, scope=None):
        self._identity(stream_id)
        if not isinstance(access, AccessScope):
            raise MemoryValidationError("invalid_host_access")
        scope = scope or MemoryScope("character", access.user_id, access.character_id)
        if (scope.user_id != access.user_id
                or (scope.kind != "shared" and scope.character_id != access.character_id)
                or (scope.kind == "project" and scope.project_id != access.project_id)):
            raise MemoryConflict("host_session_scope_mismatch")
        binding = Session(stream_id, access, scope)
        with self._source_lock:
            self.db.execute("BEGIN")
            try:
                old = self.db.execute("SELECT 1 FROM host_sessions WHERE stream_id=?", (stream_id,)).fetchone()
                if old and self._session(stream_id) != binding:
                    raise MemoryConflict("host_session_rebound")
                self.outbox.initialize(stream_id, scope)
                self.db.execute("INSERT OR IGNORE INTO host_sessions VALUES(?,?,?,?,?,?,?,0)",
                    (stream_id, access.user_id, access.character_id, access.project_id,
                     scope.kind, scope.character_id, scope.project_id))
                self.db.commit()
            except BaseException:
                self.db.rollback()
                raise
        self.maintenance.register_stream(access, stream_id, scope)
        return binding

    def _commit(self, stream_id, key, text, *, revision, action,
                formation_allowed, policy_revision, recorded_at_ms, lookup_allowed,
                derived_use_mask, speaker_role, speaker_ref):
        self._identity(key)
        with self._source_lock:
            self.db.execute("BEGIN")
            try:
                self._session(stream_id)
                old = self.db.execute("SELECT revision,body,action,speaker_role,speaker_ref FROM host_records WHERE stream_id=? AND record_key=?", (stream_id, key)).fetchone()
                if revision is None:
                    revision = old[0] + 1 if old else 1
                if type(revision) is not int or revision < 1:
                    raise MemoryValidationError("invalid_host_revision")
                if old and revision < old[0]:
                    raise MemoryConflict("host_revision_went_backwards")
                if old and revision == old[0] and action == "upsert" and (text, speaker_role, speaker_ref) != (old[1], old[3], old[4]):
                    raise MemoryConflict("host_body_requires_new_revision")
                if action == "upsert" and (not isinstance(text, str) or not text):
                    raise MemoryValidationError("nonempty_host_body_required")
                position = self.db.execute("SELECT position FROM host_sessions WHERE stream_id=?", (stream_id,)).fetchone()[0] + 1
                source = self._source(stream_id, key, revision)
                change = SourceChange(position, source, action, formation_allowed,
                    policy_revision, recorded_at_ms, lookup_allowed, derived_use_mask)
                self.db.execute("INSERT INTO host_records VALUES(?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(stream_id,record_key) DO UPDATE SET revision=excluded.revision,body=excluded.body,action=excluded.action,formation_allowed=excluded.formation_allowed,policy_revision=excluded.policy_revision,recorded_at_ms=excluded.recorded_at_ms,lookup_allowed=excluded.lookup_allowed,derived_use_mask=excluded.derived_use_mask,speaker_role=excluded.speaker_role,speaker_ref=excluded.speaker_ref",
                    (stream_id, key, revision, text if action == "upsert" else None,
                     action, int(formation_allowed), policy_revision, recorded_at_ms,
                     int(lookup_allowed), derived_use_mask, speaker_role, speaker_ref))
                self.outbox.append(stream_id, [change])
                self.db.execute("UPDATE host_sessions SET position=? WHERE stream_id=?", (position, stream_id))
                self.db.commit()
                return source
            except BaseException:
                self.db.rollback()
                raise

    def put(self, stream_id, key, text, *, revision=None, formation_allowed=True,
            policy_revision="reference-policy-v1", recorded_at_ms=None,
            lookup_allowed=True, derived_use_mask=3, speaker_role="user", speaker_ref=None):
        """Submit/revise one whole record; text/speaker changes require a new revision."""
        return self._commit(stream_id, key, text, revision=revision, action="upsert",
            formation_allowed=formation_allowed, policy_revision=policy_revision,
            recorded_at_ms=recorded_at_ms, lookup_allowed=lookup_allowed,
            derived_use_mask=derived_use_mask, speaker_role=speaker_role, speaker_ref=speaker_ref)

    def policy(self, stream_id, key, *, formation_allowed, lookup_allowed,
               derived_use_mask, policy_revision):
        """Journal each policy transition, even revoke/regrant between wakes."""
        with self._source_lock:
            row = self.db.execute("SELECT * FROM host_records WHERE stream_id=? AND record_key=?", (stream_id, key)).fetchone()
            if not row or row[4] != "upsert":
                raise MemoryNotFound("host_source_not_found")
            return self.put(stream_id, key, row[3], revision=row[2],
                formation_allowed=formation_allowed, lookup_allowed=lookup_allowed,
                derived_use_mask=derived_use_mask, policy_revision=policy_revision,
                recorded_at_ms=row[7], speaker_role=row[10], speaker_ref=row[11])

    def withdraw(self, stream_id, key, *, policy_revision="reference-withdraw-v1"):
        with self._source_lock:
            row = self.db.execute("SELECT revision,recorded_at_ms,speaker_role,speaker_ref FROM host_records WHERE stream_id=? AND record_key=?", (stream_id, key)).fetchone()
            if row is None:
                raise MemoryNotFound("host_source_not_found")
            return self._commit(stream_id, key, None, revision=row[0], action="withdraw",
                formation_allowed=False, lookup_allowed=False, derived_use_mask=0,
                policy_revision=policy_revision, recorded_at_ms=row[1],
                speaker_role=row[2], speaker_ref=row[3])

    def deliver(self, stream_id, pipeline_version, *, limit=100):
        with self._source_lock:
            binding = self._session(stream_id)
            return self.outbox.deliver(binding.access, self.maintenance, stream_id,
                pipeline_version, limit=limit)

    def sync_lane(self, lane, *, limit=100):
        with self._source_lock:
            if self._session(lane.stream_id).access != lane.access:
                raise MemoryConflict("host_lane_access_mismatch")
            return self.deliver(lane.stream_id, lane.pipeline_version, limit=limit)

    def synchronize(self, *, limit=1000):
        """One bounded committed prefix per session; incomplete delivery fails closed."""
        with self._source_lock:
            receipts = tuple(self.deliver(session.stream_id, "reference-consumption-v1", limit=limit)
                             for session in self.sessions())
            if any(not receipt.caught_up for receipt in receipts):
                raise MemoryConflict("source_delivery_pending")
            return receipts

    def authorized(self):
        """Source freshness seam; compose with the application's real permission gate."""
        self.synchronize()
        return True

    def read(self, item, *, max_chars=1_000_000, max_bytes=4_000_000):
        source = item.source
        prefix = "reference-host:"
        if not source.namespace.startswith(prefix):
            raise MemoryNotFound("host_source_not_found")
        with self._source_lock:
            if self.db.in_transaction:
                raise MemoryConflict("uncommitted_source_transaction")
            row = self.db.execute("SELECT revision,body,action,policy_revision,recorded_at_ms,speaker_role,speaker_ref FROM host_records WHERE stream_id=? AND record_key=?", (source.namespace[len(prefix):], source.record_key)).fetchone()
            if not row or (row[0], row[2], row[3], row[4]) != (source.revision, "upsert", item.policy_revision, item.recorded_at_ms):
                raise MemoryNotFound("host_source_snapshot_unavailable")
            if len(row[1]) > max_chars or len(row[1].encode("utf-8")) > max_bytes:
                raise MemoryValidationError("host_source_read_budget")
            return SourceContent(source, row[1], row[5], row[6])

    def pin(self, stream_id, source):
        with self._source_lock:
            self.synchronize()
            return self.maintenance.lookup_input(self._session(stream_id).access, stream_id, source)

    def project(self, stream_id, source):
        item = self.pin(stream_id, source)
        text = self.read(item).text
        with self._source_lock:
            self.synchronize()
            return self.retrieval.materialize_source(self._session(stream_id).access, item, text)

    def lookup(self, stream_id, query, **limits):
        self.synchronize()
        access = self._session(stream_id).access
        result = self.retrieval.lookup_sources(access, query, **limits)
        with self._source_lock:
            self.synchronize()
            return self.retrieval.revalidate_sources(access, [item.reference for item in result.items],
                limit=limits.get("limit", 8), max_chars=limits.get("max_chars", 4096))

    def evidence(self, stream_id, references, *, now_ms, review_pending=False,
                 limits=EvidenceLimits(100, 1000000, 4000000, 1000000)):
        self.synchronize()
        access = self._session(stream_id).access
        result = EvidenceDelivery(self.store).assemble(access, references,
            reader=self, authorized=self.authorized, count_tokens=len,
            now_ms=now_ms, review_pending=review_pending, limits=limits)
        with self._source_lock:
            self.synchronize()
            reads = result.read_set
            self.store.capture_read_set(access, memories=reads.memories,
                sources=reads.sources, outputs=reads.outputs, candidates=reads.candidates,
                review_pending=review_pending, now_ms=now_ms)
            return result

    def remember(self, stream_id, **options):
        with self._source_lock:
            self.synchronize()
            session = self._session(stream_id)
            return self.store.remember(session.access, session.scope, **options)

    def correct(self, stream_id, target_id, expected_version, **options):
        with self._source_lock:
            self.synchronize()
            return self.store.correct(self._session(stream_id).access, target_id, expected_version, **options)

    def forget(self, stream_id, target_id, expected_version, **options):
        with self._source_lock:
            self.synchronize()
            return self.store.forget(self._session(stream_id).access, target_id, expected_version, **options)

    def record_output(self, stream_id, key, text, reads, *, now_ms,
                      review_pending=False,
                      formation_allowed=False, lookup_allowed=False, derived_use_mask=1,
                      speaker_role="assistant",
                      **source_options):
        """Bind actual reads first, then publish canonical output body+outbox.

        A failure between the two databases may leave an unused binding. It
        cannot publish a body whose dependency registration failed.
        """
        with self._source_lock:
            self.synchronize()
            old = self.db.execute("SELECT revision FROM host_records WHERE stream_id=? AND record_key=?", (stream_id, key)).fetchone()
            source = self._source(stream_id, key, old[0]+1 if old else 1)
            self.store.register_output_use(self._session(stream_id).access, reads,
                source=source, now_ms=now_ms, review_pending=review_pending)
            return self.put(stream_id, key, text, revision=source.revision,
                formation_allowed=formation_allowed, lookup_allowed=lookup_allowed,
                derived_use_mask=derived_use_mask, speaker_role=speaker_role, **source_options)

    def close(self):
        self.store.close()
        self.db.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
