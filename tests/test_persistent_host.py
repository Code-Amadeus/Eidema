"""Persistent reference Host acceptance. All bodies/providers/vectors are synthetic.

The same two SQLite files cross three real process lifetimes in the journey.
These tests establish orchestration/lifecycle behavior, never semantic quality.
"""
from dataclasses import asdict, replace
import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import threading

import pytest

from eidema import (
    AccessScope, AdoptionDecision, BudgetWindow, CandidateReference, Candidates,
    ColdReflectionExecutor, ExecutorLimits, FormationExecutor, MemoryConflict,
    MemoryNotFound, MemoryValidationError, OutputReadSet, PreparedCall,
    ProviderResult, RecallReference, SourceSpan, Usage,
)

EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "persistent_host.py"
spec = importlib.util.spec_from_file_location("persistent_host_reference", EXAMPLE)
module = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = module
spec.loader.exec_module(module)
PersistentHost = module.PersistentHost
A = AccessScope("synthetic-reference-user", "character-a", "project")
B = replace(A, character_id="character-b")
DAY = 86_400_000
TEXT = "complete prefix; blue chamber 18 C; complete suffix outside selected quote"


class Clock:
    def __init__(self, now=100): self.now = now
    def __call__(self): return self.now


class FakeEmbedder:
    """One fake vector per document, suitable only for mechanical index checks."""
    version, dimensions = "synthetic-reference-vector-v1", 2
    def __init__(self): self.calls = []
    def split_passage(self, text): return [text]
    def embed_passages(self, texts):
        self.calls.extend(texts)
        return [[1.0, 0.0] for text in texts]
    def embed_query(self, text): return [1.0, 0.0]


class FixedProvider:
    """Handcrafted proposals; their publication is a synthetic lifecycle probe."""
    def __init__(self, host, pipeline="synthetic-reference-warm-v1", *, cold=False, items=3):
        self.host, self.pipeline_version = host, pipeline
        self.cold, self.items, self.calls, self.prepares, self.hook = cold, items, [], [], None
    def prepare(self, sources, **limits):
        assert not self.host.db.in_transaction and not self.host.store._db.in_transaction
        payload = json.dumps([asdict(source) for source in sources]).encode("utf-8")
        self.prepares.append(payload)
        return PreparedCall(self.pipeline_version, payload, Usage(20, 20, 1))
    def generate(self, payload, **limits):
        assert not self.host.db.in_transaction and not self.host.store._db.in_transaction
        assert payload is self.prepares[-1]
        self.calls.append(payload)
        if self.hook: self.hook()
        sources = json.loads(payload)
        items = [] if self.cold else [
            {"statement": "synthetic lifecycle proposal " + str(index), "kind": "fact",
             "support": [{"source_id": sources[0]["source_id"], "quote": sources[0]["text"]}]}
            for index in range(self.items)]
        return ProviderResult(json.dumps({"complete": True, "items": items}), actual=Usage(5, 3, 1))


def open_host(root, *, embedding=True):
    return PersistentHost((root / "sources.sqlite").resolve(), (root / "memory.sqlite").resolve(),
                          enabled=True, embedder=FakeEmbedder() if embedding else None)


def executor(host, clock, session="session-1", *, provider=None, adoption=False, ready=None, allowed=None, cold=False):
    provider = provider or FixedProvider(host, cold=cold)
    gate = lambda: host.authorized() and (allowed is None or allowed())
    value = (ColdReflectionExecutor if cold else FormationExecutor)(host.store, host, provider,
        authorized=gate, ready=ready, clock=clock, limits=ExecutorLimits(post_limit=1, max_chunks=1))
    auth = None
    if adoption:
        host.synchronize()
        binding = host._session(session)
        candidates = Candidates(host.store)
        auth = candidates.register_derived_policy(binding.access, session,
            policy_id="synthetic-lifecycle-only", policy_version="1", pipeline_version=provider.pipeline_version)
        if not auth.enabled:
            auth = candidates.set_derived_policy_enabled(binding.access, auth.authorization_id, auth.generation, enabled=True)
        value.selector = lambda candidate: AdoptionDecision(auth.authorization_id, auth.generation, "fact", ("lookup",))
    return value, provider, auth


def runtime(host, clock, lanes, *, runtime_id="continuous-reference", enabled=True, quiet_ms=0, max_wait_ms=20, batch_events=1):
    from eidema import MaintenanceRuntime, RuntimeConfig
    result = MaintenanceRuntime(host.db, host.store, lanes, runtime_id=runtime_id,
        sync=host.sync_lane, clock=clock,
        config=RuntimeConfig(enabled=enabled, quiet_ms=quiet_ms, max_wait_ms=max_wait_ms, batch_events=batch_events))
    result.initialize()
    return result


def lane(host, value, session="session-1", *, key=None, failure_policy="hold", **options):
    from eidema import RuntimeLane
    return RuntimeLane(key or session, host._session(session).access, session,
        value.provider.pipeline_version, value, materialize_raw=True, failure_policy=failure_policy, **options)


def budget(host, *, calls=100, window="reference-budget"):
    return host.maintenance.configure_budget(BudgetWindow(window, 0, 100*DAY, calls, Usage(100000, 100000, 100000)))


def ticks(driver, providers, count=30, window="reference-budget"):
    reports = []
    for _ in range(count):
        before = sum(len(provider.calls) for provider in providers)
        report = driver.tick(window_id=window)
        assert sum(len(provider.calls) for provider in providers)-before <= 1
        reports.append(report)
    return reports


def unavailable(host, source, access=A):
    with pytest.raises((MemoryConflict, MemoryNotFound, MemoryValidationError)):
        host.store.capture_read_set(access, outputs=[source], now_ms=900)


def test_disabled_and_explicit_path_contract(tmp_path):
    with pytest.raises(MemoryConflict, match="disabled"):
        PersistentHost(tmp_path / "disabled-source", tmp_path / "disabled-memory")
    assert not list(tmp_path.iterdir())
    with pytest.raises(MemoryValidationError, match="absolute"):
        PersistentHost("relative.sqlite", tmp_path / "memory", enabled=True)
    with pytest.raises(MemoryValidationError, match="distinct"):
        PersistentHost(tmp_path / "same", tmp_path / "same", enabled=True)


def test_atomic_body_metadata_and_immutable_binding_across_reopen(tmp_path):
    with open_host(tmp_path) as host:
        host.register_session("session-1", A)
        original = host.put("session-1", "record", TEXT, recorded_at_ms=7)
        host.db.execute("CREATE TRIGGER synthetic_append_failure BEFORE INSERT ON eidema_source_outbox_changes WHEN NEW.position=2 BEGIN SELECT RAISE(ABORT,'synthetic'); END")
        with pytest.raises(sqlite3.IntegrityError):
            host.put("session-1", "record", "changed body")
        assert host.db.execute("SELECT position FROM host_sessions").fetchone()[0] == 1
        assert host.db.execute("SELECT revision,body FROM host_records").fetchone() == (1, TEXT)
        assert host.db.execute("SELECT count(*) FROM eidema_source_outbox_changes").fetchone()[0] == 1
        assert not host.db.in_transaction
    with open_host(tmp_path) as host:
        assert host.register_session("session-1", A).access == A
        with pytest.raises(MemoryConflict, match="rebound"):
            host.register_session("session-1", B)
        assert host.read(host.pin("session-1", original)).text == TEXT
        with pytest.raises(MemoryConflict, match="new_revision"):
            host.put("session-1", "record", "same revision changed body", revision=1)
        with pytest.raises(MemoryValidationError, match="read_budget"):
            host.read(host.pin("session-1", original), max_chars=1)


def test_backlog_blocks_consumption_and_journal_keeps_intermediate_policy_events(tmp_path):
    with open_host(tmp_path) as host:
        host.register_session("session-1", A)
        source = host.put("session-1", "source", TEXT)
        output = host.record_output("session-1", "output", "actual consumer output",
            host.evidence("session-1", [host.pin("session-1", source)], now_ms=1).read_set, now_ms=2)
        host.policy("session-1", "source", formation_allowed=False, lookup_allowed=False,
                    derived_use_mask=0, policy_revision="revoked")
        host.policy("session-1", "source", formation_allowed=True, lookup_allowed=True,
                    derived_use_mask=3, policy_revision="regranted")
        with pytest.raises(MemoryConflict, match="delivery_pending"):
            host.synchronize(limit=1)
        host.synchronize()
        assert host.pin("session-1", source).policy_revision == "regranted"
        unavailable(host, output)
        assert host.db.execute("SELECT policy_revision FROM eidema_source_outbox_changes ORDER BY position").fetchall()[-2:] == [("revoked",), ("regranted",)]
        assert not host.db.in_transaction


def test_real_read_set_binding_precedes_output_publication(tmp_path):
    with open_host(tmp_path) as host:
        host.register_session("session-1", A)
        source = host.put("session-1", "source", TEXT)
        evidence = host.evidence("session-1", [host.pin("session-1", source)], now_ms=1)
        assert json.loads(evidence.payload)["records"][0]["text"] == TEXT
        assert evidence.read_set.sources == (host.pin("session-1", source),)
        host.put("session-1", "source", "new whole body")
        with pytest.raises((MemoryConflict, MemoryNotFound)):
            host.record_output("session-1", "denied-output", "must not be published", evidence.read_set, now_ms=2)
        assert not host.db.execute("SELECT 1 FROM host_records WHERE record_key='denied-output'").fetchone()


def test_failed_output_body_write_leaves_only_an_unused_binding(tmp_path):
    with open_host(tmp_path) as host:
        host.register_session("session-1", A)
        source = host.put("session-1", "source", TEXT)
        reads = host.evidence("session-1", [host.pin("session-1", source)], now_ms=1).read_set
        host.db.execute("CREATE TRIGGER synthetic_output_failure BEFORE INSERT ON host_records WHEN NEW.record_key='output' BEGIN SELECT RAISE(ABORT,'synthetic'); END")
        with pytest.raises(sqlite3.IntegrityError):
            host.record_output("session-1", "output", "unpublished answer", reads, now_ms=2, lookup_allowed=True)
        output = host._source("session-1", "output", 1)
        assert host.store.capture_read_set(A, outputs=[output], now_ms=3).outputs == (output,)
        assert not host.db.execute("SELECT 1 FROM host_records WHERE record_key='output'").fetchone()
        assert host.db.execute("SELECT position FROM host_sessions").fetchone()[0] == 1
        with pytest.raises(MemoryNotFound): host.pin("session-1", output)
        host.db.execute("DROP TRIGGER synthetic_output_failure")
        assert host.record_output("session-1", "output", "published answer", reads, now_ms=4, lookup_allowed=True) == output
        assert host.read(host.pin("session-1", output)).speaker_role == "assistant"


def test_default_output_has_assistant_attribution_and_is_not_a_raw_lookup_source(tmp_path):
    with open_host(tmp_path) as host:
        host.register_session("session-1", A)
        source = host.put("session-1", "source", TEXT)
        reads = host.evidence("session-1", [host.pin("session-1", source)], now_ms=1).read_set
        output = host.record_output("session-1", "default-output", "assistant-output-only-sentinel", reads, now_ms=2)
        host.synchronize()
        row = host.db.execute("SELECT speaker_role,lookup_allowed,formation_allowed,derived_use_mask FROM host_records WHERE record_key='default-output'").fetchone()
        assert row == ("assistant", 0, 0, 1)
        with pytest.raises(MemoryNotFound): host.pin("session-1", output)
        with pytest.raises(MemoryNotFound): host.maintenance.formation_input(A, output)
        assert not host.lookup("session-1", "assistant-output-only-sentinel").items
        trusted = host.record_output("session-1", "trusted-output", "explicit trusted lookup source", reads,
            now_ms=3, lookup_allowed=True)
        assert host.read(host.pin("session-1", trusted)).speaker_role == "assistant"


def test_query_embedding_can_mutate_source_but_final_lookup_drops_old_body(tmp_path):
    with open_host(tmp_path) as host:
        host.register_session("session-1", A)
        source = host.put("session-1", "source", TEXT)
        host.project("session-1", source)
        host.retrieval.run_index_batch()
        def query(text):
            worker = threading.Thread(target=lambda: host.put("session-1", "source", "changed during query embedding"))
            worker.start(); worker.join(5)
            assert not worker.is_alive(), "source mutex held across query embedding"
            return [1.0, 0.0]
        host.store._embedder.embed_query = query
        result = host.lookup("session-1", "chamber")
        assert not result.items
        assert host.maintenance.progress(A, "session-1", "reference-consumption-v1").received_position == 2


def test_source_change_after_assembly_is_revalidated_before_evidence_publication(tmp_path, monkeypatch):
    with open_host(tmp_path) as host:
        host.register_session("session-1", A)
        source = host.put("session-1", "source", TEXT)
        pinned = host.pin("session-1", source)
        original = module.EvidenceDelivery.assemble
        def assemble(*args, **kwargs):
            result = original(*args, **kwargs)
            host.put("session-1", "source", "changed after assembly")
            return result
        monkeypatch.setattr(module.EvidenceDelivery, "assemble", assemble)
        with pytest.raises((MemoryConflict, MemoryNotFound)):
            host.evidence("session-1", [pinned], now_ms=1)


def test_runtime_disabled_and_busy_gates_still_deliver_source_authority(tmp_path):
    with open_host(tmp_path) as host:
        host.register_session("session-1", A)
        source = host.put("session-1", "source", TEXT)
        clock = Clock()
        value, provider, _ = executor(host, clock, ready=lambda: False)
        budget(host)
        driver = runtime(host, clock, [lane(host, value)], enabled=False)
        report = driver.tick(window_id="reference-budget")
        assert report.stage == "disabled" and not provider.prepares and not provider.calls
        assert host.maintenance.progress(A, "session-1", provider.pipeline_version).received_position == 1
        enabled = runtime(host, clock, [lane(host, value)], enabled=True)
        ticks(enabled, [provider], 2)
        assert not provider.prepares and not provider.calls
        host.withdraw("session-1", "source")
        driver.tick(window_id="reference-budget")
        with pytest.raises(MemoryNotFound): host.maintenance.lookup_input(A, "session-1", source)
        assert not host.store._embedder.calls


def test_inflight_source_and_permission_changes_have_no_source_transaction_or_mutex(tmp_path):
    with open_host(tmp_path) as host:
        host.register_session("session-1", A)
        source = host.put("session-1", "source", TEXT)
        clock = Clock()
        allowed = [True]
        value, provider, _ = executor(host, clock, allowed=lambda: allowed[0])
        budget(host)
        errors = []
        def mutate():
            try: host.put("session-1", "source", "new body during provider callback")
            except BaseException as error: errors.append(error)
        def inflight():
            worker = threading.Thread(target=mutate)
            worker.start(); worker.join(5)
            assert not worker.is_alive(), "Host source mutex held across provider callback"
            assert not errors
        provider.hook = inflight
        report = value.step(A, "session-1", provider.pipeline_version, window_id="reference-budget", materialize_raw=True)
        assert len(provider.calls) == 1 and report.stage == "stale" and not report.candidates
        assert host.maintenance.budget_status("reference-budget").calls == 1
        host.register_session("session-2", B)
        host.put("session-2", "private", "independent character body")
        other, other_provider, _ = executor(host, clock, "session-2")
        other_provider.hook = lambda: allowed.__setitem__(0, False)
        other.authorized = lambda: host.authorized() and allowed[0]
        denied = other.step(B, "session-2", other_provider.pipeline_version, window_id="reference-budget")
        assert len(other_provider.calls) == 1 and denied.stage == "denied" and not denied.candidates
        assert denied.attempt.actual == Usage(5, 3, 1)
        assert host.maintenance.budget_status("reference-budget").calls == 2


def save_json(path, value):
    with path.open("w", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.flush(); os.fsync(stream.fileno())


def child_environment():
    result = os.environ.copy()
    result.update(PYTHONDONTWRITEBYTECODE="1", PYTEST_DISABLE_PLUGIN_AUTOLOAD="1", PYTHONUTF8="1",
                  PYTHONPATH=str(EXAMPLE.parents[1] / "src"))
    return result


def run_child(root, mode, phase):
    return subprocess.run([sys.executable, "-B", str(Path(__file__).resolve()), mode, str(phase), str(root)],
        env=child_environment(), text=True, encoding="utf-8", capture_output=True, timeout=60)


def test_continuous_three_session_two_character_three_process_journey(tmp_path):
    for phase in (1, 2, 3):
        result = run_child(tmp_path, "--journey", phase)
        assert result.returncode == 0, result.stdout + result.stderr
    trace = json.loads((tmp_path / "trace.json").read_text(encoding="utf-8"))
    assert len(set(trace["pids"])) == 3
    assert trace["sessions"] == ["session-1", "session-2", "session-3"]
    assert trace["characters"] == [A.character_id, B.character_id]
    assert trace["phase1_post_pending"] and trace["phase2_resume_calls"] == 0
    assert trace["raw_outputs_invalidated"] and trace["explicit_survived_withdrawal"]
    assert trace["old_authorization_not_resurrected"] and trace["fresh_generation_published"]
    assert trace["forgotten_replay_retired"] and trace["cold_startup_calls"] == 0


def journey(phase, root):
    state_path = root / "trace.json"
    trace = json.loads(state_path.read_text(encoding="utf-8")) if state_path.exists() else {"pids": []}
    trace["pids"].append(os.getpid())
    clock = Clock(100 if phase == 1 else 200)
    with open_host(root, embedding=phase != 1) as host:
        if phase == 1:
            host.register_session("session-1", A)
            host.register_session("session-2", B)
            a = host.put("session-1", "chamber", TEXT, recorded_at_ms=7)
            host.put("session-2", "private", "independent red chamber 22 C", recorded_at_ms=8)
            saved = host.remember("session-1", operation_id="explicit-save", item_id="one",
                text="independent explicit chamber note", source=a, now_ms=10)
            trace["saved"] = asdict(RecallReference(saved.memory_id, saved.row_version))
            trace["a"] = asdict(a)
            budget(host)
            value, provider, auth = executor(host, clock, adoption=True)
            driver = runtime(host, clock, [lane(host, value)], quiet_ms=10, batch_events=8)
            initial = driver.tick(window_id="reference-budget")
            assert any(observation[1] == "coalescing" for observation in initial.observations) and not provider.calls
            clock.now += 10
            formed = driver.tick(window_id="reference-budget")
            assert formed.step.generated and len(provider.calls) == 1 and formed.step.post_pending
            trace["phase1_post_pending"] = formed.step.post_pending
            full = host.evidence("session-1", [host.pin("session-1", a)], now_ms=20)
            assert json.loads(full.payload)["records"][0]["text"] == TEXT
            raw = host.record_output("session-1", "raw-output", "synthetic answer using full source", full.read_set, now_ms=21, lookup_allowed=True)
            prior_output = host.evidence("session-1", [host.pin("session-1", raw)], now_ms=22)
            assert json.loads(prior_output.payload)["records"][0]["text"] == "synthetic answer using full source"
            descendant = host.record_output("session-1", "history-output", "synthetic answer using prior answer",
                prior_output.read_set, now_ms=22, lookup_allowed=True)
            memory_only = host.record_output("session-1", "explicit-output", "synthetic answer using explicit note",
                host.store.capture_read_set(A, memories=[RecallReference(**trace["saved"])], now_ms=23), now_ms=23, lookup_allowed=True)
            trace.update(raw=asdict(raw), descendant=asdict(descendant), memory_only=asdict(memory_only))
            assert not host.retrieval.lookup_sources(B, "complete prefix").items
        elif phase == 2:
            value, provider, _ = executor(host, clock, adoption=True)
            driver = runtime(host, clock, [lane(host, value)], quiet_ms=10, batch_events=8)
            reports = ticks(driver, [provider], 50)
            assert not provider.calls
            assert host.store.status(A, purpose="lookup").pending_memories == 1  # independent explicit not part of formation postwork
            assert all(memory.index_state == "ready" for memory in host.store.list_memories(A) if memory.retention == "dependent")
            trace["phase2_resume_calls"] = len(provider.calls)
            lookup = host.lookup("session-1", "chamber")
            assert lookup.items and lookup.items[0].text == TEXT
            assert host.store.recall(A, "synthetic lifecycle proposal", now_ms=clock.now, purpose="ordinary").candidates == ()
            assert not host.retrieval.review_candidates(B, "synthetic lifecycle proposal").items
            host.register_session("session-3", A)
            host.put("session-3", "later", "third session continuation", recorded_at_ms=9)
            other, other_provider, auth_b = executor(host, clock, "session-2", adoption=True)
            next_value, next_provider, _ = executor(host, clock, "session-3", adoption=True)
            mixed = runtime(host, clock, [lane(host, value), lane(host, other, "session-2"), lane(host, next_value, "session-3")])
            ticks(mixed, [provider, next_provider, other_provider], 60)
            assert len(next_provider.calls) == len(other_provider.calls) == 1
            trace["auth_b"] = asdict(auth_b)
            dependents = [memory for memory in host.store.list_memories(B) if memory.retention == "dependent"]
            assert len(dependents) == 3
            trace["derived_b"] = dependents[0].memory_id
            host.put("session-1", "chamber", "complete revised chamber report 20 C", recorded_at_ms=10)
            host.synchronize()
            unavailable(host, SourceSpan(**trace["raw"]))
            unavailable(host, SourceSpan(**trace["descendant"]))
            trace["raw_outputs_invalidated"] = True
            cold_provider = FixedProvider(host, "synthetic-reference-cold-v1", cold=True)
            cold, _, _ = executor(host, clock, "session-3", provider=cold_provider, cold=True)
            cold_driver = runtime(host, clock, [lane(host, cold, "session-3", key="cold")], runtime_id="cold-reference")
            ticks(cold_driver, [cold_provider], 3)
            assert len(cold_provider.calls) == 1
            host.put("session-3", "cold-later", "queued after cold call")
            cadence = ticks(cold_driver, [cold_provider], 3)
            assert len(cold_provider.calls) == 1
            assert any(report.code == "cold_quota_exhausted" for report in cadence)
        else:
            cold_provider = FixedProvider(host, "synthetic-reference-cold-v1", cold=True)
            cold, _, _ = executor(host, clock, "session-3", provider=cold_provider, cold=True)
            cold_driver = runtime(host, clock, [lane(host, cold, "session-3", key="cold")], runtime_id="cold-reference")
            ticks(cold_driver, [cold_provider], 2)
            assert not cold_provider.calls
            trace["cold_startup_calls"] = 0
            host.withdraw("session-1", "chamber")
            host.synchronize()
            saved = RecallReference(**trace["saved"])
            assert host.store.detail(A, saved.memory_id).memory.text == "independent explicit chamber note"
            host.store.capture_read_set(A, outputs=[SourceSpan(**trace["memory_only"])], now_ms=300)
            trace["explicit_survived_withdrawal"] = True
            corrected = host.correct("session-1", saved.memory_id, saved.row_version,
                operation_id="explicit-correct", item_id="one", text="corrected explicit chamber note",
                mode="error", now_ms=301)
            unavailable(host, SourceSpan(**trace["memory_only"]))
            c = Candidates(host.store)
            old = c.derived_authorization(B, trace["auth_b"]["authorization_id"])
            revoked = c.set_derived_policy_enabled(B, old.authorization_id, old.generation, enabled=False)
            renewed = c.set_derived_policy_enabled(B, old.authorization_id, revoked.generation, enabled=True)
            assert host.store.detail(B, trace["derived_b"]).memory.text is None
            trace["old_authorization_not_resurrected"] = True
            host.put("session-2", "private", "fresh independent red chamber 23 C")
            value, provider, auth = executor(host, clock, "session-2", adoption=True)
            driver = runtime(host, clock, [lane(host, value, "session-2")], runtime_id="regeneration")
            ticks(driver, [provider], 30)
            assert len(provider.calls) == 1 and auth.generation == renewed.generation
            assert any(memory.retention == "dependent" and memory.text for memory in host.store.list_memories(B))
            trace["fresh_generation_published"] = True
            output = host.record_output("session-1", "corrected-output", "using corrected explicit note",
                host.store.capture_read_set(A, memories=[RecallReference(corrected.memory_id, corrected.row_version)], now_ms=302), now_ms=302)
            preview = host.store.preview_forget(A, corrected.memory_id, corrected.row_version)
            host.forget("session-1", corrected.memory_id, corrected.row_version,
                operation_id="explicit-forget", item_id="one", now_ms=303, confirmed_targets=preview.targets)
            unavailable(host, output)
            replay = host.remember("session-1", operation_id="explicit-save", item_id="one",
                text="independent explicit chamber note", source=SourceSpan(**trace["a"]), now_ms=10)
            assert replay.status == "retired"
            with pytest.raises(MemoryNotFound): host.store.detail(A, corrected.memory_id)
            trace["forgotten_replay_retired"] = True
            trace["sessions"] = [session.stream_id for session in host.sessions()]
            trace["characters"] = sorted({session.access.character_id for session in host.sessions()})
        save_json(state_path, trace)


@pytest.mark.parametrize("boundary", ["source", "reservation", "candidates"])
def test_real_process_crash_recovers_the_owned_phase_without_duplicate_generation(tmp_path, boundary):
    child = run_child(tmp_path, "--crash", boundary)
    assert child.returncode == 41, child.stdout + child.stderr
    marker = json.loads((tmp_path / "crash.json").read_text(encoding="utf-8"))
    assert marker["pid"] != os.getpid() and marker["boundary"] == boundary
    with open_host(tmp_path) as host:
        clock = Clock(200)
        value, provider, _ = executor(host, clock)
        driver = runtime(host, clock, [lane(host, value)], runtime_id="crash-reference")
        tasks = host.maintenance.list_tasks(A, "session-1", provider.pipeline_version)
        if boundary == "source":
            assert not tasks and host.maintenance.progress(A, "session-1", provider.pipeline_version).received_position == 0
            reports = ticks(driver, [provider], 25)
            assert len(provider.calls) == 1
        elif boundary == "candidates":
            assert len(tasks) == 1 and tasks[0].state == "done"
            refs = Candidates(host.store).result(A, host.maintenance.current_attempt(A, tasks[0].task_id).attempt_id).candidates
            assert len(refs) == 3
            reports = ticks(driver, [provider], 25)
            assert not provider.calls
            assert any(report.unit == "postprocessing" for report in reports)
            assert driver.tick(window_id="reference-budget").postprocessed_position == tasks[0].cursor_after
            assert host.retrieval.coverage(A, target_kind="candidate").indexed_documents == 3
        else:
            assert len(tasks) == 1 and tasks[0].state == "unknown"
            attempt = host.maintenance.current_attempt(A, tasks[0].task_id)
            assert attempt.outcome == "unknown" and attempt.actual is None
            assert host.maintenance.budget_status("reference-budget").usage == Usage(20, 20, 1)
            held = driver.tick(window_id="reference-budget")
            assert held.stage == "held" and not provider.prepares
            assert host.maintenance.progress(A, "session-1", provider.pipeline_version).processed_position == 0
            host.register_session("session-2", B)
            host.put("session-2", "sibling", "independent sibling progresses past held lane")
            other, other_provider, _ = executor(host, clock, "session-2")
            siblings = runtime(host, clock, [lane(host, value), lane(host, other, "session-2")], runtime_id="crash-with-sibling")
            reports = ticks(siblings, [provider, other_provider], 20)
            assert not provider.calls and len(other_provider.calls) == 1
            assert host.maintenance.budget_status("reference-budget").calls == 2
            abandoning = runtime(host, clock, [lane(host, value, failure_policy="abandon"), lane(host, other, "session-2")], runtime_id="crash-with-sibling")
            reports = ticks(abandoning, [provider, other_provider], 10)
            assert any(report.unit == "abandonment" for report in reports)
            assert host.maintenance.task(A, tasks[0].task_id).state == "abandoned"
            assert host.maintenance.attempt(A, attempt.attempt_id).actual is None
            assert host.maintenance.budget_status("reference-budget").calls == 2
            assert host.maintenance.budget_status("reference-budget").usage == Usage(25, 23, 2)
            assert not provider.calls
        assert host.maintenance.budget_status("reference-budget").calls == (2 if boundary == "reservation" else 1)
        assert len(host.maintenance.list_tasks(A, "session-1", provider.pipeline_version)) == 1


def crash(boundary, root):
    host = open_host(root, embedding=False)
    host.register_session("session-1", A)
    host.put("session-1", "crash-source", TEXT)
    budget(host)
    def terminate():
        save_json(root / "crash.json", {"pid": os.getpid(), "boundary": boundary})
        os._exit(41)  # Deliberately bypass close/finally in this fresh child only.
    if boundary == "source":
        terminate()
    clock = Clock()
    value, provider, _ = executor(host, clock)
    driver = runtime(host, clock, [lane(host, value)], runtime_id="crash-reference")
    if boundary == "reservation":
        provider.hook = terminate
    elif boundary == "candidates":
        original = value.step
        def after_commit(*args, **kwargs):
            report = original(*args, **kwargs)
            assert report.generated and report.attempt.outcome == "candidates"
            terminate()  # Eidema commit exists; runtime has not received the step.
        value.step = after_commit
    else:
        raise AssertionError("unknown crash boundary")
    driver.tick(window_id="reference-budget")
    raise AssertionError("child did not exit at requested durable boundary")


if __name__ == "__main__":
    if sys.argv[1] == "--journey":
        journey(int(sys.argv[2]), Path(sys.argv[3]))
    elif sys.argv[1] == "--crash":
        crash(sys.argv[2], Path(sys.argv[3]))
