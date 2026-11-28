# Persistent reference Host

`examples/persistent_host.py` is an opt-in, transport-free SQLite reference for
integrating Eidema. It owns synthetic canonical source records and immutable
session/scope bindings. Sessions and characters share one persistent
`MemoryStore`; callers reopen the same explicitly supplied files after restart.
It imports no Amadeus service, SDK, credential loader, model or background loop.

The default constructor raises `persistent_host_disabled` before opening files.
Pass `enabled=True` and two distinct absolute paths with existing parent
directories. Run one active Host owner at a time. Its in-process source lock
serializes writes/delivery/consumption; it is not a multi-process concurrent
writer protocol. The acceptance test uses sequential, genuinely separate
processes over the same databases.

```python
from pathlib import Path
from eidema import AccessScope, FormationExecutor, MaintenanceRuntime
from eidema import RuntimeConfig, RuntimeLane
from persistent_host import PersistentHost

# All paths and adapters are explicitly provided by the caller.
host = PersistentHost(Path(source_path), Path(memory_path), enabled=True,
                      embedder=already_configured_embedder)
access = AccessScope("synthetic-owner", "character-a", "project-a")
host.register_session("session-1", access)
source = host.put("session-1", "turn-1", "A complete canonical record.",
                  recorded_at_ms=recorded_at_ms, speaker_ref="speaker-a")

executor = FormationExecutor(host.store, host, supplied_provider,
    # The actual permission decision remains Host-owned. Source synchronization
    # must still occur on every permission gate, including after generation.
    authorized=lambda: host.authorized() and actual_permission(),
    ready=resources_ready, clock=host_clock)
lane = RuntimeLane("warm-session-1", access, "session-1",
                   supplied_provider.pipeline_version, executor,
                   materialize_raw=True)
runtime = MaintenanceRuntime(host.db, host.store, [lane],
    runtime_id="explicit-runtime", sync=host.sync_lane, clock=host_clock,
    config=RuntimeConfig())  # Scheduling is disabled by default.
runtime.initialize()
report = runtime.tick(window_id=already_configured_budget_window)
```

Configure budget windows through `host.maintenance.configure_budget` before an
enabled tick. Enabling requires an explicit `RuntimeConfig(enabled=True)`.
Call ticks on a serialized background owner when the application supplies a
startup/source-commit/idle opportunity. No timer, thread, daemon, new budget
window or adoption policy is installed by this example. Keep a stable lane list
and runtime ID across reopen. To add a new session later, append its lane to
that same ordered lane list, then construct/initialize the runtime with the
existing ID. Existing lane bindings must be an identical prefix: removal,
reordering and rebinding are rejected. Old runtime objects with obsolete lane
lists cannot tick after extension. The round-robin pointer, dirty anchors and
postwork checkpoints survive an append.

## Source transaction and delivery

`put` submits or revises a whole canonical record. Identity is the explicit
session plus record key, never a content hash or an entity classifier. A changed
body or speaker requires a higher revision. `policy` retains the body revision
and appends every policy transition; a revoke/regrant between runtime wakes
therefore remains two journal events. `withdraw` removes the current canonical
body and records a withdrawal for its current revision. Timestamps are Host
recorded-source metadata, separate from the scheduler's observed arrival clock.

Each mutation commits its canonical body/revision, session position and
`SourceOutbox` metadata in one Host SQLite transaction. An outbox append failure
rolls back the body too. The outbox contains metadata only; it does not own the
canonical text or another memory/task/usage ledger.

`sync_lane(lane, limit=...)` sends one bounded committed prefix to the existing
`Maintenance` receiver. `synchronize` sends one prefix per registered session
before a consuming operation and fails with `source_delivery_pending` if any
prefix is incomplete. The consuming caller may wake again; it must not treat
that condition as permission to display stale content. Runtime source delivery
continues when generation is disabled or resources/permissions prevent a call.

The source lock and Host transactions end before executor/provider callbacks.
Use `host.authorized` as the source-freshness part of each executor permission
gate: a source mutation during `provider.generate` is delivered before the
executor's existing pinned-task commit check. Compose it with the application's
actual permission decision; `host.authorized` is not an independent grant of
production permission. The test mutates the source from another thread inside
generation and verifies that the thread can commit and the old task is stale.

## Lookup, actual reads and lifecycle

`pin` resolves current lookup authority, `read` supplies the complete canonical
record to the core, and `project` materializes a rebuildable retrieval document.
`lookup` runs query embedding without the source mutex, then synchronizes and
revalidates under the source lock before returning. `evidence` uses `EvidenceDelivery` to deliver complete permitted records under exact
budgets, with the actual `OutputReadSet`. It assembles outside the source lock,
then synchronizes and revalidates that exact read set under the lock before
publication. Explicit mutations/output registration also serialize their final
source synchronization and core authority write. Its character-count token counter is a
reference-fixture choice; a production Host must provide its consumer's actual
token counter and budgets to `EvidenceDelivery`.

Pass the reads that actually reached the consumer to `record_output`. It first
registers the dependency binding in Eidema, then publishes the Host body and
outbox metadata. Output records default to assistant attribution, raw lookup
off and formation off, with no derived ordinary-use grant. A trusted caller can
explicitly set `lookup_allowed=True` for an output intended as a future source;
explicit source options may also enable formation of an eligible history record. Existing core parent/scope/
purpose checks still govern any history-dependent candidate.

The two databases do not have a shared transaction. If body publication fails
after registration, the binding is unused and no output body is visible. The
same source identity/read set can be retried. If read-set registration fails,
the body is never published. The tests exercise both directions.

`remember`, `correct` and `forget` synchronize source delivery and call the
existing explicit memory APIs. Eidema owns confirmation targets, origin
exclusions, retirement, authorization generations and output invalidation.
There is no second Host memory, candidate or postwork store. Source withdrawal
preserves an independent explicit memory, including its explicit-memory-only
output; correction or explicit forget invalidates outputs that used that memory.
A raw-source output and its descendants become unavailable after the source
changes. Re-enabling a derived policy does not resurrect old dependent bodies;
a newly generated eligible candidate is needed. These distinctions are checked
against one integrated Store.

## Acceptance and limits

`tests/test_persistent_host.py` runs a continuous three-session/two-character
journey in three real process lifetimes, retaining both databases and the
runtime checkpoints. It covers coalesced warm formation, multi-item postwork
with `post_limit=1`/`max_chunks=1`, index resumption without another provider
call, complete evidence/output reads, character/purpose isolation, default cold
cadence across restart, correction, withdrawal, revoke/regrant and forget.
Separate real child processes call `os._exit` after source commit/before delivery,
after reservation, and after candidate commit/before the runtime receives the
step. Recovery checks source catch-up, unknown-cost hold, independent sibling
progress, explicit abandonment and candidate/index resumption without duplicate
generation. Disabled/busy/permission and in-flight source gates are also covered.

All provider responses are fixed synthetic statements. The selector is labelled
`synthetic-lifecycle-only`; its publication establishes lifecycle mechanics,
not a qualified automatic-adoption policy. Fake vectors establish index
progress, not retrieval quality or Chinese/Japanese semantic performance.
Pending semantic review and mechanical index completion are distinct states.

This module does **not** implement Amadeus's real JSON Session atomic commit
seam or activate production memory. A future production adapter must journal
every canonical mutation and policy transition in its own real commit boundary,
provide application identity/permission/resource decisions and real output read
sets, and preserve equivalent delivery-before-consumption behavior. Snapshot
polling cannot establish that intermediate revoke/regrant events survived.
Semantic experiments, prompts and held-out qualification remain separate work.
