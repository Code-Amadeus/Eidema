# Committed-source maintenance (local schema 13)

Schema13 adds optional [durable Host source delivery](source-delivery-api.md) and
explicit terminal failure resolution below. `processed_position` now means
terminally handled, including `abandoned`; inspect abandoned task intervals
before claiming successful formation coverage. No production Host is connected.

Schema12 adds [complete declared evidence and actual output reads](evidence-api.md)
on the same source lifecycle. Historical schema11 planning controls below retain
their meaning; no production Host integration or model call is added.

This unreleased foundation adds a content-free source ledger and manually driven
formation tasks to the same SQLite database as M1. Package version remains
0.1.3. Candidate commit and explicit projection lookup/review are separate
facades; see [candidate-api.md](candidate-api.md) and
[retrieval-api.md](retrieval-api.md). No automatic formation, model client,
scheduler, background thread or Amadeus integration is provided. Existing
Host bootstrap supports only schemas 1/2; do not connect it to schema3 or later without
a separate reviewed Host change. No production memory database was migrated.

## Host contract and source feed

Create `Maintenance(store)` with an already-owned `MemoryStore`. All operations
borrow its connection, RLock and short transactions. Canonical source text stays
with the Host. This module stores no source body, quote, summary, body hash,
candidate JSON, credentials or executable payload. Identifiers and policy labels
must be content-free Host metadata.

```python
from eidema import (
    Maintenance, SourceChange, SourceSpan, Usage, BudgetWindow,
)

maintenance = Maintenance(store)
maintenance.register_stream(access, "committed-chat", scope)
maintenance.append_changes(access, "committed-chat", [
    SourceChange(1, SourceSpan("host-chat", "message-1", 1),
                 "upsert", True, "formation-policy-1", recorded_at_ms=20),
])
```

The Host authenticates `AccessScope`, binds a stable stream ID to a validated
`MemoryScope`, and supplies an ordered **committed** feed. Stream binding cannot
change. A canonical `(namespace, record_key)` belongs permanently to one stream,
across users, characters and projects. Use Host-global namespaces/record keys.

Positions start at 1 and increase continuously, independent of record timestamps.
Backfill, edits, policy changes and withdrawals all receive new feed positions.
`append_changes` accepts a list/tuple of at most 1000 consecutive changes. Exact
prefix replay is idempotent, including its recorded timestamp. Gaps, reordered
positions, conflicting replay, revision rollback or cross-stream source identity
fail the whole transaction. Empty ingestion returns the current received position.

Every change uses a whole-record `SourceSpan`, `upsert`/`withdraw`, an actual bool
`formation_allowed`, a stable policy-revision label and optional Host record time.
`source.revision` is the canonical content version. Same-version policy changes
must still have new feed positions and appropriate policy-revision labels. A
repeat of the current revision/action/eligibility/policy/record-time metadata
creates no new source state version. A committed record-time correction creates
a new fixed input state, including an unknown-to-known timestamp update.

Unknown-source withdrawal leaves a tombstone. A withdrawn revision cannot be
revived by an upsert of the same or older revision. A higher content revision is
new Host-committed work, subject to M1 exclusions. Withdrawals affect source
readability and do not remove independently saved explicit memories.

`formation_allowed` is eligibility only. It grants no cloud transfer, resource,
recipient or purpose permission. This queue never performs external calls.
The Host still owns atomic source commits and delivery. The optional
`SourceOutbox` helper can journal these events in a caller-owned SQLite
transaction; the receiver ledger alone cannot deliver unsent events. Current
Amadeus JSON Session snapshots are not this durable commit seam.

`SourceChange.lookup_allowed=False` is appended after `recorded_at_ms`. It is an
independent Host lookup permission, never inferred from formation eligibility;
historical ledger rows default to False. It participates in feed replay and fixed
state-version checks, including invalidating old in-flight formation tasks.
Lookup-only revocation preserves already-formed candidates when formation is
still allowed, but deletes the old original projection in the same transaction.
`lookup_input(access, stream_id, whole_source)` returns a current `SourceInput`
after stream/scope, permission, revision, exclusion and retirement checks; the
Host supplies canonical text separately to `Retrieval.materialize_source`.

`SourceChange.derived_use_mask=0` follows `lookup_allowed` at the end of the
existing positional arguments. Bits are lookup=1 and ordinary=2; bools/unknown
bits are rejected. Historical sources default to zero. This capability is
independent of formation and raw lookup, and participates in exact feed replay
and source-state versions. See [derived-api.md](derived-api.md).

Removing an adopted derived-use bit atomically clears dependent items whose
full formation read set touched the source. It does not clear directly read
pending review bodies or revoke raw lookup/formation; their old state-version
snapshot still cannot publish automatically. Removing an unused bit does not
clear a dependent item. Reauthorization never restores erased bodies.
Formation/source/policy withdrawal keeps its existing full-read-set cleanup.
Raw lookup-only changes preserve otherwise valid dependent publication.

Registered Host outputs of unavailable dependent memories are blocked by exact
revision and removed from original lookup caches in the same transaction. Their
in-flight task completion is blocked; a genuinely new source revision may form
again. Unavailability does not retire the dependent item's other raw inputs or
create a permanent cross-revision forget exclusion.

## Fixed batches and independent progress

`progress(access, stream_id, pipeline_version)` returns received and processed
positions separately. Processed cursors are independent per stream and pipeline
contract; changing the pipeline does not overwrite an older pipeline's cursor.

`prepare(..., max_events=100, max_sources=100, max_attempts=1, context_inputs=None, work_class="warm", target_uses=None)` returns an immutable
`FormationTask`, or `None` when there are no unprocessed positions. Event/source
limits and fixed attempt limit are integers from 1 through 1000. The existing
event scan still counts distinct identities, including ones that cannot form;
the first event beyond either limit remains for the next batch. `max_sources`
also bounds the final deduplicated task read set, including auxiliary context.
Overflow fails before task creation or cursor advancement; no context is dropped.

Multiple updates to one source in the segment collapse to its last state in that
segment. An already newer current state makes an old event skippable; the newer
version is never substituted from beyond the batch boundary. Completed duplicate
state notifications create no repeated formation input. The task persists its
cursor range and every actual input's content revision, policy revision and
source-state version. An unrelated new source does not invalidate it.

Each `(stream,work_class)` has at most one active task across its pipelines.
`FormationTask.work_class` is `warm` by default or explicitly `cold`. A historical
`(stream,pipeline_version)` binding cannot switch class or prospective target use,
including after completion, release, stale replan or restart.
Warm and cold retain separate existing pipeline cursors; a quota-waiting cold
task does not occupy the warm active-task slot. Repeated prepare
returns that task, including failed/truncated/unknown tasks and their fixed
`max_attempts`; changing prepare arguments does not refresh quota. Another
pipeline of the same work class is blocked while valid work is active. A changed input invalidates the
old task and can be explicitly prepared as new work. Empty eligible segments
complete locally and advance their cursor in the same transaction, with no call
reservation. Failures never silently skip input.

`task(...)` returns a historical fixed descriptor, not a fresh validity grant.
Only a new reservation followed by completion validation permits processing.

### Prospective target uses (schema11)

`target_uses` accepts `None`, or a list/tuple containing only `lookup`/`ordinary`.
Values are deduplicated and ordered lookup then ordinary in immutable
`FormationTask.target_uses`. Invalid strings, booleans, aliases or other iterables
raise `invalid_target_uses` before task/progress/attempt creation or body reads.
`None` inherits an existing stream/pipeline's frozen target, defaulting to
unconstrained for a new binding. Explicit `[]`/`()` requests unconstrained planning;
it conflicts with an existing nonempty target (`task_target_uses_conflict`). A new
Host pipeline version is required to change the historical target. No-event
calls create no task/binding; the Host must keep passing its intended constraint
until a task exists. Empty eligible segments still create a done task
with their bound target and advance only that pipeline's fixed segment.

For a nonempty target, every selected source's `derived_use_mask` and each known
registered output parent's current purposes must include all requested uses.
Existing source/parent scope, version, availability, formation and exclusion
checks remain authoritative. Default unconstrained planning adds no derived-use
requirement: formation-only sources and lookup-only parents can still be analyzed
where existing formation rules allow. Target0 is a planning default, not a grant.

The event/source scan bounds count all original identities before purpose
filtering. Ineligible delta records are skipped without reading/caching/indexing
their bodies, deleting them, or marking them processed. The fixed segment cursor
can pass them; no eligible-source refill scans ahead. A real later grant/revision
produces another event eligible for that same bound pipeline. Other pipeline
cursors and independently authorized original lookup remain unchanged.

Fixed context obeys the same target. Fresh compatible pins may be reused/deduped;
incompatible current pins fail `context_target_uses_not_allowed`, including when
they overlap a skipped delta. Changed source snapshots retain existing
`context_snapshot_stale`/conflict behavior. With no eligible delta, valid-shape
unused context does not create context-only work or consume a cold slot.
`task_current`, reservation, dispatch and candidate commit reuse the same live
checks; a later change blocks old results while retaining attempt/actual costs.

This is prospective input selection. Publication still validates the entire
actual read set, requested uses and current Host policy generation separately;
a narrower target neither grants publication nor caps a separately lawful use.
The chosen inputs are not guaranteed to be the complete conversation/current
world. Omitted antecedents/private changes require semantic validation and may
leave a model unknown; Host rules cannot infer them. See
[purpose-bound design](design/v1-purpose-bound-formation.md).

Before each fresh reservation and before completion, the facade rechecks the
fixed source state, scope, current attempt and `cursor_before`. It reuses M1
`_check_origin` exclusions: any excluded span blocks whole-record formation,
including newer revisions without an authorized coordinate mapping. Ordinary
M1 retirements block only the matching source revision; a higher revision stays
eligible unless forgotten. Any retired span overlaps a whole-record input.
Revocation followed by reauthorization changes state version and cannot validate
an analysis from before revocation. Removing one stale read-set member cannot
make that old analysis acceptable.

### Fixed auxiliary context

`formation_input(access, SourceSpan) -> SourceInput` pins a current whole-record
formation snapshot without reading text or requiring raw lookup. The returned
`SourceInput(source, state_version, policy_revision, recorded_at_ms)` remains
role-free. `prepare` accepts at most 1000 explicitly supplied snapshots in a
list/tuple. All fields are shape-validated before equality comparisons; bool or
float revisions/state versions/clocks cannot alias integers.

Context may come from earlier sessions or other streams. Each source scope must
contain the task stream's output scope. Known Host-output parents must also be
current, available and contain that scope before any body read or candidate
commit. This does not turn parent lookup/ordinary purposes into formation
permission: Host `formation_allowed` remains independent, and publication
checks adopted uses separately. Exclusions, retirement and policy ABA still apply.

`task.inputs` is the complete frozen read set. `task.input_roles` aligns by
ordinal with `incremental`/`context`. Deltas keep their existing event order;
extra context follows in identity order. Exact snapshots read once, and overlap
keeps the incremental role. Conflicting versions/snapshots fail. Only incremental
members update this stream/pipeline's processed-source facts; context does not
consume another stream's events. No eligible delta means no context-only work;
legal empty event segments still advance normally.

For a current active task, omission reuses its frozen inputs; an explicit set,
after exact delta-overlap removal, must match or raises `context_inputs_conflict`.
An invalid task may be replanned with an explicit new set or `()` to clear context.
Omission carries the same frozen context from the latest unfinished task at the
same stream/pipeline/cursor, including stale or explicitly released unattempted
work. If those references are no longer valid, `context_snapshot_stale` requires
Host reselection; it never substitutes a new version or silently removes context.
Completed batches, advanced cursors and other pipelines do not inherit a set.
Old attempts, charges and fixed quotas remain intact.

Schema8 adds only `formation_inputs.input_role`, defaulting historical rows to
`incremental`; roles cannot be reconstructed from changing processed-source state
or repeated feed notifications. See [design/v1-formation-context.md](design/v1-formation-context.md).

## Reservations and shared budgets

```python
maintenance.configure_budget(BudgetWindow(
    "host-window-1", 0, 1000, 5, Usage(20_000, 2_000, 500),
))
task = maintenance.prepare(access, "committed-chat", "formation-v1",
                           max_attempts=2)
reservation = maintenance.reserve_attempt(
    access, task.task_id, reservation_key="host-call-1",
    window_id="host-window-1", reserved=Usage(1000, 100, 25), now_ms=100,
)
if not reservation.replayed:
    pass  # Host may execute ONCE, after its separate external-call authorization.
```

A window is global to the database, shared by every role and stream. It has a
stable ID, half-open Host time interval and fixed call/input/output/integer-cost
limits. Same-ID configuration must be identical; windows cannot overlap, even
under renamed IDs. Windows are never reset or silently reconfigured. Cost units
are fixed by the Host; no price lookup or currency conversion occurs.

Each fresh reservation atomically validates source eligibility, task quota, all
four budgets, the window time and a persistent nondecreasing reservation clock.
Rejected reservations write no attempt or cursor. Same task/reservation key with
identical window and amounts returns the same attempt and `replayed=True`.
Conflicting reuse fails. Only `replayed=False` permits one external execution;
replaying a receipt is never permission to resend. External exactly-once execution
cannot be guaranteed by this database.

`Usage` has explicit `input_tokens`, `output_tokens`, `cost_units` integer fields.
All submitted integers (including positions, revisions and times) reject bools,
negative values, floats and values outside SQLite's signed 64-bit range. Omitted
usage means unknown, distinct from known `Usage(0, 0, 0)`. In this initial API,
`actual=None` also covers incomplete accounting and retains the full reservation.
An actual `Usage(...)` is a **final complete observation** of all three fields,
not partial running telemetry. Per-field partial settlement is deferred.

Attempts are the only accounting truth. Every reserved attempt counts as one
call forever, including failed, stale and unknown outcomes. Tokens/cost use
actual amounts when known, otherwise reserved amounts, never both. Window status
sums those explicit narrow columns using exact Python integers. Window accounting
therefore scans that window's attempts; no large-history latency claim is made.

`settle_usage(access, attempt_id, actual)` records accounting without finishing
work. It accepts late actual use after expiry, revocation or recovery. Same actual
usage is idempotent; conflicting actual usage is rejected. Actual over-reservation
and over-budget amounts are recorded honestly and reported by
`AttemptResult.budget.over_budget`; subsequent reservations respect that balance.
This module cannot cap an arbitrary external invoice. A future executor must obey
the reserved input/output/resource bounds.

## Results, failure and recovery

`finish_attempt(..., outcome="failed" | "truncated" | "unknown", actual=None)`
closes an unsuccessful/unknown attempt without advancing processing. It consumes
an attempt even with zero actual use. Retrying always requires an explicit new
reservation; there is no automatic retry. `task(...)`, `attempt(...)` and
`budget_status(...)` expose persisted state and exhausted quota.

`complete_no_candidates(access, attempt_id, actual=None)` is the public successful
**empty** result entry point. The caller asserts **complete, explicitly empty**
analysis. Missing usage does not prevent complete empty work; the reservation
stays charged. It accepts no candidate body, arbitrary success flag or SQL
callback. Usage knowledge alone cannot advance a cursor. Complete nonempty
pending proposals use the separate [Candidates.commit](candidate-api.md) API,
which atomically commits bodies/evidence/index state and processing progress.
They remain unreviewed and outside ordinary M1 recall.

A current reserved attempt atomically becomes `no_candidates`, the task `done`,
and the processed cursor advances. Done replay is idempotent even after later
source changes. Stale/recovered/previously failed attempts can settle actual usage
but cannot commit or advance. Results from older attempts cannot complete a
newer task or attempt. A transaction failure rolls back attempt/task/cursor and
usage changes together.

Only acquiring a **new MemoryStore owner** performs recovery. Any prior reserved
attempt becomes `unknown` and loses completion eligibility; its reserved charge
and attempt count remain. Prepared unreserved work stays pending, done work stays
done, and exhausted tasks remain observable. Facade reconstruction on a live
store does not imply a restart. Closing without a reported result likewise leaves
uncertain external execution; the next owner conservatively recovers it.

### Explicit failed-task closure (schema13)

```python
gap = maintenance.abandon_task(
    access, task.task_id, expected_attempt_id=attempt.attempt_id,
)
page = maintenance.list_abandoned_tasks(
    access, "committed-chat", "formation-v1", limit=100,
)
# Page through the entire ledger; do not stop at list_tasks' latest 100.
if page:
    next_page = maintenance.list_abandoned_tasks(
        access, "committed-chat", "formation-v1",
        after_task_id=page[-1].task_id, limit=100,
    )
```

Only the owning access scope may explicitly abandon a failed, truncated or
recovered-unknown task, naming its exact current attempt at the unresolved
cursor. Reserved/in-flight, unattempted pending, stale and done tasks cannot be
abandoned. `release_unattempted` remains the unattempted replan API. Error,
timeout, prepare, facade reconstruction and reopen never abandon work implicitly.
Unknown remote execution remains unknown; closure does not retry the call.

One transaction marks the task `abandoned`, advances the resolved cursor and
records its incremental input state watermarks through the same seam used by
successful completion. Context inputs do not consume another stream's events.
No candidates or successful completion are invented. The existing task's
`(cursor_before, cursor_after]` interval, frozen inputs and abandoned state are
the observable formation coverage gap; there is no second gap ledger.

`processed_position` means terminally handled, not fully successful formation.
Later independent deltas can prepare normally, while the identical source state
at a later feed position cannot gain fresh attempts. Genuine new revisions or
policy changes use existing validity rules. Renaming a pipeline to evade quota
is not a recovery procedure.

Attempt IDs, outcomes, reservations, actual usage, attempt counts and cold
rolling quota anchors remain intact. Exact repeated closure is idempotent,
including after reopen or later cursor progress. Late usage still settles;
late body/no-candidate completion cannot publish, advance, reopen or relabel an
abandoned task. Later source invalidation preserves the abandoned history.

`list_abandoned_tasks(access, stream_id, pipeline_version, after_task_id=None,
limit=100)` returns up to 1000 tasks in stable ascending
`(cursor_before, cursor_after, task_id)` order. Pass the last returned task ID
as the next cursor until the page is empty. The cursor must be an abandoned
task owned by this exact stream/pipeline and accessible scope. Pagination
survives reopen and SQLite cleanup and can discover gaps beyond the latest 100
tasks. `list_tasks` keeps its existing recent-work behavior.

## Database boundary

Schema13 widens only the task terminal-state CHECK and active-task index, and
adds an index for abandoned-range discovery. Existing schema3–12 task tables
are rebuilt inside the existing atomic migration with stable IDs/row order and
unchanged child foreign keys. All supported historical migrations remain
checked; failed migration rolls back schema/data and restores temporary FK
settings. No real memory database was opened or migrated for this slice.

Schema 3 transactionally adds `source_streams`, `source_states`, `source_changes`,
`formation_cursors`, `formation_tasks`, `formation_inputs`,
`formation_processed_sources`, `maintenance_budgets`, `maintenance_clock` and
`formation_attempts`, plus metadata indexes. Source-state versions and immutable
read sets are separate from ingestion and per-pipeline processing cursors. The
historical partial unique active-task index enforced one active task per stream. Actual and
reserved usage have separate columns; unknown actual usage is NULL.

Existing M1 data, forget exclusions, operation idempotency and output dependencies
retain their existing ownership and semantics. This module introduces no second
database, owner lock, lease, model pass, credential read, network request or
production switch. Its tables retain metadata history; metadata compaction is
deferred. Exhausted failed/truncated/unknown tasks can now be explicitly closed
as abandoned coverage gaps using `abandon_task`, preserving their accounting.

Schema 4 adds the isolated pending-candidate tables and extends attempt outcomes
with `candidates`; it preserves existing empty completion and accounting. Source
append invokes candidate invalidation in the same transaction for each effective
event, including intermediate privacy revocation in an ABA batch. The later
candidate slice is detailed in [candidate-api.md](candidate-api.md).


## Bounded executor and explicit recovery helpers

The local [FormationExecutor](executor-api.md) now drives one bounded source /
reservation / provider / complete commit / optional adoption / targeted index
step. It creates no new schema or accounting ledger and enables no production
policy. Permission and resource gates are independent; Reader, Provider, clock,
selector and gate callbacks run outside write transactions. A fresh Host clock
is used before reservation and actual dispatch; `validate_dispatch` rechecks
the reserved/current attempt, source snapshot and budget window and persists
the existing monotonic clock. No charge or cursor movement is repeated.

`list_tasks(access, stream_id, pipeline_version, limit=100)` returns recent scoped
task metadata. `current_attempt` and `find_attempt` expose the existing attempt
facts. `task_current` checks an unfinished task's fixed inputs/cursor without
reading source bodies. These do not re-run models. Existing reserved/unknown
attempts are reported; explicit new-key retry intent and remaining quota are
required for another call. Only a new non-replayed reservation belongs to a
step's cleanup; a replay cannot fail/zero someone else's reservation.

`release_unattempted(access, task_id)` marks a pending zero-attempt task stale so
the Host can explicitly prepare smaller bounds. It never advances the cursor
or deletes a task, and refuses any attempted/charged task. There is no generic
quota reset. Old owner closure retains reservation/unknown costs; validated
late Usage can be explicitly settled by the new owner without old-body commit.

## Cold rolling slots (schema10)

`cold_status(now_ms, *, max_runs=1)` returns content-free
`ColdStatus(used,remaining,max_runs,pending_reservations,earliest_ms)` for the
entire authoritative Store. `max_runs` is a Host integer1/2, never bool. It checks
the durable monotonic clock without advancing it. See [cold API](cold-reflection-api.md)
for exact half-open24h counting and unknown pending release times.

`reserve_attempt(..., cold_max_runs=1)` atomically checks cold capacity with all
existing source/task/budget/clock validations before creating an attempt. Warm
reservations do not consume cold slots. `validate_dispatch(..., cold_max_runs=1)`
counts its own already-reserved cold slot, honors stricter settings and persists
one fresh `cold_dispatched_at_ms`; a second cold dispatch is refused. These
methods charge once through the existing attempt ledger, not a new run table.

Schema10 adds only task `work_class` (old tasks default warm), nullable attempt
`cold_dispatched_at_ms`, and replaces the active index with `(stream_id,work_class)`.
Original reservation time and all cost history remain intact. Schema3's rebuilt
attempts use an explicit column list, leaving the new timestamp NULL. Migration
of existing tables/defaults/index/version is one initialization transaction;
failures roll it back. Existing source roles, comparison bindings, fingerprints,
content, FTS/embedding rows and recovery semantics are preserved.
