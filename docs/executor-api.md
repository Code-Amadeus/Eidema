# Bounded formation executor (local unreleased schema 13)

Schema13 adds explicit failed-task closure and optional
[Host durable delivery](source-delivery-api.md). The executor never abandons a
task implicitly. `resume` reports an abandoned task as `stage="abandoned"`,
`code="formation_coverage_gap"`; permitted existing raw projections may still
be indexed without source reading, generation or adoption. Attempt accounting
and the unresolved/successful coverage distinction remain visible.

Schema12's [evidence delivery API](evidence-api.md) is an explicitly selected Host
consumer. It does not change this executor's wire, prompts or model behavior.

`FormationExecutor` connects the existing committed-source, budget/attempt,
candidate, dependent publication and retrieval contracts. It uses Maintenance's
fixed task inputs, including schema8 input roles, with no additional run ledger,
scheduler, HTTP client or model SDK. Host code explicitly invokes
one bounded step. Construction only retains objects; it reads no sources,
credentials or model resources and creates no thread or task.

```python
from eidema import FormationExecutor

executor = FormationExecutor(
    store, host_source_reader, provider_adapter,
    authorized=host_execution_permission, ready=host_resource_ready,
    clock=host_utc_milliseconds,
)
report = executor.step(
    access, "committed-stream", "qualified-pipeline-version",
    window_id="host-budget-window",
    target_uses=["ordinary"],
)
```

No authorization callback means denied before source reading or metadata
progress. No Host clock means no generation. No selector means proposals remain
pending; this does not require every candidate to be manually confirmed. A provider's prior access, a `fact` label and valid
JSON grant neither execution, transfer nor adoption permission. Host identity,
recipient/material transfer, actual model configuration and semantic policy
qualification remain Host responsibilities. All examples/tests in this slice
use synthetic adapters and enable no real automatic-adoption policy.

`step(..., target_uses=None)` shares Maintenance's prospective-use contract.
Only list/tuple `lookup`/`ordinary` values are accepted; the optional target is
normalized before Host callbacks/body work. `None` remains inheritance, while
explicit `[]`/`()` requests unconstrained planning and can conflict with an old
binding. It applies equally to warm formation/comparisons and cold reflection.
Purpose-ineligible delta originals never reach Reader/Provider.prepare or raw
materialization/indexing in that step; independent lookup is still available where
separately permitted. No eligible delta completes metadata-only without generation,
attempt or cold slot. Current incompatible fixed context returns
`context_target_uses_not_allowed`; invalid shape/binding returns
`invalid_target_uses`/`task_target_uses_conflict`. Existing scope/staleness errors
retain their owning behavior. See [maintenance planning](maintenance-api.md#prospective-target-uses-schema11).

The target is not forwarded as model authority metadata. Host prompt/provider/
pipeline configuration owns the intended task, and changing target needs a new
pipeline version. A filtered read set does not promise complete conversation or
current-world context; no Host inference fills omitted antecedents or private
counterexamples. Default unconstrained formation remains supported. Publication
and explicit user acceptance retain their separate, unchanged authority gates.
An idle call that creates no task does not persist intent; Host configuration
must keep supplying the target until a task binding exists.

## Fixed comparison output contract

`ComparisonExecutor` uses this exact bounded step/reservation/usage/commit/resume
implementation with one fixed comparison-v1 codec. `FormationExecutor` continues
to use strict formation-v2; neither format falls back to the other. There is no
public arbitrary-codec argument, additional execution loop or relation-review
model call. The codec, provider instance and work class are captured for a step.
Host pipeline versions must bind prompt, provider configuration, output contract
and work class. FormationExecutor and ComparisonExecutor remain warm by default.

Comparison-v1 emits a complete batch of statement/comparison_kind/left/right and
optional extra support. Endpoints use only current batch source aliases and exact
quotes, never Memory IDs, coordinates, revisions or commands. The codec creates
`proposal` candidates; labels are comparison data, not semantic qualification or
permission to publish. Source/context versions, full-read-set privacy, scope,
purposes, budgets and late-result rules remain unchanged.

The separate [comparison API](comparison-api.md) reads qualified adopted Memory
bodies and can discard a dependent view. Resume may read existing qualified
candidate/cache bodies for adoption/indexing, but never rereads Host originals or
generates a replacement comparison. `ColdReflectionExecutor` is the thin fixed
comparison-v1/cold entry point on this same loop, with Host `max_runs=1` or2
captured for each step. It checks rolling capacity before any original read or
Provider.prepare and rechecks at reservation/dispatch; no catch-up loop or second
generation shares a slot. It returns content-free `cold_quota_exhausted`,
`task_work_class_conflict`, `invalid_cold_max_runs` or `clock_rollback` codes for
these failures. Normal replay/resume/indexing remain quota-free and generate
nothing. See [cold reflection API](cold-reflection-api.md); no scheduler is added.

## Reader, model input and immutable request

The reader implements
`read(SourceInput, *, max_chars, max_bytes) -> SourceContent`. It returns the
complete canonical body of that exact whole-record identity/revision, with
`speaker_role="unknown"` and optional `speaker_ref` defaults. Revision
substitution, empty bodies and exceeded total Unicode-character/UTF-8 byte
bounds fail; there is no truncation or silent source subset. The Host guarantees
completeness and attribution. Model-visible metadata changes must be reflected
in a new Host source version; same-revision text/metadata cannot be swapped.
`AccessScope.user_id` is never inferred to be a source's speaker or subject.

Provider `prepare(tuple[FormationSource], *, max_output_tokens, timeout_ms)` is
pure local preparation. `FormationSource` contains only the batch alias (`s0`,
`s1`, ...), text, Host speaker role/reference, known source record clock and
`input_role` (`incremental` or `context`, default `incremental`).
It contains no SQL record key/revision, AccessScope or permission authority.
The executor exclusively maps aliases back to the fixed `SourceInput` objects.

`step(..., context_inputs=None)` forwards explicitly pinned auxiliary inputs to
Maintenance. They share `max_sources`, total character/byte limits, the counted
request and one generation budget with deltas. No semantic relation is inferred
from loading context. Frozen roles and aliases survive task replay; context alone
cannot trigger a model call. `None` preserves an unfinished plan's context even
when it needs replanning; stale references return `context_snapshot_stale` without
body reads or generation. Explicit replacement/empty sets follow the
[Maintenance contract](maintenance-api.md#fixed-auxiliary-context).

Every source and registered output parent must fit the task scope before reading
or committing pending material. Scope validation applies to both roles, while
Host formation permission and later adopted uses remain separate. Cross-stream
raw caches still require their own lookup permission; formation-only context
produces no raw cache. Recovery uses the same persisted full read set, without
another source read or generation.

Preparation returns frozen `PreparedCall(pipeline_version, payload: bytes,
reserved: Usage)`. The reservation must include the complete prompt/metadata
and output/cost upper bounds and fit `ExecutorLimits.max_usage`. The immutable
bytes counted during preparation are passed unchanged to
`generate(payload, *, max_output_tokens, timeout_ms)`. The provider has a fixed
`pipeline_version` matching the task; one step captures one provider instance
for preparation and generation. Replacing it with another instance, even under
the same pipeline string, fails instead of forwarding the old payload. There
is no fallback, request repair or second generate call.

The adapter returns frozen `ProviderResult(content, finish="stop", actual=None)`.
It owns its tokenizer, transport and finite timeout/output enforcement. The core
passes finite bounds and checks response size and reported actual usage; it
cannot kill an arbitrary synchronous callback. It creates no per-call timeout
thread. Host adapters must enforce cancellation/timeouts in their actual I/O.

`ExecutorLimits` sets total source chars/bytes, response chars, maximum request
`Usage`, I/O timeout, postprocessing item limit (1..64) and chunk limit (1..4096).
Limits do not replace the durable Maintenance budget or attempt quota.

## Permissions, resources, fresh time and one dispatch

`authorized()` and `ready()` are independent local Host callbacks. They perform
no model/network calls. Permission denial stops source/dispatch/commit; resource
busy defers new heavy work. If resources become busy during generation, a still
authorized/current complete result can commit as pending, with adoption/index
deferred. Permission loss instead prevents the body commit while preserving cost.

`clock()` is the only execution/adoption time source and returns UTC milliseconds
as an integer. It is called outside write transactions, freshly before reserve
and before dispatch. `Maintenance.validate_dispatch` checks the current reserved
attempt, source snapshot and budget window and advances the existing persistent
monotonic clock without charging again. Final permission/resource/provider
binding callbacks precede that fresh clock/checkpoint; successful validation goes
directly to the captured provider's generate call. Source `recorded_at_ms` stays
the Host input's recorded clock, never the execution time. A window that ends
during an already dispatched call cannot erase its costs or block accounting.

Each Store shares a nonblocking formation lock across facades. A concurrent
second step returns busy before reading or reserving. This is a per-Store lock,
not a device-wide or cross-process Provider resource lock; the Host manages
shared provider/model resources through its own resource policy.

The default stable reservation key is `initial`. Existing matching or current
attempts return metadata without new preparation/dispatch, including reserved,
unknown and failed work. A new attempt requires explicit `retry=True` and a new
non-default reservation key, plus an existing eligible task and remaining quota.
The executor never generates a fresh UUID to turn a wake into a retry. Only an
attempt newly reserved by that invocation may be finished/zero-settled during
its cleanup; foreign/replayed reserved work is strictly read-only.

Callbacks, quote location and provider work run outside database write
transactions. Existing commit/source hooks recheck the actual fixed read set.
Source ABA, correction/forget, authorization loss and owner recovery block stale
body commit. Known actual usage is settled before parsing or eligibility checks;
unknown usage retains the conservative reservation. Actual zero stays zero.
Provider over-reservation usage is recorded and reported as a contract failure;
there is no raised limit or second call.

If the Store closes during a call, the old executor never creates a replacement
connection or writes across owners. Its reservation remains durable and the new
owner recovers the attempt as unknown. A report can carry validated `actual`
Usage with `usage_pending=True`; the Host explicitly calls
`Maintenance(new_store).settle_usage` using that attempt ID. No old response body
is restored and no unknown call is automatically repeated.

## Strict whole-batch v2 parsing

`parse_formation_v2(content, alias_to_source)` is a pure local codec, adapted
from the earlier offline contract without importing or executing that experiment.
It accepts exactly `{"complete": bool, "items": list}`. Duplicate keys,
NaN/Infinity, trailing/incomplete JSON and `complete=False` fail. Every item
requires `statement`, `kind` and nonempty flat `support`; the only optional field
is `transition_evidence`, with missing/null/empty equivalent. Quotes contain
only `source_id` and nonempty `quote`. Model-selected scope, revision, record key,
coordinates, purpose, clock, operation IDs and extra fields are rejected.

The whole result must finish normally and validate. One invalid item or quote
rejects the entire batch. The codec assigns item keys by output position, and
Candidates reuses unique exact Unicode quote location and its existing total
limits. It performs no fuzzy matching, translation, JSON repair or semantic
condition/subject/truth certification. A complete empty result uses
`complete_no_candidates`; nonempty results use `Candidates.commit`. Partial
success cannot advance the cursor. Invalid output still pays its actual cost.

## Resume without generation or another ledger

Formation commit and adoption/index completion are distinct. After commit the
task/attempt/candidate/operation tables are the recovery authority. Use
`Maintenance.list_tasks` for recent scoped pipeline work,
`current_attempt`/`find_attempt` for metadata and `Candidates.result` for durable
versioned references (including terminal items).

```python
report = executor.resume(access, task_id)
if report.remaining:
    report = executor.resume(access, task_id, references=report.remaining)
```

This example shows explicit bounded caller-driven continuation, not a background
loop. `resume` never reads Host sources or invokes Provider preparation/generation.
Reserved/unknown/failed/truncated work reports its formation ledger state while
independent permitted raw cache indexing may resume. Done candidate
work restores current references. Accepted/published items are not adopted again;
rejected/invalidated/forgotten items cannot revive. Without a selector pending
items remain available for review rather than being rejected to empty a queue.

A selector receives a current candidate and returns `None` to retain it or an
`AdoptionDecision(authorization_id, generation, memory_kind, uses=("lookup",))`.
The trusted Host supplies this already qualified local policy. The executor
does not infer qualification. It uses a stable operation/item key and the exact
captured decision; a stale generation is deferred, never refreshed or retried
inside the step. `publish_derived` rechecks all source, purpose, known output
parent and scope restrictions. Clock time is taken freshly for the actual
publication write. A selector failure preserves the committed pending body.

`StepReport` contains fixed stage/error codes, opaque task/attempt IDs, budget and
usage, candidate/publication/raw references and degradation flags. It contains
no source/response/exception text. `candidates` is the current full authoritative
reference set. `remaining` contains selection work not completed within this
call's `post_limit`, including a deferred adoption decision; an item deliberately
left pending has completed that local decision and does not starve later items.
A caller can consume remaining refs programmatically; no manual user queue or
new checkpoint is needed. After restart it may re-enumerate and partition current
refs again. Foreign/stale explicit refs are refused. `post_pending` separately
indicates adoption/index/resource backlog, including unavailable embeddings;
it is not a claim that `remaining` alone represents index completion.

## Raw paths and bounded targeted indexing

`materialize_raw=True` optionally caches currently permitted originals after a
fixed reader result. Raw lookup checks its independent permission; raw content
can stay searchable even when formation fails. Formation-disabled/lookup-enabled
sources remain available through the independent Retrieval API; a formation step
does not promise to consume all raw sources. Raw vector work is independent of
formation outcome. `resume` restores this task's already existing raw projections
through `Retrieval.source_references(access, fixed_inputs)`, even after empty,
failed or uncertain/crashed formation. That method selects only metadata and
rechecks each source's current lookup permission and exact snapshot separately;
one withdrawn member does not block another legal original. It never creates a
cache or reads a Host body. The executor indexes only these explicit task refs,
with ready rows excluded before limits. Busy/missing/failed embedding work is
reported through `post_pending`, including when formation has no candidates.
Explicit recovery requires current execution permission and resource readiness;
there is no new generate or SourceReader call.

Pending review projections and adopted M1 memories use their existing FTS and
index authority. No embedder means lexical paths plus pending vector work; no
model is loaded/downloaded. Each resume performs at most one bounded embedding
channel, sharing the existing fairness/index locks. Failed embeddings remain
observable and are not silently retried.

Both index facades accept optional `access` and versioned `references`. Target
scope/version/availability filters precede batch limits, and commits recheck
versions. Omitted refs preserve old global-index behavior; explicit empty refs
index nothing. The executor always passes explicit refs for its batch, so another
user/character's pending work cannot be embedded as a side effect. Indexing is
not recall/delivery permission: M1 purpose-aware recall/revalidation remains the
authority for model input. Old/withdrawn/forgotten/closed results cannot restore
index data. The Host owns external embedding transfer permission as well.

## Explicit unattempted replan and limits

`Maintenance.release_unattempted` marks only a pending task with zero historical
attempts stale, without moving the cursor. The Host can then prepare smaller
bounded source batches. Any attempted/charged task is refused; this is not a
quota reset. A single oversized source requires a different Host-approved
projection/configuration and is never silently truncated or skipped. Exhausted
failed tasks remain visible with original backlog/lookup paths. The Host may
explicitly close failed/truncated/recovered-unknown work with
[`Maintenance.abandon_task`](maintenance-api.md#explicit-failed-task-closure-schema13),
preserving a discoverable formation coverage gap while advancing terminally
handled progress. This does not refresh attempts, refund budget/cold quota or
make late results publishable. Pipeline migration remains separate work.

Schema10 introduced the two cold task/attempt controls and per-class active index.
Schema11 added only the frozen prospective task-use mask; schema12 adds the
separate complete-evidence and output-read lifecycle seam described above;
schema13 adds the abandoned terminal state, bounded gap discovery and optional
metadata-only Host outbox;
package0.1.3/dependencies, production chat switches and paused experiments remain
unchanged. Synthetic transport/selector/vector tests prove
mechanical routing, not model quality, accuracy/recall or complete warm/cold MVP.
