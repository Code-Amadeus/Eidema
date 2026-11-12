# Bounded formation executor

2026-11-12. Baseline `6f28d35ebf735ebf70179eda5569bac697698db0`, schema7, 415
existing tests. This slice connects committed source -> bounded formation ->
complete candidate commit -> optional approved adoption -> scoped retrieval
preparation/index -> restart recovery. See [executor API](../executor-api.md).

## Owning layers and facts

One new executor module owns the orchestration and pure whole-batch v2 codec.
Maintenance remains the sole owner of source snapshots, task/attempt state,
budget, monotonic execution clock and cursors. Candidates remains the sole
commit/adoption authority; Retrieval and Store retain their index authorities.
No new schema, run/checkpoint table, model client, lease, task DSL or source
content ledger is justified: current attempts, candidate submissions and unified
operation keys already express recovery facts.

The reader returns the exact fixed canonical revision with Host speaker
metadata. The model sees only aliases, bodies, attribution and recorded clocks;
AccessScope is not subject attribution. Provider preparation counts one immutable
bytes request including the full prompt and metadata, then one captured adapter
instance generates at most once. Strict parsing checks structure and whole-batch
completeness, then reuses exact quote location. It does not infer semantic
eligibility or detect omitted meaning.

## Boundaries and recovery

Explicit execution/transfer permission and resource readiness are separate local
Host callbacks. Default permission denies. Busy defers heavy work but permits
an already completed, current and still-authorized result to commit pending;
revocation blocks that commit and preserves actual fees. No callback or model
work runs under a database write transaction.

Fresh Host clock readings at reservation and actual dispatch prevent an old
start time from authorizing a call after the budget window. The existing
Maintenance clock enforces monotonicity. Final gate/provider checks precede the
dispatch checkpoint, which leads directly to the captured provider call. Source
record clocks are unchanged. The adapter owns enforceable I/O cancellation and
output caps; the core cannot kill arbitrary synchronous Host callbacks.

A Store-wide nonblocking formation lock prevents two facades from starting
overlapping work. It is not a device resource lock. Stable default reservation
keys, lookup of every existing current attempt and explicit new-key retry intent
prevent wakes/restarts from silently generating again. Cleanup owns only a new
non-replayed reservation; existing reserved attempts cannot be failed or zeroed
by a read-only wake. Unknown execution is reported, never guessed successful.

Usage settles independently before parse/quote/permission result checks. Actual
zero, unknown reserved charge and provider overage remain distinct. Window end
does not erase spent cost. A closed old owner cannot reconnect across recovery;
it reports validated late usage for explicit new-owner settlement and never
restores old response content.

Done tasks resume only from durable candidate/operation references. A Host local
selector can retain pending or supply an exact approved adoption decision; stale
generations are not refreshed in the executor. A partial adoption survives
restart without another generate. Bounded `remaining` refs allow the caller to
continue later items even if an earlier one stays pending, without a second
checkpoint ledger. Index backlog is separate from selection completion.

Targeted index APIs filter explicit scoped/versioned refs before limits and
recheck at commit. The executor never consumes unrelated global pending work.
Raw lookup materialization remains independently authorized and can survive a
formation failure. Explicit resume discovers existing task-local raw refs from
fixed input metadata and recovers their vector work even after empty/failed/
uncertain formation, without SourceReader or generate. Current permission and
resource gates apply, and a revoked member does not block other legal originals.
No model download or dynamic credential/configuration discovery is added.

Only an unattempted pending task can be explicitly released for a smaller plan.
Spent quota/fees cannot be reset by release. Exhausted tasks remain visible;
single-source oversize is an observable Host projection/configuration issue.

## Evidence and remaining work

Task-local fake readers/providers/selectors/embedders cover default denial,
aliases/attribution, immutable payload identity, strict batch parsing, budgets,
fresh clocks, read-only reservation replay, concurrent facades, source ABA,
permission versus busy, forget, close/reopen late usage, partial commit/adoption,
targeted index scope/version filters and a complete Chinese/Japanese lifecycle.
The delivery record provides the exact full-suite result, hashes and a short
content-free synthetic event transcript. Real semantic validation and production
installation are not part of worker delivery.

The broader MVP still needs actual formation/adoption quality experiments,
independent relation/decision/local-view evaluation and a cold reflection
product. This mechanical executor does not qualify the fake selector or claim
model accuracy/recall. The paused Flash A/B and eight retained families remain
untouched; external model/network requests are zero.
