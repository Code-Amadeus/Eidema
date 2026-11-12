# P1: prospective formation uses at the planning boundary

Local unreleased schema11, package0.1.3 unchanged. This slice fixes an input
planning gap, not a publication defect: formation previously selected eligible
sources without knowing intended adopted use; publication correctly rejected
broader use of a mixed actual read set. Independently authorized originals are
unaffected. No product integration, real provider, model pass or semantic
qualification is supplied here.

[S1's zero-call replay](../experiments/source-grounded-replay-results-20261112.md)
motivates this boundary under its stated conservative old-purpose mapping.
Ordinary cohorts retained registered input groups; that was input availability,
not evidence that newly constrained outputs have semantic quality. P1 tests use
fresh synthetic records rather than S1 gold or recorded outputs.

## One missing fact and one persistent field

Maintenance.prepare and the shared bounded executor accept `target_uses=None`.
The parser accepts list/tuple `lookup`/`ordinary`, deduplicating into the existing
1/2 bits. `None` inherits a historical stream/pipeline target or defaults0 for a
new task. Explicit empty means a request for0. This distinction prevents an
omitted option on later batches/restart from silently broadening a prior target.
FormationTask exposes a final immutable target_uses tuple; no model-visible field
or source/body metadata changes. Host pipeline version/prompt/provider bind intent.

Schema11 adds only `formation_tasks.target_use_mask INTEGER NOT NULL DEFAULT 0
CHECK(target_use_mask BETWEEN 0 AND 3)`. Historical task rows become0. Task rows
remain the sole historical stream/pipeline binding; a nonempty/empty target or
work class cannot be changed after any existing task, including done/stale/
released work. A new Host pipeline is required. No-events calls create no task;
Host configuration must retain/pass intent until there is a historical binding.
The active index remains `(stream,work_class)`; there is no parallel lane per use,
additional registry, queue, cost ledger or automatic orchestration/model retry.

## Shared live qualification before body access

The same owning helper is used for selected deltas, fixed context and
task_current. Existing formation/scope/exclusion/current-source checks remain.
It first runs the identical known-parent current/version/scope validator without
a purpose requirement. Target0 then adds no purpose gate: formation-only sources
and lookup-only parents remain analyzable under the existing general contract.

For a nonzero target, the source's actual derived-use bits must cover every bit.
Known output parents must also permit each requested use and contain the task
scope. The existing Store reference validator checks these facts; no authority
cache/map or semantic identity rule is added. The base and added purpose checks
run under the same Store lock/transaction ownership without callbacks. Only after
that identical base validation passed can its added purpose check's existing
stale_memory_version mean a purpose mismatch; that one case is skipped. Actual
base staleness, scope expansion and unknown errors are not caught as ineligibility.

Revalidation reaches reservation, dispatch and candidate commit through the
existing current-task path. A source or known parent changed after planning
cannot authorize an old body/result; actual usage and a cold reserved/dispatch
slot remain counted. New-owner unknown recovery does not silently regenerate.

## Fixed segments and explicit context

The existing max_events/max_sources scan first fixes a bounded event segment,
including identities that will be purpose-ineligible. Filtering never searches
ahead or substitutes a later revision. Only selected incremental sources become
processed markers; skipped sources remain unchanged and can serve independently
authorized lookup/other pipelines. That pipeline cursor advances over the fixed
segment. A later actual grant/revision emits a new event that can be processed.
No eligible delta completes metadata-only, with no Reader/Provider work, attempt
or cold slot.

Supplied context is shape-checked early. When an eligible delta needs it, context
must satisfy the same target and exact pin/scope checks. Current incompatible
context fails context_target_uses_not_allowed; source snapshot changes retain
the existing context_snapshot_stale/conflict wrapping. It is never silently
dropped, updated or promoted. Exact overlap deduplicates only against already
eligible incremental inputs. With no eligible delta, valid-shape unused context
does not trigger context-only generation. None/context inheritance and explicit
replanning retain their existing meaning independently of None/target inheritance.

## Publication, raw fallback and semantic limits

Planning is not publication authority. Candidates.publish_derived remains
byte-identical, rechecking every actual source/parent, requested use and Host
policy generation. A narrow planning target does not grant a broader use or cap
a use independently authorized by the actual read set. Explicit accept remains
the user's separate independent-save operation. Target0 grants no publication.

Raw lookup has its own permission. A source omitted by a targeted step can remain
lawfully pinnable/materializable/readable, while that step never reads/copies/
embeds the omitted body. No raw fallback scheduler is claimed. Existing legal raw
caches are not cleared or rewritten by planning.

A purpose-compatible selection is not necessarily complete conversation or
current-world context. Missing antecedents, omitted private changes and
counterexamples remain model/qualification questions. Host flags cannot infer
their meaning. Synthetic two-date pronoun/counterexample tests prove exact
visible/omitted sets and lifecycle only; handcrafted fake outputs are not measured
precision, recall or actual answer benefit. No selector means pending, not a
requirement that every candidate enter a manual confirmation queue.

## Migration boundary

Versions3–10 add the one default0 column within initialization's existing atomic
transaction; versions1/2 create current control tables normally. No source grants,
Memory/candidate bodies, role/index schemas, fingerprints, cold timestamps,
attempts/costs, cursor history or publication/forget behavior changes. Old
schema7/9/10 reconstructions retain their historical SQL hashes (explicitly
distinguishing raw bytes from universal-newline text). Injected failures restore
old columns/version/data/indexes, and both restarts preserve0 and unknown costs.
This is engineering validation, not full warm/cold MVP completion.
