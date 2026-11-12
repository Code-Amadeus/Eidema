# Fixed auxiliary sources for bounded formation (schema8, unreleased)

This slice adds one missing input fact: a Host-selected earlier source was
actually included in this analysis. It does not infer a shared object/event,
choose a correction target, build a change view or qualify an adoption policy.
Real providers, semantic evaluation, Host scheduling and cold reflection remain
separate work. No frozen A/B request or retained confirmation family is consumed.

## Snapshot and role ownership

The Host pins current formation-qualified whole records with
`Maintenance.formation_input(access, source) -> SourceInput`, or supplies the same
validated DTO directly to `prepare`/`FormationExecutor.step(context_inputs=...)`.
`SourceInput` remains a source-version snapshot. `FormationTask.inputs` contains
the full read set and aligned `input_roles` records which members are incremental
versus context. `FormationSource.input_role` exposes the role with a batch alias,
without letting the model set identity, scope or permissions.

Only `formation_inputs.input_role` is added to schema8. Its default is
`incremental`, preserving all historical tasks. The role cannot be inferred from
`source_changes`: duplicate notifications may carry an already processed version
inside a later cursor window. Processed-source facts also change after completion
and across pipelines/restarts. Roles belong to each frozen task, never the source.

## Bounds and planning

Existing delta selection is unchanged. At most 1000 supplied context entries are
shape-checked and deduplicated; conflicting snapshots fail. Deltas retain event
order, exact overlapping context keeps the incremental role, and extra context
follows in identity order. The final unique input count must fit `max_sources`
before a task is written. All bodies and request/output usage share existing
limits and at most one provider call. No eligible delta means no context-only task.

`None` means reuse an unfinished plan's frozen context, including after source
invalidation or explicit release of an unattempted task. It does not mean remove
context. A current active task accepts only the same normalized explicit set.
After invalidation, an explicit new set/empty set can replan; omitted stale refs
report `context_snapshot_stale` without silently refreshing, dropping or sending.
The existing latest unfinished stream/pipeline/current-cursor task supplies this
fact, with no new ledger. Completed batches/advanced cursors/other pipelines do
not inherit context. Prior attempts, fees and quotas remain visible.

## Scope, permissions and lifecycle

Source scopes must contain the output scope: shared-to-private is safe,
private-to-shared and project-to-character are not. The same rule applies to
every current registered Host-output parent before reading or pending commit;
surface source-stream flags cannot launder narrower parent content. Checks use
existing memory/recall-use metadata and `MemoryStore._scope_contains`.

Host formation permission remains separate from raw lookup and later adopted
uses. Parent lookup/ordinary masks do not become a formation gate. Publication
still checks the complete current read set and each requested use. Ordinary
post-publication changes follow necessary support/transition, privacy follows
the full read set. Explicit review preserves independent pending items after an
unreferenced ordinary parent change, while retaining historical parent scope and
all privacy/necessary-evidence checks.

Raw projections additionally require known parents to allow lookup and contain
the original source-stream scope. Shared surface flags cannot expose private
parents, even if a narrower formation task can legally read that source. The
shared lookup boundary also rejects unsafe historical cache detail/index/recovery
without broadening the source or blocking valid private formation.

Historical pending-body reads and both projection kinds use the same qualification
as review/delivery. Internal global indexing takes owner/scope from the selected
authoritative stream/task rather than manufacturing an AccessScope. It rechecks
before splitting, every passage and commit. Invalid earlier items are skipped
before valid list/index/postprocessing limits; cleared states remain observable
as recovery metadata. No new permission cache or retry state is introduced.

Only incremental inputs update the task stream/pipeline's processed-source facts.
Context can supply joint support/transition, raw lookup where separately allowed,
targeted indexes and metadata-only recovery. Cross-stream processing never marks
that other stream's events as consumed. Recovery does not reread Host originals
or call the formation model again; existing candidate/cache bodies may be read
for qualified adoption and indexing postprocessing.

Synthetic tests cover both sides of these boundaries, historical schema7 task
states, rollback and two restarts. They prove mechanics, not model accuracy,
recall, real latency or relation semantics. APIs: [Maintenance](../maintenance-api.md),
[executor](../executor-api.md), [candidates](../candidate-api.md),
[retrieval](../retrieval-api.md), [schema/migration](../m1-api.md).
