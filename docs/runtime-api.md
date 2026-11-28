# Explicit Host runtime

`MaintenanceRuntime` is an optional mechanical driver for the existing formation
executors. Construction performs no SQL or adapter calls. Importing it starts no
thread, timer, model, transport or credential lookup. The default configuration
disables formation. The caller explicitly initializes the Host checkpoint and
wakes `tick` on startup, committed-source changes and suitable idle opportunities.
Run ticks on a serialized owner outside the foreground UI path.

```python
from eidema import MaintenanceRuntime, RuntimeConfig, RuntimeLane

lane = RuntimeLane(
    "session-warm", access, "committed-session", "formation-v1", executor,
    target_uses=("lookup",), materialize_raw=True,
)
runtime = MaintenanceRuntime(
    store, (lane,), runtime_id="host-runtime-1",
    sync=host.sync_lane, clock=host.now_ms,
    config=RuntimeConfig(),  # enabled=False
)
runtime.initialize()
report = runtime.tick(window_id="existing-host-budget")
```

`RuntimeConfig(enabled=False, quiet_ms=1000, max_wait_ms=5000, batch_events=8,
sync_limit=100)` supplies engineering defaults, not measured model-quality
settings. Replace `runtime.config` explicitly to change scheduling. Disabling
scheduling prevents future formation/resume/abandon units while metadata delivery
continues. Permission and resource gates remain independently owned by the
injected executor, including its checks after an in-flight provider response.

`RuntimeLane(key, access, stream_id, pipeline_version, executor,
target_uses=None, context=None, max_events=100, max_sources=100,
materialize_raw=False, failure_policy="hold")` binds one pipeline. A tick scans
at most 64 lanes. Owners with more lanes continue the bounded sweep while
`RuntimeReport.scan_remaining` is nonzero. Keys and `(stream_id, pipeline_version)` pairs must be
unique. The persisted binding includes access scope, work class and target uses;
reusing a runtime ID for changed identities fails. `initialize` may append new
lanes while retaining the exact prior ordered prefix, preserving its round-robin,
dirty and postwork checkpoints. Removal, reordering and rebinding fail. After an
append, old runtime objects must be replaced; their stale binding fails on tick.
Context selection, batch limits, resource gates,
failure policy and scheduling settings can be changed explicitly without
relabeling existing core tasks. A cold lane uses `ColdReflectionExecutor` and its
existing default one/optional two runs per rolling 24 hours.

`context(lane)` returns visible, current `SourceInput` references, or `None` to
retain the existing prepare contract. It runs only when planning a new task.
An already active frozen task keeps its original context even if later source
events arrive. Context callback failure leaves the opportunity blocked before
source body reads. No model planner or adoption policy is supplied.

The injected `sync(lane, *, limit)` must return the `SourceDelivery` from a fresh,
bounded `SourceOutbox.deliver` or equivalent public ingestion of committed source
events. Its receiver progress must match `Maintenance.progress` for that exact
lane. Partial delivery or a mismatched receipt is observable and cannot enable a
formation/resume unit. Every visited lane receives at most one bounded prefix on
that tick. Delivery runs when formation is disabled or permission/resources are
unavailable, so source withdrawal does not wait for model access.

The Host must also synchronize before other memory consumption and during
in-flight source/policy changes so the executor's existing completion checks see
invalidation. A receipt from an earlier tick is never cached as permission to
execute. The runtime cannot replace the Host's canonical commit seam or serialize
other Host consumers on its own.

Ticks visit at most the configured lane count and run at most one
`executor.step`, `executor.resume` or `Maintenance.abandon_task` unit. Bounded
metadata scans, synchronization and gate checks can visit blocked lanes before
finding a runnable sibling. A durable round-robin pointer advances before each
visit, preserving fairness after restart. There is no catch-up generation loop.
The Host serializes ticks and source consumption across runtime objects/processes;
the runtime's local lock only rejects reentry into that object.

Warm inputs become due after a quiet interval, the maximum observed dirty wait,
or the pending-event threshold. First dirty means scheduler observation time,
independent of source `recorded_at_ms`. New arrivals refresh quiet time while
retaining the original maximum-wait anchor. Anchors survive reopen. A task is not
created before its new work is due. Invalid or rollback clocks are reported;
metadata synchronization continues and no model preparation occurs.

`tick(window_id=...)` uses an already configured shared core budget. The runtime
does not configure/reset windows, costs or cold quota. New formation always uses
`reservation_key="initial"`, `retry=False`, `max_attempts=1`. A failed, truncated,
unknown or live reserved task is held by default. Explicit lane
`failure_policy="abandon"` resolves only terminal unsuccessful attempts with the
exact current attempt ID. A live reservation is never cancelled. Abandonment
retains costs/quota and exposes a formation coverage gap.

Schema 20 stores lane binding, round-robin order, clock anchors and postwork
progress in the same SQLite file as the source, task and attempt ledgers.
`initialize` and `tick` reject an outer write transaction. Host callbacks run
outside short SDK write transactions.

For an older installation, use
`MaintenanceRuntime.import_legacy_checkpoint(store, path, runtime_id=...)`
before initializing the runtime. It opens the old scheduler file read-only
and records the imported cursor exactly once. Keep the old file with the
pre-upgrade backup. `bound_lane_keys` returns the durable lane order so a
restarting Host can recreate adapters, including already bound paused lanes.
An invalid legacy checkpoint blocks scheduling for that runtime. Replacing a
receiver Store requires a fresh runtime checkpoint.

The scheduler checks cadence and the budget before probing resources for new
formation. When a due unit is deferred with `resource_busy`, wait for a Host
ready event or poll the in-memory resource probe before reentering `tick`.
An issued provider request can settle even when the foreground has become busy.
When only indexing remains and no embedder is configured, the checkpoint stays
pending while other work can advance. Wake the runtime after attaching an
embedder.

`FormationExecutor` accepts two optional Host hooks. The
`prepare_inputs(access, task, max_sources)` hook returns the prepared task
and its canonical reader. The `source_guard(access, task, contents)` hook
returns a context manager which validates the exact inputs at dispatch,
candidate commit and publication. For resumed publication, `contents` is
absent and the Host reopens the task's recorded revisions. A guard can raise
`FormationStopped(stage, code)` with a bounded result reason.

`Maintenance.list_resolved_tasks(access, stream_id, pipeline_version,
after_position=0, limit=100)` pages `done` and `abandoned` tasks in strictly
increasing `cursor_after` order. The last task's `cursor_after` is the next
`after_position`. It uses existing resolved intervals, not rowids or the latest
100 tasks. Resolved includes coverage gaps; it does not mean successful formation.

Earlier unresolved postwork in a lane precedes its next formation. Discovery uses
the core resolved intervals, so a process exit after candidate commit and before
the Host checkpoint resumes postwork without another provider call. Candidate
references come from `Candidates.result`, which preserves immutable item order
and includes terminal rows with current versions. The runtime repeatedly resumes
the same ordinal chunk, bounded by `executor.limits.post_limit`, until
`StepReport.post_pending` is false. Only then does it advance that chunk offset.
`StepReport.remaining` alone cannot acknowledge indexing. This converges with
small post limits and clipped indexing (`max_chunks=1`), and replay after a lost
checkpoint is idempotent. Existing core invalidation/forget rules prevent old-body
resurrection. Index failure or unavailable resources hold that lane's mechanical
progress while independent lanes retain opportunities.

`RuntimeReport` is content-free. `stage` distinguishes `disabled`, `idle`,
`backlog`, `coalescing`, `blocked`, `denied`, `deferred`, `budget`, `cadence`,
`held`, `abandoned`, `formation` and `postprocessing`. `unit` is `formation`,
`postprocessing`, `abandonment`, or `None`; a formation unit can return before
dispatch. `step` retains the existing executor stage, accounting metadata and
`post_pending`. `observations` records `(lane_key, stage, code)` for visited
lanes. `delivery` and `received_position` describe delivered source metadata;
`processed_position` describes terminal formation handling; and
`postprocessed_position`, `post_task_id` and `post_offset` describe separate
mechanical postwork. Inspect abandoned intervals for coverage gaps.
`semantic_review="pending"` reports existing scoped pending candidate state,
separately from indexing/postwork. `none` means no pending candidates in that
lane; `unavailable` means state could not be read, and a report without a selected
lane uses `not_evaluated`. These metadata statuses make no semantic decision:
mechanical completion is separate from candidate qualification. Without an
explicit selector, pending candidates stay outside ordinary memory recall even
after their review index is ready. This slice supplies no production policy or
model-quality qualification.
