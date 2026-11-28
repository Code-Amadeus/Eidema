# Bounded sourced cold comparisons (schema12, local unreleased)

Schema12 adds [complete evidence delivery and output reads](evidence-api.md);
the cold executor's wire and scheduling/formation behavior stay unchanged.

`ColdReflectionExecutor` produces one finite batch of the existing comparison
records from Host-selected cross-time inputs. It reuses ComparisonExecutor's
strict comparison-v1 codec, source/context qualification, Candidates, optional
qualified-policy publication, Comparisons lookup, directed invalidation and
attempt/usage recovery. There is no second summary store, scheduler daemon,
transport, model client or automatic ordinary-chat injection. Package0.1.3 is
unchanged and this development schema is not deployed.

```python
from eidema import ColdReflectionExecutor, Maintenance

executor = ColdReflectionExecutor(
    store, host_source_reader, comparison_provider,
    authorized=host_cold_execution_permission, ready=host_resource_ready,
    clock=host_utc_milliseconds, max_runs=1,
    selector=qualified_host_selector,  # omit until separately qualified
)
report = executor.step(
    access, "committed-stream", "host-cold-comparison-pipeline",
    window_id="host-budget-window", context_inputs=chosen_cross_time_inputs,
    target_uses=["ordinary"],
)
status = Maintenance(store).cold_status(host_now_ms, max_runs=1)
```

Construction only retains Host objects. The Host chooses actual committed
incremental inputs, any fixed auxiliary context, prompt/provider, permissions,
resource opportunity and optional adoption policy. Context alone does not create
work. Startup/idle are wake opportunities and grant no additional allowance.
The pipeline version must bind provider, prompt, codec and work class. A task and
its `(stream,pipeline_version)` cannot be silently moved between warm and cold.

Schema11's optional `target_uses` uses the same
[prospective formation planning](maintenance-api.md#prospective-target-uses-schema11)
as warm work: `None` inherits the historical target, explicit list/tuple values
bind uses, and explicit empty requests unconstrained planning. Delta filtering
and fixed-context qualification occur before body/provider work. Empty eligible
segments advance only their bounded pipeline metadata and cost no cold attempt
or slot. A later purpose/source/known-parent change rejects stale work with the
original fees/slot intact. This adds no cold lane, allowance or publication grant;
the existing rolling capacity and all actual-read-set publication checks remain.

The model interprets attributed relationships; four existing labels do not prove
same-object identity, current truth or authority to overwrite an original fact.
Absent a qualified selector, proposals remain pending; this is not a requirement
to ask the user to approve every candidate. This slice enables no real policy.

## Global rolling capacity

The authoritative Store has one global86,400,000ms rolling gate across all users,
roles, streams, pipelines and fixed budget windows. Default maximum is1; the Host
may explicitly select2. `max_runs`/`cold_max_runs` accept integer1/2 only, rejecting
bool, zero, other numbers and strings. Independent Stores require Host coordination;
this API does not claim a device-global allowance or enforce semantic routing of
warm work. Warm classes are trusted Host configuration.

The existing `formation_attempts` rows are the sole run/cost ledger:

- A cold reservation consumes one slot atomically with normal reservation checks.
  A still-`reserved` row keeps its slot regardless of age or elapsed midnight.
- `validate_dispatch` checks current source/task/budget/monotonic Host time and
  capacity including that attempt's slot. It records a fresh durable
  `cold_dispatched_at_ms` exactly once before generation. Duplicate cold dispatch
  is refused. The same per-step captured limit reaches reservation and dispatch;
  a stricter explicit Host limit can deny dispatch.
- A terminal attempt counts while
  `COALESCE(cold_dispatched_at_ms,reserved_at_ms) > now_ms - 86_400_000`.
  It expires exactly at anchor+24h. The original reservation timestamp is retained.
  Delayed dispatch therefore moves expiry forward and cannot compress two starts
  into less than the allowed rolling period.
- Failed, truncated, stale, malformed-output and recovered-unknown attempts count.
  Zero actual tokens do not refund a slot. Late finishing or usage settlement
  neither refreshes nor erases the anchor. Normal reopening converts uncertain
  reservations to terminal unknown using the existing recovery contract.
- No work, withdrawal-only/denied inputs, denied execution, busy resources or
  validation failure before reservation consume no slot. A permission/resource
  loss after reservation retains the slot and existing accounting cleanup.

One bounded batch executes at most one generation. There is no multi-generation
reflection loop under a daily slot. Explicit new-key retries still need the
existing task allowance and a fresh rolling slot; they are separately charged
attempts. Resume, exact replay, status, indexing, immediate correction/withdrawal,
forget and cleanup consume no new cold slot and generate nothing.

## Status and waiting

`Maintenance.cold_status(now_ms, *, max_runs=1)` returns frozen content-free
`ColdStatus(used,remaining,max_runs,pending_reservations,earliest_ms)`.
`remaining` is clamped at0 when the Host lowers a limit. `earliest_ms` is `now_ms`
when capacity is available; otherwise it is the necessary terminal expiry time,
including enough expiries after a2→1 reduction. If pending reservations alone
block the limit, it is `None`: an unknown callback has no promised deadline.
Status checks rollback against the durable maintenance clock but never advances
that clock, creates work or reserves a slot.

The executor first resolves no-work, replay and postprocessing, then checks cold
capacity before reading Host originals or preparing a provider request. Reservation
and dispatch recheck capacity in their existing transactions; early status is not
a reservation. Reports use codes such as `cold_quota_exhausted`,
`task_work_class_conflict`, `invalid_cold_max_runs` and `clock_rollback`, without
provider text or exception details. Existing budget/resource/source codes remain.

One active task is allowed per `(stream,work_class)`. A cold task waiting for its
quota cannot block a new warm task on that stream under a distinct warm pipeline.
Warm pipeline arbitration and each pipeline's own processing cursor remain
unchanged. Active cold generation still shares the existing bounded formation
lock and Host resource gates; this is not preemptive frontend scheduling.

## Artifact and privacy boundaries

The first synthetic artifact contrasts reports from two dates: a reported
nighttime temperature change for a blue incubator, a daytime report for a different
orange incubator, and an unattributed quotation whose object remains unresolved.
Provider output and the qualified fake selector are handcrafted engineering
fixtures. Exact endpoints and necessary conditions compile through existing quote
location; they are not measured relation accuracy, input-selection quality,
coverage, answer benefit or latency.

Published dependent notes follow necessary supports and full privacy read sets.
Explicitly accepted notes retain the user's independent-save semantics and
historical locators. Correcting a comparison interpretation retires that note and
its registered outputs, preserving original input facts/independent assertions;
the new head has no inherited binding. Discard withdraws only a dependent view
and its outputs, with no source exclusions. It is not forget. Actual forget
continues full-provenance/privacy cleanup and retired-key protection, regardless
of cold quota. See [comparison API](comparison-api.md) and
[cold design](design/v1-cold-reflection.md).

Real provider/Host delivery integration, semantic qualification and actual answer
benefit, frontend contention and a sustained useful cold product remain separate
acceptance work. No deferred Flash A/B or retained holdout family is consumed.
