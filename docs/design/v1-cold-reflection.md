# C0: one sourced cold comparison batch

Schema10, package0.1.3, local unreleased. This slice supplies a bounded kind of
cross-time review using existing comparison records and a durable rolling gate.
It does not certify model understanding, choose relevant inputs automatically,
establish current truth, mutate original facts or complete the warm/cold MVP.

## One executor and one ledger

ColdReflectionExecutor is a thin fixed comparison-v1/cold specialization of the
existing bounded executor. Codec, class and Host limit are captured per step.
There is one finite batch and at most one generation; explicit retries require
another existing attempt row and a fresh rolling slot. Sources, auxiliary context,
scope, purposes, exact quote compilation, optional qualified publication and
recovery all reuse their owning contracts. No generic codec/policy plug-in,
secondary summary state, semantic classifier, model pass or scheduler is added.

Task `work_class` distinguishes warm/cold execution and accounting categories, defaulting old
tasks to warm. The partial active index is `(stream_id,work_class)`; prepare uses
the same boundary and refuses reclassifying any existing stream/pipeline. This
repairs queue ownership: waiting for a cold quota must not occupy the warm task
slot. Pipeline-specific cursors remain unchanged; no synthetic event or alternate
queue triggers reflection. The Host owns source selection and wake opportunities.
The class tag grants no execution/transfer authority; existing authorization and
scope/purpose gates continue to own those decisions.

## Reservation and dispatch are different clocks

The existing attempts ledger is global within one Store. A cold reserved row
always occupies a slot, even after24h. On a fresh validated dispatch, the separate
nullable `cold_dispatched_at_ms` records its real checkpoint while retaining the
original reservation time and all costs. Terminal expiry uses dispatch, or
reservation when there was no dispatch. Pending unknown duration is not predicted.

Reservation count/check/insert and dispatch checks/checkpoint each run inside
their existing short transactions and Store lock. Dispatch counts its own slot
without another charge; duplicate cold dispatch and stricter-limit overflow fail.
Host clock rollback is refused using the existing monotonic maintenance clock.
Read-only status verifies but does not advance that clock. Callbacks and generation
remain outside write transactions. A failed/stale/zero-usage run counts, and late
result/usage does not move its expiry. New-owner unknown recovery is unchanged.

Default1/optional2/hard2 applies across roles, users, streams, pipelines and fixed
budgets within the authoritative Store. Multiple Stores need Host coordination.
Warm classification remains trusted Host configuration; this library does not
infer whether a purported warm request is semantically cold. Startup and idle do
not create allowance. Source withdrawal, privacy cleanup, corrections, ordinary
reads and index recovery never wait for a reflection slot.

## Derived control state and migration

ColdStatus is computed from task class and attempt rows, not another persisted
run ledger. It gives used/remaining, selected limit, pending count and earliest
derivable eligibility. Enough pending reservations yield no known release time;
lowering2→1 requires enough terminal expiries before claiming capacity.

Schema10 adds exactly task `work_class` and nullable attempt dispatch checkpoint,
and replaces the active index. Versions3-9 alter existing control tables in the
initialization transaction; version3's widened attempt-copy names legacy columns
explicitly and leaves dispatch NULL. Existing old tasks are warm, comparisons and
fingerprints/content/indexes/fees stay intact, and migration failure rolls back
fields, index and version together. Frozen schema7 reconstruction retains its
historical hash; schema8/9 fixtures remove new controls rather than relabeling them.

## What the synthetic artifact proves

Handcrafted reports cover a same-object reported change on two dates,
different-object/daytime coexistence, and an unresolved quotation. Existing
comparison notes preserve exact source versions, conditions and attribution.
Pending→qualified fake publication→source-targeted lookup→interpretation
correction/discard/source withdrawal/true forget exercises the real lifecycle.
Ordinary correction does not declare cited inputs false; true forget retains
complete provenance and privacy. Four labels never suppress old recall or grant
adoption authority. No configured selector means pending, not universal manual
confirmation. Semantic precision/coverage, actual answer benefit and latency
still need separate evidence with real qualified configurations.

The runtime has no scheduling daemon or real provider/production integration.
Resource readiness gives the Host a yield opportunity; actual frontend contention,
sustained useful cold review and complete warm/cold quality are not certified.
See [cold API](../cold-reflection-api.md), [executor](../executor-api.md),
[maintenance](../maintenance-api.md) and [comparison design](v1-local-comparisons.md).
