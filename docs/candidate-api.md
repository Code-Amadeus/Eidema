# Candidate commit, review and dependent publication (local unreleased schema 9)

`Candidates(store)` stores unreviewed proposals separately from explicit M1
memories. It shares the existing owner, connection, RLock, transactions, source
read sets, attempt accounting and managed cleanup. Package version remains
0.1.3. The trusted Host can explicitly accept or reject one displayed proposal.
The separate `publish_derived` endpoint executes a trusted Host's approved policy
decision; see [derived-api.md](derived-api.md). The bounded
[executor](executor-api.md) is available with synthetic adapters; semantic
adoption qualification, merging, M1 replacement, model clients and production
integration remain deferred. The old Host bootstrap still supports only schemas
1/2 and must not be connected to schema 9.
Explicit pending review projections live in the separate
[Retrieval facade](retrieval-api.md); they never enter ordinary M1 recall.

The [automatic-adoption specification](design/v1-automatic-adoption.md) describes
the broader dependent-memory contract. Schema7 supplies its first mechanical
publication/lifecycle slice, without implementing semantic adoption policy.
For delivered foundations versus remaining runtime work, see the
[warm/cold MVP status](progress/2026-11-12-warm-cold-mvp.md).

Schema8 task read sets may include explicitly pinned cross-stream context.
Candidates inherit the task output scope, which every source and known output
parent must contain before source reading or pending commit. The full set remains
authoritative for commit, publication and privacy invalidation; evidence may use
either role as necessary support/transition. Context never advances source cursors.
Ordinary changes still retire only necessary evidence after publication. Explicit
review of an independent pending item checks historical parent scope for unused
inputs without requiring their ordinary version to remain current; privacy and
necessary-evidence checks remain strict. See [formation context](design/v1-formation-context.md).

Pending-body reads (`detail`, `list`, `pending_index`, retrieval projections)
apply this same qualification, including to historical candidates created before
the scope guard existed. Unavailable pending bodies are not delivered; invalidated
or other cleared states remain observable as metadata for recovery. List limits
apply after qualification, so an unreachable earlier item cannot hide a later
legal item. This does not grant semantic qualification or change explicit saves.

## Source-targeted comparison proposals

Schema9 adds optional `CandidateDraft.comparison`, defaulting to `None` for every
existing caller. `ComparisonDraft(kind, left: EvidenceQuote, right: EvidenceQuote)`
supports `reported_change`, `reported_correction`, `coexisting`, or `unresolved`.
The draft's explicit ordinary `kind` is preserved; the separate comparison codec
uses `proposal` as an organization category, not a truth/adoption decision.

Both endpoints compile through the same exact Unicode quote locator into jointly
necessary support, together with any extra supports for antecedents/conditions.
They need not be repeated in `supports`. Same-source distinct fragments are
valid; the exact same fragment on both sides fails. Existing total evidence,
quote/body/canonical-text bounds still apply, counting supplied endpoints and
extras before deduplication. Comparison supports canonicalize by coordinates;
ordinary candidate compilation/fingerprint semantics remain unchanged.

The only new persisted relation is
`candidate_comparisons(candidate_id, comparison_kind, left_ordinal, right_ordinal)`.
Each endpoint uses a composite foreign key into that candidate's existing
evidence graph. There is no copied quote, body, coordinate set or relation state.
Fingerprints bind the directed coordinates and comparison kind, so support
reordering replays while swapping endpoints or kind conflicts on a live submission.
Retired submission fingerprints retain their existing no-resurrection behavior.

`Candidate.comparison` returns compiled `Comparison(kind,left:SourceSpan,
right:SourceSpan)` only while a pending body is deliverable. Accepted/published
and cleared candidates retain recovery/adoption metadata, not another comparison
delivery path. Adopted comparison content comes from current Memory through
[Comparisons](comparison-api.md), including the true explicit/dependent retention.
No comparison label invokes `MemoryStore.correct`, merges entities, suppresses
old sources or changes retrieval ranking. Semantic policy qualification is still
required before automatic publication.

When the user explicitly corrects an adopted comparison's interpretation, its
input quotes remain provenance rather than owned assertions to retire. The
derived retirement-source view excludes those inputs while retaining registered
output retirement. Ordinary candidate facts preserve the existing correction
contract; forget continues to use every necessary evidence/read-set relationship.

## Complete nonempty submission

```python
from eidema import Candidates, CandidateDraft, EvidenceQuote

proposals = Candidates(store)
result = proposals.commit(
    access, fresh_reservation.attempt.attempt_id,
    [CandidateDraft(
        item_key="one", text="An unreviewed proposal", kind="hypothesis",
        supports=(EvidenceQuote(fixed_source, "an exact unique quote"),),
        condition="Only in the stated context",
    )],
    canonical_texts={fixed_source: host_canonical_text},
    now_ms=host_commit_time_ms,
    actual=final_complete_usage_or_none,
)
```

The Host authenticates scope, binds source IDs to the task's fixed whole-record
`SourceSpan`s and supplies canonical text for the exact revisions. Models cannot
set scope, status, permission, timestamps, adoption or replacement targets. Kind
is one organization label: `fact`, `preference`, `instruction`, `event`,
`proposal`, `hypothesis`. None of these labels grants authority.

Only a complete **nonempty** batch is accepted. Each draft has a stable unique
`item_key`, nonblank text, an optional M1-style condition, at least one support
quote and optional transition quotes. All supports belong to one jointly
necessary group numbered 0. Transition is separately labeled evidence of a
change, not a command to change an explicit memory. No OR support groups or
semantic-equivalence merging are implemented.

Input collections are frozen. Quote compilation uses `locate_source_quote`
outside the owner lock/write transaction. Canonical text, raw quotes and quote
hashes are neither stored nor included in errors. Stored evidence contains only
role, group and exact source/codepoint coordinates. Unique location validates
coordinates, not semantic support, speaker attribution or inference quality.
The same quote may serve support and transition, and nested quotes are allowed;
these do not become independent proofs. Multiple/overlapping occurrences of the
same quoted string in a canonical record remain ambiguous and are rejected.

Bounds are fixed: 1..64 candidates, at most 256 evidence quotes in the batch,
131072 total text/condition codepoints, 131072 total quote codepoints and
1000000 canonical-text codepoints. Per-candidate text uses the store's existing
`max_text_chars`; condition is at most 4096 codepoints. Evidence must reference
the task's actual fixed input set; canonical mappings may contain only that set.
Every cited source needs canonical text. Missing/ambiguous quotes, unseen or
partial source identities, empty support, duplicate item keys and oversized
input reject the entire batch without partial items or cursor progress.

## Commit and accounting boundary

After compilation, the transaction rechecks the current reserved attempt, task,
cursor and **every original read-set member**, even one not cited by a proposal.
It reuses Maintenance's current source/policy/M1 checks. Unrelated new sources
do not invalidate a result. Any changed original input prevents old analysis
from committing. Unknown after restart, unsuccessful, stale and earlier attempts
cannot write bodies or advance a cursor.

One transaction writes the submission, all candidate bodies/conditions, per-item
evidence, versioned `index_state='pending'`, the distinct attempt outcome
`candidates`, completed task and processing cursor. This is not `no_candidates`.
Empty completion remains `Maintenance.complete_no_candidates`; truncated/failed
results use `finish_attempt`. The empty completion interface cannot report a
nonempty result as successful; nonempty commit conflicts with an already empty
completion. Index enumeration is durable bookkeeping, not a running indexer.

The receipt contains only status, versioned candidate references and existing
attempt/budget accounting. It never echoes proposed bodies. States are
`committed`, `retired` and `stale`; malformed/conflicting submissions raise
content-free validation/conflict codes. `replayed` identifies an existing result.

Final complete `Usage` is settled using the existing accounting API **before**
output validation. Therefore malformed, conflicting or stale output can still
record a real charge. `actual=None` conservatively retains the full reservation;
known zero remains distinct. Database failure during the body transaction leaves
at least the persisted reservation (and any independently settled final usage).
The Host can use `settle_usage` for later accounting. Structural rejection does
not authorize another model call: explicitly finish the attempt, or perform only
controlled parsing of the same existing result. A new external attempt always
requires a fresh reservation and its separate Host permission.

Replays compare a fingerprint of compiled candidate fields and coordinates,
independent of item/edge order. Canonical text and raw quotes are excluded.
Different content for a completed attempt conflicts. Once any corresponding
body is purged, that batch fingerprint is cleared; only content-free IDs remain.
Subsequent replay returns a retired receipt before inspecting old body inputs
and cannot recreate content, even with different text or missing canonical text.
Unchanged already-done replay never advances the cursor again.

## Separate scoped reads

`list(access, limit=100)` returns pending candidates only, `detail(access, id)`
returns a pending item or its invalidated/accepted/rejected tombstone, and
`pending_index(access, limit=100)` returns only `CandidateReference(id, version)`
for candidates not yet materialized in the explicit review projection.
Limits are 1..1000. Scope is inherited through the task's immutable stream binding
and checked using the existing M1 scope predicate. Candidate `review_state` is
`pending`, `accepted` or `rejected`; source invalidation is a distinct `state`.

`Retrieval.materialize_candidates` reads authoritative current body/condition and
sets candidate `index_state='ready'` once the projection exists. This removes it
from `pending_index`; it does not change pending review/adoption state. The
projection has a separate pending/ready/failed vector state. Missing or unloaded
models leave FTS and candidate materialization usable. Invalidation deletes the
projection, FTS and vector BLOBs in the same transaction as candidate body purge.

Ordinary M1 `list_memories`, recall and revalidation do not expose candidates.
Pending candidates never enter M1 search_documents, FTS or embeddings. Invalidated
tombstones have no text/condition, an incremented row version and inactive index
state. Retained source coordinates are metadata, not copied quotes. Previously
returned in-memory objects and Host copies are outside SQLite cleanup; consumers
must re-read versions before using a pending-index reference.

## Host-confirmed single-item review

This explicit save is a bounded exit for a confirmed user choice. It does not
require every future automatically formed memory to receive manual review.
Future authorized automatic adoption must retain derived dependency invalidation;
it must not call this independent explicit-receipt path to bypass withdrawal.

```python
saved = candidates.accept(
    access, displayed.candidate_id, displayed.row_version,
    operation_id="user-review", item_id="one",
    memory_kind="preference", now_ms=host_time_ms,
)
# Or, for a different still-pending item:
rejected = candidates.reject(
    access, other.candidate_id, other.row_version,
    operation_id="user-review", item_id="two", now_ms=host_time_ms,
)
```

The Host authenticates access and confirms the user's choice after displaying
the current text, condition, candidate category and evidence. `memory_kind` is
required and must be `fact`, `preference`, `instruction` or `event`; no
hypothesis-to-fact mapping exists. Acceptance is a user save, not truth
certification, speaker attribution or execution authority. The library rereads
the authoritative candidate and inherits its stream's scope, text and condition
without accepting caller replacements, rewriting pronouns or expanding sharing.

Only a pending candidate at exactly `expected_version` can be reviewed. Accept
rechecks the complete formation read-set's privacy eligibility and the item's
necessary support/transition coordinates in its transaction. Completed task
cursors and ordinary unrelated source changes do not make an item stale. Source
withdrawal, policy/exclusion invalidation or a changed necessary source before
acceptance blocks the save. A source change committed after acceptance leaves
the independently confirmed M1 memory intact. Pending siblings retain the
existing full read-set privacy invalidation rules.

The transaction writes one normal M1 memory, receipt and search projection with
index pending, its origin reference to the existing candidate evidence graph,
and one existing operation row. No second adopted-body copy or evidence table
exists. Accept/reject sets the distinct `accepted`/`rejected` state, increments
the candidate version, clears candidate text/condition and the batch's
content-derived submission fingerprint, and deletes review FTS/vector caches.
Reject creates no memory, exclusion or policy against later new formation.
Either terminal candidate can never be accepted again under a new operation key.

Both APIs return the existing serializable, content-free `OperationResult`:
`accepted` with the new memory ID/version/index state, or `rejected` with no
memory. `replayed` identifies the original operation. `detail` adds
`reviewed_at_ms` and `memory_id`, retaining the original category and all
support/transition coordinates without a second body. From M1 list/detail,
`Memory.source_candidate_id` discovers this provenance; `Memory.source` is
`None`, rather than falsely selecting one joint support. A source-less corrected
successor has no candidate origin; its historical predecessor retains the link.
`accepted` and the review's `memory_id` describe historical review, not current
M1 activity or existence. Read `MemoryStore.detail` and revalidate the current
version before using content; forget preserves this content-free association.

The operation key shares M1's namespace, so changing the candidate, version,
selected memory kind or decision, or colliding with remember/correct/forget,
raises `operation_key_reused`. Exact replay returns the original receipt without
new rows, budget or cursor movement, including after correction and restart.
After family forget the old accept receipt returns `retired`; its candidate ID
cannot restore content. Review operation fingerprints contain only decision,
candidate ID, version and selected M1 kind, and survive erasure to distinguish
changed parameters. They contain no text/condition/quote. Formation batch and
M1 content-derived fingerprints are cleared. Even retired operation_status and
replay check the candidate's stream scope before revealing the associated ID.

Correct, prepare_mutation, source_retirements, lookup eligibility and forget
all use the same expanded origin relation, including every support and
transition, but not unrelated formation inputs. Forget still previews all
overlapping explicit families and saved output derivatives, requires exact
confirmation, and fails closed for hidden-scope dependencies. It erases M1
content and known caches and excludes true origins/known outputs. Co-used
independent memories are not deletion targets merely for sharing one output.

## Two dependencies after commit

Before commit the **full analysis read set** must be valid. After commit ordinary
semantic invalidation and privacy cleanup deliberately use different relations.

1. A normal source revision or record-time correction invalidates only proposals
   whose own support/transition references the old record revision. SourceChange
   is whole-record, so every old fragment in that record loses its coordinate
   guarantee; no string diff guesses unchanged fragments. M1 correction instead
   uses its actual retired identity/revision/half-open spans, preserving a
   proposal supported only by another nonoverlapping span or source. A missing
   member of a joint support set invalidates the entire proposal. Retirement
   does not become a permanent cross-revision exclusion.
2. Withdrawal, formation eligibility/policy change, Host exclusion and M1 forget
   purge all pending outputs whose **full task read set** touched that source.
   A pending model proposal cannot reliably claim it ignored forgotten material.
   This includes batches with already-invalidated items and intermediate
   withdraw/upsert or revoke/reauthorize events in one append batch. An unrelated
   batch that never read the source remains intact. Independent original sources
   and M1 memories remain intact unless explicitly targeted by their own M1
   operation. Other supports are not added as exclusions merely because a
   shared pending output is purged.

Every invalidation clears body, condition and the corresponding submission
fingerprint, disables index work and records a reason in the source/M1 mutation's
own transaction. Completed task cursors do not roll back, old outputs do not
revive, and no automatic re-formation occurs. Source reverse indexes drive
targeted invalidation; reads do not sweep history to repair missed hooks.

## Host-confirmed source exclusion

`exclude_sources(access, stream_id, sources)` accepts 1..1000 confirmed SourceSpans
in one registered, authorized stream. Each identity/revision must have appeared
in its committed feed. Whole or half-open spans use the existing validation and
`exclusions` table. Exact replay is idempotent; a bad member rolls back the entire
batch. No new exclusion-policy table or alternative permission truth exists.
This API has no canonical text: it checks observed identity/revision, authority
and span shape, not whether `end_cp` is within the real text. The Host must supply
coordinates confirmed against its canonical projection, for example through
`locate_source_quote` or previously validated evidence.

An exclusion blocks whole-record formation through existing `_check_origin`
semantics, conservatively across revisions without a Host position mapping.
It purges the exposed pending outputs, updates change_seq/cleanup_pending and
attempts managed cleanup. The bool return reports cleanup completion; busy state
remains observable in `MemoryStore.status` and explicit `cleanup()`.

This low-level API neither infers user intent nor deletes independently saved M1
memories or Host archives. To forget an explicit memory, the Host still uses M1
preview/forget; the same transaction invokes candidate cleanup with the existing
preview's source exclusions. M1 correct captures old origin/output-use retirement
coordinates inside its own transaction and invokes precise evidence invalidation.

## Storage, migration and cleanup

Schema 4 adds `candidate_submissions`, `candidates`, `candidate_evidence` and
source reverse indexes. It transactionally rebuilds schema3's attempt table to
allow `candidates`, preserving old outcomes and all reserved/actual accounting;
`no_candidates` is never used for positive output. Existing schema1/2/3 authority
and M1 behavior are preserved. No package version or dependency changes occur.
Schema5 additionally rebuilds the real schema4 candidate CHECK and its evidence
relationship transactionally to allow `ready` materialization state, preserving
all old rows, fingerprints, versions, tasks and accounting. It adds independent
lookup permission (old rows default off) and separate deletable retrieval caches.
Schema6 migrates real schemas1..5 in one transaction. It widens candidate
terminal states, extends the existing operations with content-free review
association/time and origins with a mutually exclusive candidate reference,
and exposes one `memory_sources` view. The schema5 candidate authority table is
replaced under controlled initialization-only FK/legacy-rename settings;
existing evidence, retrieval UUIDs, FTS and vector rows remain in place. FK
integrity is checked before migration commit, enforcement restored in `finally`,
and DDL/copy faults roll back the old schema and data together.

Purge first makes rows logically unreadable in the owning transaction, using
secure_delete and the store's controlled TRUNCATE checkpoint afterward. Busy
readers leave durable cleanup_pending; a new owner retries cleanup. This covers
managed SQLite/WAL bytes, not Host backups, previously returned objects or whole
storage-media erasure. No credentials, model/network requests, second database,
task DSL, background loop or transaction callbacks are introduced.


## Schema7 dependent publication

The separate `publish_derived` API executes an already approved Host policy
decision without calling `accept`, creating a user receipt or certifying a
candidate kind. It checks immutable stream/pipeline approval and generation,
the entire current formation input snapshot, source derived-use capabilities,
and known output-parent purpose/scope restrictions. One authoritative M1 body
is published; candidate state becomes `published` and its pending body/cache
and submission fingerprint are cleared. `review_state` still describes user
review only; use `state` for publication lifecycle. Unified operation replay is
metadata-only, scope-checked and cannot restore a tombstone.

Ordinary source changes follow published candidates' necessary evidence;
privacy follows full read sets. Source derived-only permission revocation
selects published dependent items by their adopted masks and preserves direct
pending explicit review material. Policy adoption revocation leaves formation
reservations/pending review and independent policies intact. Old automatic
publication must fail full snapshot/generation checks; a new Host decision may
use current approval with a still-legal pending candidate. Terminal published or
invalidated candidates cannot publish again.

Dependent cleanup reaches registered Host outputs and downstream candidates,
preserves normal/privacy meaning across edges, and traverses old tombstones on
later privacy withdrawal. It never retires other valid inputs or co-used
explicit memories. User correction produces an independent explicit successor;
forget previews automatic dependent cascade separately from explicit assets
requiring confirmation. The full scope, migration and purpose contract is in
[derived-api.md](derived-api.md), with rationale in
[dependent lifecycle](design/v1-dependent-memory-lifecycle.md).


## Executor recovery references

`Candidates.result(access, attempt_id)` reads a committed submission's current
versioned candidate references, attempt and budget, including terminal items.
It requires the existing submission ledger and checks task stream scope; empty
attempts use Maintenance's no-candidates outcome instead. It reads no bodies
and does not change review/adoption state. The bounded
[executor](executor-api.md) uses this authority after restart, with stable
adoption operation keys and exact Host-supplied approval generations. A selector
failure keeps pending material; it never regenerates or rejects all leftovers.
