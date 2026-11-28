# Dependent publication (local unreleased schema 7)

`Candidates.publish_derived` executes a trusted Host's previously approved
adoption decision. It does not decide whether a model, subject attribution,
claim, category or policy is semantically qualified. No production policy is
registered or enabled by this package. All validation in this slice uses
synthetic local data and makes zero external calls.

## Host authorization

```python
from eidema import Candidates

candidates = Candidates(store)
approval = candidates.register_derived_policy(
    access, "synthetic-stream", policy_id="synthetic-policy",
    policy_version="v1", pipeline_version="synthetic-pipeline-v1",
)
assert not approval.enabled
# Only a trusted Host may make this decision, after separate qualification.
approval = candidates.set_derived_policy_enabled(
    access, approval.authorization_id, approval.generation, enabled=True,
)
```

The immutable binding is `(stream_id, policy_id, policy_version,
pipeline_version)`. Re-registering the same binding returns it; changing its
pipeline raises `derived_policy_binding_conflict`. Use a new policy version or
ID for a new configuration. Other configurations remain independent.
`derived_authorization(access, authorization_id)` reads the content-free
`DerivedAuthorization` DTO. Its fields are authorization ID, stream, policy ID
and version, pipeline version, generation and enabled state. All accesses check
the original stream's immutable user/role/project scope.

Registration starts disabled at generation 1. Enable/disable checks
`expected_generation`; an actual state change increments the persistent
generation. Repeating the current state with the current generation is
idempotent. A stale generation fails. Disabling atomically removes the bodies,
conditions and search representations of that authorization's dependent items,
then propagates through their registered outputs. Re-enabling grants a new
generation and never restores erased content.

Adoption approval does not grant formation permission. Revocation leaves valid
pending proposals, formation reservations, explicit review and independent
policies intact. A queued publication must retain its original generation and
fail after revocation. A new Host decision may explicitly use the new generation
with a still-pending, fully current candidate. Published or invalidated terminal
candidates cannot be republished, even with a new operation key.

## Source and adopted purposes

`SourceChange.derived_use_mask=0` is appended after `lookup_allowed`. The fixed
bits are **1 = lookup**, **2 = ordinary**, **3 = both**; zero grants no derived
use. Unknown bits, negative values and bools are rejected. Existing sources
migrate with zero. This capability is independent of `formation_allowed` and
raw `lookup_allowed`. It participates in state versions and exact feed replay.

Publication requests a nonempty list/tuple of `"lookup"` and/or `"ordinary"`;
the default is `("lookup",)`. Every actual formation input must currently grant
every requested use. The Host cannot drop a disallowed input and publish an old
analysis result. The adopted mask is stored on the authoritative memory row.

For every actual input that is a known registered Host output, publication also
rechecks its current parent memory references for every requested purpose. The
child scope must be contained in every known parent's scope: shared permits
same-user children; character permits the same character and its projects;
project permits only the same character/project. A broader mask or shared scope
on the output's source stream cannot wash away its known parents' restrictions.
This check is content-free, includes inputs that were read but not cited, and
does not require ordinary sources to have output registrations. User-controlled
independent explicit saves keep their existing scope contract.

Raw lookup-only changes leave legal published dependent items intact. Removing
an adopted purpose invalidates the entire dependent item, even if it also had
another purpose; this version does not split one body into purpose variants.
Removing an unused purpose leaves it intact. Directly read pending proposals
remain available for explicit review after a derived-only permission change,
but their old source-state snapshot cannot be automatically published. Source,
formation or policy withdrawal retains its full read-set privacy cleanup.

## Atomic publication and replay

```python
receipt = candidates.publish_derived(
    access, candidate_id, expected_version,
    authorization_id=approval.authorization_id,
    expected_generation=approval.generation,
    operation_id="host-decision-id", item_id="one",
    memory_kind="fact", now_ms=host_now_ms,
    uses=("lookup",),
)
```

The Host explicitly supplies the M1 kind (`fact`, `preference`, `instruction` or
`event`). Neither a candidate's `hypothesis`/`proposal` label nor choosing
`memory_kind="fact"` bypasses authorization. Current pending state, candidate
version and scope are rechecked. Bodies, conditions and evidence come from the
database, never from a caller DTO.

The approval stream and pipeline must match the candidate's original task. The
complete `formation_inputs` read set is rechecked for stream, state version,
content revision, source policy, record time, current upsert, formation and
derived-use permission, exclusions and retirements. The completed task cursor
is not checked against its old `cursor_before`.

One transaction inserts one `memories` row with `retention="dependent"`, its
existing `origins.candidate_id`, one unified operation receipt and the usual M1
FTS/index work. It creates no user `receipts` row and copies no source quotes or
evidence graph. The candidate becomes `published`, distinct from `accepted` and
`rejected`; its body, condition, review cache and submission body fingerprint
are removed. Budget and completed formation cursor are not charged or advanced
again. Any write failure rolls the publication back.

The operation uses M1's existing key namespace. Its fingerprint contains only
candidate/version, approval ID/generation, explicit kind and purpose mask.
Changing these parameters conflicts; order and duplicate purpose labels carry
no semantics. Exact replay returns the original `published` receipt without
creating content. A receipt is historical evidence, not current availability:
use management detail and purpose-aware revalidation. After forget, replay is
`retired`, and still checks the original candidate's scope before disclosing IDs.

## Availability, correction and directed outputs

`Memory.retention` distinguishes independent `explicit` saves from `dependent`
items. `Memory.invalid_reason` is separate from the assertion lifecycle
`active`/`superseded`/`retracted`. Source or authorization loss clears dependent
body/condition, FTS and vectors and increments its version. Metadata-only
tombstones remain readable through detail/history; normal list, recall and index
work omit them. Their text is `None`. Old explicit DTO defaults remain valid.

Ordinary revision/record-time changes follow each candidate's necessary
support/transition coordinates. Privacy changes follow its complete analysis
read set. A dependent item's other necessary inputs do not become retired just
because its conclusion is unavailable. Independent explicit saves survive.

`register_recall_use` records content-free, versioned memory-to-Host-output
edges. Invalidating a dependent item removes its registered output projections,
blocks old references and in-flight formation, and follows output-to-candidate
edges. At every depth ordinary changes follow evidence and privacy changes
follow full read sets. Privacy traverses already unavailable nodes too. The
queue visits each reachable memory identity once, including diamonds/cycles;
it never turns co-used independent memories into deletion targets. Host-facing
`source_retirements` exposes exact output revision metadata, not output content
and not a claim that already displayed or spoken output was recalled.

The [unified output-read API](evidence-api.md) also records actual complete raw
records and direct history-output reads. These use the same ancestor checks and
directed lifecycle walker. Raw-bearing history is lookup-only in this version;
ordinary derived permission does not grant original-text delivery. Raw lookup
revocation invalidates its real raw-reading outputs while preserving independent
derived Memory and its Memory-only outputs. Mutation previews and source policy
include new known output descendants. Legacy Memory-only resolution explicitly
rejects a raw-bearing dependency instead of dropping it.

A user `correct` supplies a complete new independent explicit save. Correcting
a dependent conclusion retires its registered outputs, not its raw inputs: a
friend's story can remain valid after correcting a misattributed inference.
The new explicit successor survives later source/approval withdrawal. Existing
explicit correction behavior remains unchanged. Known old candidates,
operations and output versions cannot restore erased content; new semantically
equivalent errors require future relation/adoption policy work.

`ForgetPreview.memories` shows the complete linked family closure. `targets`
contains the direct target's family head and all linked explicit family heads;
`dependent_targets` lists the automatic cascade separately. One confirmation
covers the required explicit assets rather than creating a manual queue for
every automatic item. `prepare_mutation.memory_ids` includes both groups.
Forget deletes the full closure and keeps existing source exclusions and
hidden-scope failure behavior, including for unavailable dependent tombstones.
Only directly targeted families and explicit assets contribute their origins
to closure expansion and exclusions. An automatic dependent cascade contributes
its registered outputs forward; it does not drag its other valid inputs and
their independent explicit saves backwards into deletion. Directly forgetting
that dependent item still previews its necessary origins and related explicit
assets. The same directional seed set supplies `source_exclusions` and Host
mutation preparation.

## Purpose-aware delivery

`MemoryStore.recall`, `revalidate`, `register_recall_use`,
`recall_use_dependencies` and `status` accept `purpose="ordinary"` (default) or
`"lookup"`. Explicit items keep their prior behavior. Dependent items must be
active, available, in scope and authorized for that purpose. Filtering precedes
FTS candidate limits, vector top-k and final payload budgets, and is repeated
before delivery/registration. DTO bodies are never trusted. A forged
`RecallReference` or lookup result cannot bypass an ordinary-purpose check.
Dependency resolution remains content-free and does not read memory bodies.

Management `list_memories`/`detail`/history are not model-input authorization.
The Host must revalidate for the actual purpose before sending text to a model,
then register and revalidate output dependencies before delivery. Host identity,
recipient, external transfer and execution authority remain Host responsibilities.
This API changes no production chat switches, score thresholds, fusion or windows.

## Migration and limits

Schema7 transactionally migrates real schemas1..6. Every previous memory becomes
explicit; old source derived-use masks become zero. The real schema6 fixture is
byte-pinned, and migration retains existing evidence, UUIDs, FTS/vectors,
operations, receipts, cursors and budgets. Memory and candidate CHECK changes
use initialization-only FK/legacy-rename settings, check integrity before
commit and restore enforcement on failure. DDL/copy failures roll back together.

Cleanup uses the existing secure-delete and observable TRUNCATE checkpoint
mechanism. Busy readers leave durable `cleanup_pending` for retry/restart.
Managed SQLite/WAL erasure does not cover Host archives, backups, model requests
or previously returned objects. No model client, classifier, fallback, automatic
executor, background loop, package/dependency update or production integration
is included. Passing these mechanical contracts does not qualify a model or
complete the warm/cold MVP.
