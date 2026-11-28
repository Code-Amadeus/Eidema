# Dependent memory lifecycle: engineering slice

2026-11-12. Baseline Eidema `294c707375572c0fa9db4e41e4f7fdbed1002b2e`, schema6,
329 existing tests. Implements the first engineering step of
[automatic adoption](v1-automatic-adoption.md); see [derived API](../derived-api.md)
for the public contract. This slice does not certify semantic adoption quality
or finish the warm/cold MVP.

## Ownership and authoritative facts

Candidates owns dependent publication and source-driven cleanup because it
already owns pending authority, actual formation read sets and necessary item
evidence. Store continues to own M1 identities, scope, transactions, indexing,
correction/forget and output-use version relations. No new lifecycle module,
model pass, policy DSL, content store or idempotency ledger is added.

Schema7 adds an immutable Host policy/pipeline binding with persistent enable
generation, independent source derived-use capability, and memory retention,
availability, adopted purpose and approval association. Existing memory rows
migrate to independent explicit retention; source derived-use defaults to zero.
Publication reads the database candidate and its complete fixed analysis input
snapshot. It writes one dependent memory with the existing candidate origin and
unified operation key, while removing the pending body. It creates no independent
user receipt and copies neither canonical source text nor quotes/evidence.

Source and policy changes share the body/cache purge transaction. Invalidation
clears content without relabeling the assertion `retracted`. Active/history
tombstones preserve IDs, scope, provenance and metadata-only operation receipts.
Ordinary consumers and indexing exclude unavailable content.

## Two relations retain their meaning at every depth

Ordinary changes retire only necessary evidence at the affected revision/span;
privacy changes clear analyses whose actual full read set touched the source.
Derived-only permission revocation selects published items by their adopted
purpose; it leaves direct pending explicit-review material intact. Adoption
policy revocation likewise does not masquerade as formation revocation.

Directed propagation reuses `recall_uses`: dependent memory -> registered Host
output revision -> candidate evidence/read set -> dependent successor. A queue
and visited identities bound traversal of reachable nodes and terminate cycles
and diamonds. Normal propagation remains evidence-specific; privacy propagation
remains read-set-wide, including through a previously unavailable node. Source
reverse indexes drive selection. Co-used independent memories and other valid
necessary inputs never become retired merely through an invalid conclusion.
Invalidated output projections are removed in the same transaction; old lookup,
vector and recall references cannot deliver or write back content. New genuine
source revisions can form again unless an existing forget exclusion applies.

Dependent correction saves a new user-supplied explicit successor and retires
the old conclusion's registered outputs; it does not claim its raw inputs were
false. All-explicit correction behavior is unchanged. Forget still follows the
complete linked closure, but asks for confirmation only of the direct target and
explicit assets. Automatic dependent cascade is separately previewed. Scope
checks remain fail-closed over the full closure.
Direct targets and explicit assets expand forget through origins and outputs;
automatic dependent cascades expand only through outputs. The same seeds form
source exclusions, preventing a joint automatic item from dragging an unrelated
valid input or its independent explicit save backwards into deletion.

## Purpose and authority

Source derived uses and memory adopted uses are fixed lookup/ordinary bits,
separate from formation and raw lookup. Every actual input must authorize the
requested use. The Host supplies an already approved policy ID/version/pipeline;
the database verifies stream, generation, scope and current source snapshots.
Kind labels, narration and DTO text do not confer authority.

Known registered output inputs retain the current purposes and scope of every
versioned parent memory. Automatic publication checks these metadata edges over
the full actual read set, including uncited inputs. A Host source flag or shared
stream label cannot authorize a wider child scope or purpose. Ordinary sources
need no such registration, and independent explicit saves retain their contract.

M1 purpose filters apply before lexical/vector candidate limits and again before
delivery and output dependency registration. Management views do not grant model
input permission. The Host still owns authentication, semantic qualification,
recipient/transfer permission and execution authority. There are no external
requests or enabled real automatic-adoption policies in this slice.

## Validation and remaining work

Synthetic tests cover the publication lifecycle, three independent source
permissions, immutable approvals/generations, replay and scope denial, normal
versus privacy propagation and its upgrade case, correction and forget,
in-flight tasks/vectors/query delivery, pre-top-k purpose filters, rollback,
busy checkpoint recovery and managed content/term/vector/fingerprint erasure.
Historical schema1..6 migration fixtures retain authority, UUIDs, FTS/vectors,
budgets and operations; the captured schema6 bytes are SHA256-pinned. DDL and
copy failures preserve the old database and FK enforcement is restored.

The delivery record contains the exact full-suite result and independent parent
review is required before installation. Development and synthetic databases stay
in the task-local staged directory; no production memory store is opened. No
package, pip, commit, push or model invocation is part of worker delivery.

Remaining MVP work includes a controlled executor, actual formation/adoption
quality experiments, new held-out families and relation/decision/local-view
evaluation, and cold reflection products. Synthetic vectors prove mechanical
contracts, not Jina/Flash quality. The paused Flash A/B and eight retained
confirmation families remain unchanged. A new candidate can still repeat a
semantically corrected mistake; generalized correction relations and semantic
deduplication are outside this engineering slice.
