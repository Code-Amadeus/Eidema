# Source-targeted comparison notes (schema12, local unreleased)

Schema12's [evidence delivery API](evidence-api.md) expands declared sources and
tracks actual output reads without changing comparison generation or schema.

Comparisons are statements about two current authorized source fragments. They
do not establish a shared entity, global current value, completed correction or
truth classification. A tag never overwrites/suppresses old memories or selects
a mandatory retrieval route. Host-confirmed `MemoryStore.correct` already owns
its explicit replacement/history chain.

All examples below are synthetic. Package version remains0.1.3; no production
model policy/provider/scheduler is enabled. Semantic quality still requires a
separate qualification scope.

Schema10's [ColdReflectionExecutor](cold-reflection-api.md) uses this same fixed
comparison-v1 representation and lifecycle for one bounded cross-time batch. The
ordinary ComparisonExecutor remains warm. The new work class and rolling gate
add no relation kinds, second summary store, inference authority or fact mutation.

Both comparison executors share `step(..., target_uses=None)` from the
[formation executor](executor-api.md). Opted-in target uses filter delta inputs
and jointly constrain fixed context before original body access. Omission
inherits the stream/pipeline's historical target; explicit empty means
unconstrained and cannot silently broaden a binding. This does not change quote
compilation, publication's complete-read-set checks, comparison reads/discard,
explicit acceptance or true-forget privacy. Selected inputs may omit an
antecedent/private correction; the Host does not infer a comparison from them.

## Draft and strict output

```python
from eidema import CandidateDraft, ComparisonDraft, EvidenceQuote

draft = CandidateDraft(
    "comparison-1", "Synthetic attributed comparison with its full conditions.",
    "proposal", (EvidenceQuote(condition_source, "exact condition"),),
    comparison=ComparisonDraft(
        "reported_correction",
        EvidenceQuote(left_source, "exact left assertion"),
        EvidenceQuote(right_source, "exact right assertion"),
    ),
)
```

The endpoints compile as jointly necessary support with the optional extras;
the caller need not duplicate them in `supports`. Same-record distinct fragments
are allowed; identical located fragments fail. These are SourceSpan revisions
and Unicode-codepoint ranges, not claims that the model read a Memory version.
Retired/edited source bodies cannot be fetched by inventing an old endpoint.
Ordinary `CandidateDraft` behavior and explicit category remain unchanged.

`parse_comparison_v1(content, source_aliases)` accepts only this JSON shape:

```json
{"complete":true,"items":[{"statement":"Synthetic complete comparison report.","comparison_kind":"unresolved","left":{"source_id":"s1","quote":"left assertion"},"right":{"source_id":"s0","quote":"right assertion"},"support":[{"source_id":"s1","quote":"necessary condition"}]}]}
```

`support` may be absent or `[]`; if present it must be a list. The four labels are
`reported_change`, `reported_correction`, `coexisting`, and `unresolved`. Labels
are data; left/right are bound endpoints and do not infer direction from time or
position. The statement and evidence must carry the actual claimed direction.
The codec uses candidate category `proposal`, without certifying the comparison.
Duplicate JSON keys, NaN/Infinity, unknown fields/aliases, model IDs/coordinates,
partial/incomplete batches and truncation fail as a whole. Complete empty batches
advance under the existing no-candidates contract. Fees remain independently
accounted. The ordinary formation-v2 codec still rejects comparison extensions.

`ComparisonExecutor` inherits the [bounded executor](executor-api.md). Its fixed
codec reuses source/context selection, immutable counted requests, at-most-once
generation, commit and resume. Use a Host pipeline version bound to this output
contract and prompt. There is no format fallback or independent review call.
No selector means pending; a future qualified authorized strategy can publish
eligible reports automatically while keeping unknown/conflicting items pending.

## Read adopted notes

```python
from eidema import Comparisons, RecallReference

comparisons = Comparisons(store)  # no I/O in construction
view = comparisons.detail(access, RecallReference(memory_id, version), purpose="lookup")
matches = comparisons.find(access, [target_source_span], purpose="lookup", limit=20, max_chars=32768)
```

`ComparisonView(memory, comparison)` contains the existing authoritative Memory
DTO and `Comparison(kind,left,right)`. `detail` requires the current row version,
scope, requested purpose, active state and available body. It does not recheck an
entire old publication snapshot: an unrelated ordinary context edit must not hide
an independently supported published note. Pending content remains in Candidates.
After acceptance/publication/erasure CandidateDTO carries recovery/adoption
metadata only; it cannot redeliver an erased relation from residual ordinals.

`find` accepts0..1000 SourceSpan targets, matching exact namespace/key/revision
and half-open overlap of either endpoint. Extra supports are necessary evidence,
not automatically additional comparison targets. Duplicate matches count once.
Scope/purpose/availability filtering precedes valid-result limits. `limit` is
1..1000; `max_chars` is0..131072 Unicode characters, counting body plus condition.
Oversized bodies are omitted intact, allowing later fitting items. The result is
`ComparisonResult(items, budget_omitted)`; omitted counts only currently available
matching notes excluded by these budgets. Empty items, particularly with omitted
results, do not prove there is no change or conflict. Presentation order is recent
creation first, without a semantic latest-value rule. No embedding/model runs.

`memory.retention` remains authoritative. Dependent notes follow their necessary
targets/support and full privacy read set. Explicitly accepted notes are the
user's independent saves and can remain readable after chat deletion. Their
endpoint locators are historical provenance, not a promise that original evidence
can still be read or that a current world value was established. A new explicit
corrected head without a comparison origin does not copy the old binding.
Ordinary M1 recall/ranking and output-use registration continue unchanged.

Correcting the comparison record means correcting its interpretation. Its quoted
left/right/condition inputs are not thereby declared false: normal correction
and `prepare_mutation(kind="correct")` affect the old comparison and its registered
outputs, retaining the original source caches and independent assertions. The
derived `memory_retirement_sources` view expresses this distinction using the
existing binding. Ordinary noncomparison facts retain their old retirement
contract; to correct those facts, use their own source/Memory entry points.
Complete `memory_sources` provenance remains authoritative for true forget and
its preview, so this distinction does not relax privacy. A later real source
revision still invalidates notes that need it. There is no endpoint-pair ban or
automatic semantic re-evaluation after a comparison is corrected.

## Discard one dependent view

```python
result = comparisons.discard(
    access, RecallReference(memory_id, original_version),
    operation_id="host-discard-1", item_id="view-1", now_ms=host_now,
)
```

Discard is a Host scope/version control action; an ordinary-only dependent note
can be discarded without lookup permission. A new action requires an active,
available dependent comparison. Explicit saves use existing user correction or
forget instead. Discard clears only this view/body/index and propagates through
registered outputs under the existing necessary-evidence lifecycle. It adds no
source exclusions, does not erase/retire the original targets, and does not remove
other independent memories. It never generates a replacement or resets fees.

The transaction uses existing operations and directed invalidation. It increments
the target version exactly once and records Host `updated_at_ms`, leaving source
record clocks unchanged. The operation associates the Memory, not a second
candidate adoption receipt. Exact-key replay requires the original ID/version
fingerprint and returns the original expected-version+1, even after a later user
correction; changing the request under that key conflicts. A new key on an already
unavailable note is refused. The generic content-free `operation_status` cannot
recover an expected version from its hash and reports discard version `None`;
only replay with the verified original request reconstructs the original receipt.
After true forget, old keys return retired receipts and never revive content.

Discard is not a privacy-forget claim: original sources can still be available.
True `MemoryStore.forget` retains its preview/confirmation, exclusion, directed
privacy cleanup and retired-write contracts. See [design](design/v1-local-comparisons.md).
