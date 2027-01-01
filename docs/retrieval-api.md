# Original lookup and pending review · Eidema 0.2 Alpha

`Retrieval(store)` provides two explicit, purpose-separated search entrances over
the existing `MemoryStore` owner. `lookup_sources` returns permitted original
records. `review_candidates` returns unreviewed proposals marked `pending`.
Neither adopts a proposal, changes M1 recall/ranking, builds a prompt, runs a
formation/review model, starts a loop, or connects a production Host. Scope is an
access boundary, never speaker/subject attribution. The Host interprets original
authors, roleplay and source context from canonical identities.

## Assemble explicit lookup

`LookupEngine(store, source_port, clock=...)` ranks permitted originals and
saved notes with one lazily encoded query. Supply the accepted question clock
and current source coordinate to `rank`. Supply a reply token counter and its
method name to `assemble`, which returns the reference payload, the exact
`OutputReadSet`, a Host freshness token, and the groups available for supplement.
`supplement` can add a permitted adjacent original or a bounded query result.
The default first-pass budget is eight groups and 1,024 tokens. One explicitly
requested follow-up can use nine groups and up to 1,536 tokens.

The Host implements `SourcePort` and `SourceView`. These provide canonical
revision reads, positions, the originating UTC offset, and verification of all
admitted sources and prior outputs. Recheck the returned freshness token at
publication and register the returned read set with `store.register_output_use`.
Expired, missing or unauthorized versions should raise a typed conflict or
not-found error. The SDK never manufactures a missing view of a source.

Hosts can supply `choice_prompts=(rule, excerpt_rule)` for the optional
`prepare_excerpt_choice` and `apply_excerpt_choice` flow. A choice can nominate
source aliases only. The final read set keeps every source sent to the selector,
including sources left out of its choices. The Host owns sending the request,
the role prompt, and formatting of the final answer.

In a selector response, each list in `groups` names the originals needed
together for one fact. A `release_group` request cannot remove one member of
a fully delivered joint selection, even when the initial ranking already
contained those originals. Independent originals remain eligible for release.

When compact JSON still exceeds the first budget, the SDK keeps whole groups
in selector order. For an explicit user lookup it can defer the first remaining
group that fits alongside the visible originals under the 1,536-token limit.
If no group fits initially, the SDK looks through the baseline in rank order
for one independent original to use as a prefix. It skips all members of the
selected groups and aliases marked `unresolved` by this proposal. The prefix
counts toward the limit of eight distinct originals in the follow-up.
If none qualifies, the first pack can have no records
and a complete `deferred_group`. The Host can skip drafting from an empty
pack and call `supplement` with `user_requested=True` and `action=None` to
revalidate and deliver that group using the single follow-up read. Use
compact JSON when `pack.compact` is true.

The optional `unresolved` list describes uncertain attribution for this
selection only. A record cannot appear in both lists. An invalid proposal
or a selection with no deliverable group retains the original baseline.
The SDK keeps the selector's full read set, including unresolved originals.
Independent queries can still retrieve them under the usual permissions.

## Offline ONNX embeddings

Install `eidema[onnx]` and construct `eidema.onnx.OnnxTextEmbedder` with local
model, tokenizer and tokenizer configuration files. Supply a model version,
dimensions, token budgets, and any query/document prefixes. The supported graph
uses int64 `input_ids` and `attention_mask` and returns a pooled sentence tensor
at `output_name`. Inference is CPU-only. The adapter applies right padding and
L2 normalizes the vectors in float32. It keeps passages lossless and reserves
the query budget for the current question before adding prior context. A Host
selects and verifies weights, licenses, and any pinned dependency versions.

## Share query encoding across indices

A Host that searches saved notes and permitted originals for the
same question can use `store.prepare_lookup_query(question)` and pass the
returned `lookup_query` to both `Retrieval.lookup_sources` and `store.recall`.
Pass the same question and optional recent context to both searches.

The query is bound to one Store and the model that was current at preparation.
It is encoded only if an eligible vector search needs it, under that search's
existing lock and wait budget. Both searches keep their own scope, purpose and
fallback coverage. If the model changes, the prepared query cannot claim scores
from it. A Host combining results can check `model_is_current` and use
`passage_splitter()` for matched excerpts from the same model. Create a fresh
query for each lookup.

## Pin and materialize a permitted original

```python
from eidema import Maintenance, Retrieval, SourceChange, SourceSpan

maintenance = Maintenance(store)
retrieval = Retrieval(store)
source = SourceSpan("host-chat", "message-1", 1)
maintenance.register_stream(access, "committed-chat", scope)
maintenance.append_changes(access, "committed-chat", [
    SourceChange(1, source, "upsert", False, "lookup-policy-1",
                 recorded_at_ms=20, lookup_allowed=True),
])
fixed = maintenance.lookup_input(access, "committed-chat", source)
reference = retrieval.materialize_source(access, fixed, host_canonical_text)
result = retrieval.lookup_sources(access, "search words")
```

The Host supplies canonical text for the exact current whole-record revision.
Eidema reads no Session, file or network source. `lookup_allowed` is a Host bool
following `recorded_at_ms` (schema7 adds `derived_use_mask` after it); its default is **False**.
`formation_allowed` grants no lookup permission, and lookup permission grants no
formation permission. Old schema1..4 ledger rows migrate with lookup disabled.

`lookup_input` requires the bound stream, `AccessScope`, current upsert revision,
lookup permission, and absence of an applicable M1 exclusion or retirement. It
returns the existing `SourceInput(source, state_version, policy_revision,
recorded_at_ms)`. Materialization rechecks all these fields after lexical
preparation and before commit. The fixed reference is not a replacement source
identity. It cannot authorize a different scope, record, revision or policy.

Original text is nonempty and at most **1,000,000 Unicode codepoints**. It is
stored whole; there is no silent truncation, newline normalization or passage
replacement. Repeating the same fixed input and exactly identical body returns
the same projection. A different body for that same input raises
`source_projection_conflict`. No source-body hash remains as a tombstone.

Every effective source-state change deletes its old original projection,
including changes to revision, lookup/formation permission, policy or Host record
time. A same-metadata feed notification remains idempotent. Lookup revocation
followed by reauthorization requires a new fixed reference and newly supplied
Host text. Intermediate revocation/withdrawal in one batch is not hidden by its
final state. A withdrawn revision still requires a higher revision to upsert.
Lookup-only revocation preserves already-formed candidates while their formation
permission remains valid; old in-flight formation tasks still recheck the entire
fixed state version.

## Dependent M1 purposes and registered outputs

Schema7 dependent publication uses the existing M1 memory/FTS/vector path; it
does not create another Retrieval target kind or content store. M1
`store.recall(..., purpose="lookup")` can return lookup-authorized dependent
items. Default `purpose="ordinary"` filters them before candidate/vector top-k
unless their adopted uses include ordinary. Final revalidation and versioned
output-use registration repeat that check. Management detail is not permission
to send text to a model. See [derived-api.md](derived-api.md).

An unavailable dependent's registered output revision loses its source cache,
and old source references fail materialization/delivery/index commit. Ordinary
propagation follows necessary evidence at every depth; privacy follows full
analysis read sets, including through an old tombstone. Independent co-used M1
memories and other raw input records remain valid. Correcting a dependent
conclusion retires its outputs rather than asserting that all raw inputs are
wrong. Automatic publication from a known output also inherits the current
purposes and scope of every registered parent over its full actual read set;
wider source-stream flags cannot remove that restriction. All checks use
existing versioned metadata and no model/network calls.

Schema8 formation context uses the existing source/candidate projection kinds.
The executor may materialize a permitted context source from another stream, but
formation permission does not grant raw lookup. Each original retains its own
source-stream scope; candidates retain their task output scope, bounded by every
input and known output parent. Targeted indexing and metadata-only recovery use
all fixed task inputs, including context, and never advance that source's cursor
or generate a new response. No relation view or semantic-quality claim follows
from indexing an auxiliary source. See [formation context](design/v1-formation-context.md).

Known output originals also check every parent's current version, availability,
lookup purpose and scope against the original's own source-stream projection
scope. A private parent cannot be exposed through surface shared source flags.
`lookup_source_not_found` covers unavailable projections consistently in pinning,
materialization, detail, indexing and recovery, including unsafe historical caches.
The executor may still form legally within a private task while skipping that
separately unqualified raw projection; it does not broaden or disable formation.

Source and candidate index work share final delivery qualification before split,
each passage callback and vector commit. Global maintenance uses the existing
document/task scope metadata; it does not invent a Host character identity or
grant an external caller new access. Public reads still require `AccessScope`.
Unqualified historical projections are reported stale and skipped before valid
document limits, preserving progress for later legal items. Pending candidate
reads use the same evidence/privacy/history-scope contract as explicit review.

## Materialize authoritative pending candidates explicitly

```python
from eidema import Candidates

candidates = Candidates(store)
pending_references = candidates.pending_index(access, limit=100)
if pending_references:
    review_references = retrieval.materialize_candidates(access, pending_references)
review = retrieval.review_candidates(access, "review topic")
```

`materialize_candidates` freezes 1..100 distinct `CandidateReference`s, reads
current pending body/condition from the database and rechecks row versions at
commit. Callers cannot replace candidate text. It does not re-run the already
completed formation task's cursor check. All projections in one call commit
atomically; a stale member rejects the whole batch.

After materialization, `Candidate.index_state='ready'` means **review projection
exists**; `pending_index` no longer returns it. Candidate `state` and
`review_state` remain `pending`. The projection's own `index_state` independently
describes its vector cache. A materialized candidate can have working FTS and no
model/vector. None of these states means adopted or automatically usable.

After the Host explicitly confirms `Candidates.accept` or `reject`, the same
transaction removes that candidate's review projection, FTS and vectors and
clears its authoritative body/condition. Terminal states are `accepted` and
`rejected`, distinct from source-invalidated proposals. Old references and late
index computations cannot recreate the projection. Accept creates a normal
explicit M1 item using M1's existing search/index pipeline; retrieval itself
still does not adopt or infer a decision. Reject preserves original-source
projections and pending siblings. Acceptance also preserves original projections
until their ordinary source/policy lifecycle or a memory mutation removes them.

Accepted multi-source origins reference the one candidate evidence graph.
Correction retires every support and transition in the shared origin relation,
so whole-record `lookup_input` and rematerialization cannot expose a retired
source. Forget excludes all true evidence and known outputs, clears their
original caches and pending derived work, and preserves unrelated sources.
Schema5 migration retains existing retrieval UUIDs, FTS and vectors while the
candidate authority table gains explicit terminal states.

## Shared bounded indexing and cache lifecycle

`retrieval.run_index_batch(limit=8, max_chunks=128, retry_failed=False)` processes
at most 1..100 documents and 1..4096 chunks. It uses the store's injected Embedder,
sole connection, index lock and query-priority embedding gate, shared with M1.
Splitting and embeddings run outside the database lock/write transaction; the
resource is yielded after each chunk. No model is instantiated or downloaded.

Chunks must be nonempty strings concatenating exactly to complete body plus an
optional newline and condition. Vector count, configured dimensions, finite
values and nonzero norm are checked before atomic commit. Commit rechecks the
projection identity/version and the same model instance, version and dimensions.
A deletion, ABA or model swap cannot receive late vectors. Failures store only
`embedding_failed`; failed work needs explicit `retry_failed=True`. The result
reports `attempted`, `indexed`, `failed`, `stale`, `busy`, `chunk_limited` and
`documents_omitted`. An oversized first document fails without partial vectors;
a later document that cannot fit the remaining chunk budget stays pending.

Not loading a model, or `configure_embedder(None)`, preserves persistent vectors
while making semantic query execution unavailable. Reopening/preheating with the
same version and dimensions, even a new instance, reuses completed caches. A new
instance still invalidates **in-flight** computations by identity. A real version
or dimension change removes incompatible vectors and marks projections pending;
FTS, candidate materialization and candidate review state remain. Host version
labels must identify immutable embedding semantics; configure via the store.

## Search, budgets and coverage

Both query entrances accept `limit=8` (1..100), `max_chars=4096` (0..1,000,000),
`candidate_limit=100` (1..1000 **per channel**), `max_vectors=100000`
(0..1,000,000), `recent_context=()` (at most 100 strings / 1,000,000 codepoints)
and `query_wait_ms=250` (0..60000). Current query length uses the store's
`max_text_chars`. The current query is passed first to `Embedder.prepare_query`
with history as optional context; there is no model-based pronoun rewriting.
If the current scope/purpose has no ready vectors, or `max_vectors=0`, no query
embedding is performed; available FTS and precise coverage are returned directly.

FTS5 uses existing deterministic Latin/CJK terms, literal OR query terms and
external content. Semantic search uses scoped 256-row NumPy matrix batches,
maximum cosine per document across chunks and stable document order for ties.
Semantic candidates rank first; lexical-only supplements follow. Weak lexical
matches cannot consume a semantic candidate's pool. There is no default short
scan timeout, calibrated admission threshold, ANN service or permanent vector
cache outside SQLite. These entrances do not change M1's independent policies.

`RetrievalResult.items` contains complete bounded bodies with scope, canonical
source or candidate reference, candidate evidence, `original`/`pending` label,
semantic score when calculated and lexical-match evidence. A body plus condition
that does not fit the remaining character budget is omitted whole; later smaller
items can still fit. Source text is evidence of what was recorded, not a claim
of objective truth. A cosine score is ranking evidence, not adoption permission.

Coverage reports:

- `eligible_targets`, `materialized_documents`, `unmaterialized_targets`: current
  permitted source states, or pending candidates, compared with local caches.
  It never claims to search all Host history or not-yet-formed candidates.
- `indexed_documents`, `pending_documents`, `failed_documents`: exact materialized
  cache states for the configured model. With no model loaded, persisted ready
  caches still count as indexed, and are **not** relabeled pending rebuild.
- `semantic`: `ready` or `partial` when the resource ran, `unavailable` when no
  model is loaded, `busy` when the shared resource wait expires, `failed` for a
  query/scan failure, `changed` for a model swap, or `empty_query`. FTS remains
  usable on degradation. Empty items with coverage distinguish no hits, no
  materialization, incomplete vectors and budget omissions.
- `scanned_vectors`, `scan_limited`, `vectors_omitted`: exact bounded scan
  coverage. A truncated scan cannot report full semantic readiness.
- `lexical_pool_omitted`, `semantic_pool_omitted`: candidates omitted **within
  each channel**. Channels may overlap, so these are not additive unique-document
  omissions. Their retained union may contain up to twice `candidate_limit`.
- `budget_omitted`, `invalidated_omitted`: retained-union items omitted by final
  result/body budgets or no longer valid at final assembly.

## Versioned reading, invalidation and erasure

Public `RetrievalReference(document_key, target_kind, target_version)` uses a new
UUID for each materialization. Integer AUTOINCREMENT rowids remain internal FTS
keys; neither cross-store rowid collisions nor deletion/recreation can redirect
an old public reference. This is identity binding, not a secret authentication
token. Scope and current authority are always checked separately.

`detail(access, reference)` reads a complete currently valid item or raises
`retrieval_document_not_found`. `revalidate_sources` and `revalidate_candidates`
accept references or returned items, with `limit`/`max_chars` budgets. They ignore
caller-supplied body, condition, labels and scores, read current database content,
and reject a reference of the wrong purpose. They perform no relevance query and
return no inherited semantic score. Unrelated global `change_seq` changes do not
discard valid results. Final search assembly performs the same current check.

Source-state changes, exclusions and candidate invalidation delete affected
body, lexical projection, FTS terms and vector BLOBs in the authority mutation's
transaction. Any same-revision retired fragment blocks its whole original
projection. Disjoint independently evidenced candidates retain the existing
precise retirement rule; privacy/formation revocation still purges candidates
using the full formation read set. Independent sources and M1 memories retain
their own existing lifecycle. There is no second permission authority.

Both FTS tables use secure-delete. Deletion sets existing `cleanup_pending`;
controlled FTS optimize and same-connection TRUNCATE cleanup report busy readers
and recover on reopening. `MemoryStore.rebuild_fts()` rebuilds both FTS tables
from existing projections. Deleted source text requires fresh Host delivery;
deleted candidate projections can be rematerialized only while the authoritative
candidate remains pending. Cleanup covers managed SQLite files, not Host
backups, filesystem snapshots or already returned objects.

Schema5 transactionally rebuilds the actual schema4 candidate CHECK and evidence
foreign-key graph to permit materialized `ready`, preserves pending/invalidated
rows, fingerprints, versions, tasks and budgets, and adds lookup defaults and
three projection tables. Migrations from real schemas1..4 and rollback paths are
covered by synthetic local tests.
No model-quality, Jina, 200 ms end-to-end, production-chat or external-provider
claim follows from deterministic Embedder channel tests.


## Targeted indexing for a bounded executor

`run_index_batch(access=..., references=(RetrievalReference(...), ...), ...)`
filters exact document identity/type/version and current scope/eligibility
before applying `limit`. Commits retain their current-version checks. Empty
references index nothing; omitted references preserve the original global API.
The [bounded executor](executor-api.md) passes only its pending-review / optional
raw references, independently of its adopted M1 channel, so other scopes' work
is not embedded incidentally. Postprocessing item/chunk limits and busy/missing/
failed embedding states stay observable. No model is loaded or downloaded.

Optional permitted raw materialization may survive failed formation. Raw vector
work remains independent: executor resume recovers existing task projections
from fixed-input metadata refs, including after empty/failed formation, without
another SourceReader/generate call. Current gates and per-source lookup checks
still apply; completed refs do not consume another index batch slot. Formation-
disabled but lookup-enabled sources still use this separate Retrieval entrance.
Done task recovery reuses the existing task and does not issue Provider generation.
