# M1 Python contract (local unreleased schema12)

M1 implements independent explicit memories. Local schema7 additionally
provides dependent publication of a trusted Host's already approved policy
decision; see [derived-api.md](derived-api.md). Separate facades provide
Host-authorized original lookup and pending-candidate review projections; see
[retrieval-api.md](retrieval-api.md). Automatic execution, semantic adoption
qualification, standing instructions and persona growth remain deferred. The
approved [M1 scope](m1-scope.md) governs the older design proposals.

Local schema7 also supports Host-confirmed `Candidates.accept/reject`; see
[candidate-api.md](candidate-api.md). Acceptance saves one independent explicit
M1 memory with the candidate's exact text/condition and inherited stream scope,
using an explicitly chosen M1 kind. This does not certify fact or identity.
Pending candidates remain absent from ordinary M1 recall. Original-source
revision, withdrawal or formation revocation after acceptance does not remove
the user's independent save.

`Memory.source_candidate_id` is an optional, content-free provenance reference
available in list/detail/history; use `Candidates.detail` to inspect every
support and transition coordinate. For these memories `Memory.source=None`:
there is no fabricated primary source. Old direct single-source memories keep
their existing `source` and default `source_candidate_id=None`. A correction
only carries a new source explicitly supplied by the Host; the old history entry
retains its own candidate link. `memory_sources` supplies complete provenance for
family forget. Its derived `memory_retirement_sources` projection supplies normal
correction previews/retirements and original lookup eligibility: comparison inputs
are citations, while ordinary assertion origins keep their previous semantics.
Overlap confirmation, directed output dependencies and hidden-scope failure
rules continue to apply to all actual evidence, never the unrelated task read set.

Review operations share the existing operation key namespace and recovery API.
Even a retired acceptance receipt checks its candidate stream scope. Their
fingerprints contain only decision/ID/version/kind and can remain after forget;
formation batch and ordinary M1 content-derived fingerprints are erased.

Install into a Python 3.10+ environment with `python -m pip install -e .`. Core
requires NumPy and SQLite with FTS5 secure-delete (SQLite 3.42+). The tested runtime
is Python 3.12 / SQLite 3.49.1. `pip install -e '.[local-embeddings]'` adds the
optional local e5 adapter dependencies; installing dependencies and obtaining
model weights are explicit deployment actions, never runtime downloads.

## Dependent availability and purposes

All historical memories, `remember`, `Candidates.accept` and a user's complete
`correct` remain independent `retention="explicit"` saves. The distinct
`Candidates.publish_derived` path creates `retention="dependent"`, with no user
receipt. `Memory.invalid_reason` records source/approval unavailability without
misusing assertion `state="retracted"`. An unavailable dependent retains only
metadata; `text` and condition are `None`, its version changes and FTS/vectors
are removed. Normal list/recall/index exclude it; detail/history permit tombstones.
Existing DTO constructors default to explicit retention and both uses.

`recall`, `revalidate`, `register_recall_use`, `recall_use_dependencies` and
`status` accept `purpose="ordinary"` by default, or `"lookup"`. Dependent items
must authorize that purpose before candidate limits/vector top-k and again at
delivery. Management list/detail/history do not grant model-input permission;
the Host must purpose-revalidate. Known output references cannot bypass this gate.
Dependency resolution reads metadata only. No production ranking/chat switch or
ordinary window changes accompany this API.

Correcting a dependent conclusion creates an independent explicit successor and
retires its registered outputs, not its still-valid raw inputs. Correcting an
explicit comparison likewise leaves cited inputs intact; ordinary explicit fact
correction keeps its previous semantics. Later source withdrawal can clear the old
dependent history without deleting the new explicit successor.

`ForgetPreview.memories` remains the complete linked closure. `targets` lists the
direct target's family head and linked explicit heads for one confirmation;
`dependent_targets` (default empty) separately lists automatic cascade. Actual
forget and `prepare_mutation.memory_ids` cover both groups. Cross-scope checks
remain fail-closed over every linked family, including dependent tombstones.
Automatic dependent cascades follow registered outputs only; their other raw
inputs do not become new expansion/exclusion seeds. A direct dependent target
still previews its necessary origins and related explicit assets. The same
directional seed set supplies `source_exclusions` and mutation preparation.

## Trusted boundary

All DTOs are frozen dataclasses and support `dataclasses.asdict`. Host constructs
`AccessScope(user_id, character_id, project_id=None)` from authoritative state,
checks user intent/permissions, supplies UTC `now_ms`, stable operation/item IDs,
and any verified `SourceSpan(namespace, record_key, revision, start_cp, end_cp)`.
The core checks scope consistency; it cannot authenticate an arbitrary caller.
UI input and memory text cannot choose Host identity or execution authority.

`MemoryScope(kind,user_id,character_id=None,project_id=None)` supports:

- `character`: current user and character, no project restriction.
- `project`: current user, current character and current nonempty project.
- `shared`: current user across characters/projects, explicitly authorised.

Origins identify an immutable canonical source projection and positive committed
revision. Include the projection version in the namespace/record key. Codepoint
spans are half-open; both omitted means the entire record. Host must validate the
span against its immutable source text; Eidema stores coordinates, never a copy of
the original chat in M1. The explicit Retrieval facade can separately cache an
authorized original. A new source revision cannot blindly inherit old coordinates.

### Locate a canonical source quote

`locate_source_quote(source, source_text, quote)` is a pure helper exported from
`eidema`. Host supplies a whole-record `SourceSpan` (both coordinates omitted),
its canonical source text, and a nonempty string quote. It returns a new
`SourceSpan` with the same namespace, record key and revision and the unique
quote's half-open Unicode codepoint coordinates:

```python
from eidema import SourceSpan, locate_source_quote

whole = SourceSpan("synthetic-chat/text-v1", "record-1", 1)
located = locate_source_quote(whole, "前😀日本語。", "日本語")
assert located == SourceSpan(whole.namespace, whole.record_key, whole.revision, 2, 5)
```

Matching is exact, including case, Unicode composition and line endings. The
helper does not normalize, translate, expand or fuzzily match a quote. Repeated
occurrences, including overlapping ones such as `aa` in `aaa`, are rejected.
Nonempty means the string is not `""`; a unique whitespace quote is allowed.
The helper does not classify a text's factual value.

Invalid source shapes retain the existing `invalid_source`, `invalid_identity`,
`invalid_source_revision` and `invalid_source_span` errors. A valid fragment input
raises `quote_requires_whole_source`; a non-string source text raises
`invalid_source_text`; an empty or non-string quote raises `invalid_quote`.
Missing and ambiguous quotes raise `quote_not_found` and `quote_not_unique`.
All are `MemoryValidationError` codes without source or quote text. `SourceSpan`
construction remains lazy: store methods validate shapes when they consume them.

This function opens no store or model and changes no source or lifecycle state.
Host still authenticates the identity, selects the canonical projection and
revision, and checks access, formation permission and current validity. Unique
location alone does not certify a claim's subject, semantic sufficiency or truth.

## Store and lifecycle

```python
from eidema import AccessScope, MemoryScope, MemoryStore

access = AccessScope("user-id", "character-id", "project-id")
scope = MemoryScope("character", access.user_id, access.character_id)
with MemoryStore("memory.sqlite") as store:
    saved = store.remember(access, scope, operation_id="operation-id", item_id="item-id",
                           text="A synthetic explicit preference", now_ms=1,
                           kind="preference")
    detail = store.detail(access, saved.memory_id)
```

One live managed owner is allowed per database. A content-free `.owner` file has
an OS advisory lock for the store lifetime, including across processes. All
managed writes, FTS updates and WAL checkpoints use the owner's one
connection/lock. Hosts must not write/checkpoint through other connections or
replace an online database with an old backup. Use all synchronous methods off
the conversation event loop, behind a bounded Host worker. Model work never holds
a write transaction. `synchronous=FULL` remains enabled. Owner-connection
`wal_autocheckpoint=256` regularly recycles WAL during ordinary sustained writes;
long external readers can delay recycling. Store close waits for bounded index
work and the one active embedding unit.

The operations are:

- `remember(access,scope,*,operation_id,item_id,text,now_ms,kind='fact',condition=None,source=None)`.
- `list_memories(access,*,limit=100,include_history=False,scope_kind=None,before=None)`;
  scope/state filtering occurs before pagination and the limit. The optional
  `before` cursor is a two-element tuple or JSON list
  `[last.updated_at_ms,last.memory_id]`, derived from the last returned row.
  Stable order is `updated_at_ms DESC, memory_id ASC`; the next page selects
  earlier timestamps, or greater IDs at the same timestamp. The limit remains
  bounded to 1–1000. A page shorter than the limit is exhausted; a full final page
  may require an empty next page. Refresh starts without a cursor, and consumers
  deduplicate IDs across concurrent changes; pagination does not freeze a
  snapshot. Invalid cursor shapes/types/ranges raise `invalid_list_cursor`.
  `detail(access,memory_id)` returns
  `MemoryDetail(memory,history)` in correction order, including labelled obsolete
  entries. Each `Memory` exposes `state`, `status_reason` and `row_version`.
- `correct(access,target_id,expected_version,*,operation_id,item_id,text,mode,now_ms,condition=None,source=None)`.
  `mode='change'` supersedes the old entry with reason `preference_changed`;
  `mode='error'` retracts it with reason `corrected_by_user`. New immutable memory
  IDs inherit scope and kind. Only active targets can be corrected. Obsolete text
  is inspectable history and is absent from normal recall.
- `preview_forget(access,target_id,expected_version)` and
  `forget(access,target_id,expected_version,*,operation_id,item_id,now_ms,confirmed_targets=None)`;
  see the concrete overlap rule below.
- `source_exclusions(access)` returns content-free source coordinates for the
  current user across character/project changes. Host applies them to all later
  model projections, including sources that are no longer currently visible.
- `source_retirements(access)` returns frozen `SourceRetirement(source,reason)`
  entries derived from owned assertion origins and registered output uses of
  superseded/retracted memories. Comparison input citations are excluded by
  `memory_retirement_sources`; their complete provenance remains available to
  forget. The `source` is
  a `SourceSpan`; `reason` is `preference_changed` or `corrected_by_user`. These
  content-free coordinates apply across the current user's character/project
  switches, just like known source policy. Host suppresses or clearly qualifies
  these obsolete spans in ordinary model history so an old chat assertion cannot
  silently override its correction. Raw chat display and labelled inspection may
  still show it. This adds no persisted truth, physical deletion or automatic
  overlap cascade. It is separate from irreversible forget exclusions: forgetting
  the family removes the derived retirement and retains source exclusions.
- `source_policy(access)` returns one atomic owner-lock
  `SourcePolicySnapshot(exclusions,retirements,change_seq)` for the whole current
  user, across character/project switches. It contains coordinates and reasons,
  never memory bodies.
- `prepare_mutation(access,target_id,expected_version,*,operation_id,item_id,kind,confirmed_targets=None)`
  accepts `kind='correct'` or `'forget'` and returns
  `MutationPreview(source_spans,memory_ids,replay)`. Existing operation outcomes
  are resolved before looking up a possibly deleted target. A fresh correction
  previews the exact active target's owned assertion origins, registered output-use sources and
  ID; a fresh forget previews all affected origins/output uses and active heads, with the same confirmation checks as
  `forget`. This read is not a reservation. Host durably records these exact
  content-free coordinates/IDs before calling the mutator, which rechecks its
  invariants transactionally. Existing retirement lineage is in `source_policy`.
- `recall_use_dependencies(access,sources,*,now_ms)` resolves known output-use
  sources to a deduplicated tuple of frozen `RecallReference(memory_id,row_version)`
  objects without reading or returning memory bodies. Unknown sources contribute
  no references. Partial spans are accepted: a surviving portion of a known
  whole output inherits its dependencies. A source overlapping an irreversible
  exclusion raises `MemoryConflict("recall_use_source_unavailable")`; a known
  output with any stale/inaccessible dependency raises
  `MemoryConflict("stale_memory_version")`. Capture these references from the
  actual projected history before a model call and bind its output with
  `register_recall_use`, alongside any new recall candidates actually shown.
  This propagates known answer dependencies through ordinary follow-up outputs
  and fences correction/forget during either model call. This first version
  conservatively binds the whole output to all known dependencies in its supplied
  history; it does not assert sentence-level causal use. It performs no semantic
  paraphrase discovery and creates no origin/evidence relationship. The Host
  must also compare its actual history projection and recheck context/pending
  policy before use and delivery; no memory text is automatically added to the
  model by this API.
  For outputs inheriting actual raw-source reads, this Memory-only interface
  raises `unified_read_set_required`; use the [unified read-set API](evidence-api.md)
  instead. Output tombstones can also report `output_unavailable`.
- `register_recall_use(access,candidates,*,source,now_ms)` atomically validates
  every candidate's active ID, row version and current access, then records the
  whole generated output's dependency set. `source` must be a whole-record
  `SourceSpan` (`start_cp=end_cp=None`) for the Host's actual immutable assistant
  message/revision. It returns `None`. The set must be nonempty; exact duplicate
  references are harmless. The core imposes no separate dependency-count cap, so
  the union returned by `recall_use_dependencies` remains registerable as history
  accumulates. Host input and time budgets bound the work. Candidate bodies and retrieval
  scores are not trusted or persisted. It accepts `RecallCandidate` and/or the
  content-free `RecallReference` objects. Exact source/set retries are idempotent;
  changing a source's binding raises `MemoryConflict("recall_use_source_reused")`.
  Any stale/missing/unauthorized candidate raises
  `MemoryConflict("stale_memory_version")` before partial registration. An
  excluded source raises `MemoryConflict("recall_use_source_unavailable")`.
  The registration stores no memory/output text, save receipts, operation keys
  or payload hashes, and changes no memory content/version. Host must recheck
  its context and pending source policy, and register before first delivery;
  failure must prevent delivering an unprotected answer.
- `operation_status(access,*,operation_id,item_id)` returns an existing
  `OperationResult` with `replayed=True`, or `None` for no committed key. After
  reacquiring exclusive store ownership on restart, Host uses this and a fresh
  source-policy snapshot to settle its pending projection. A missing/failed
  outcome read is not evidence that a mutation failed.
- `status(access)` reports durable active, indexed, pending and failed counts,
  semantic coverage, embedding version, change sequence and cleanup status.
- `cleanup()->bool`, `rebuild_fts()`, `close()` and context-manager lifetime.

Remember/correct return `OperationResult(status,memory_id,row_version,replayed,
index_state,cleanup_pending)`. A durable save is `saved`/`corrected` before vectors
are ready. Live operation/item key reuse with identical input returns its original
durable identity/version; different input conflicts. Clock values are not input
identity. `row_version` is the version originally written by the operation (1
for each newly created immutable ID); inspect `detail().memory.row_version` for
the current lifecycle version. Live replays recheck current scope. Row-version
conflicts fail before partial mutation. Old save/correction operation IDs return
`retired` after forget, with no content/hash stored in their ledger. Retrying the
successful forget itself returns `forgotten` with `replayed=True`. Existing v1
stores encoded forget outcomes as `retired`; the operation kind distinguishes
that successful forget on read, without a schema change. Exceptions are bounded codes in `MemoryConflict`,
`MemoryNotFound` and `MemoryValidationError`; provider errors are never logged or
persisted as raw messages.

### Forget and known overlap

Forget removes the chosen whole correction family, including old values, save
receipts, origin rows, FTS entries and vectors. A forgotten successor cannot make
its predecessor current. The core retains only opaque IDs and original source
coordinates needed to reject replay and exclude future model projections.

If another independently saved family overlaps a known source origin (same
namespace, record key, revision and intersecting spans), the core cannot safely
choose whether the user intended to delete that separate item. `preview_forget`
returns `ForgetPreview(targets,memories,source_exclusions)`, including all connected
families' current heads and versions. Disjoint spans remain independent. A whole
record origin overlaps all its spans. If a linked scope is inaccessible, preview
fails `forget_linked_scope_unavailable` without revealing its text.

Registered output uses are separate from evidence origins. Forget excludes every
known answer using the forgotten family. If one answer cites both A and B,
forgetting A excludes that answer while B remains saved. Output co-use never
links deletion targets. If a user later explicitly saves a memory with that
answer as its origin, the known derivative enters the existing preview and exact
confirmation contract. This directed rule continues through further saved
origins and their registered outputs. Correcting a memory retires its earlier
output uses with the same lifecycle reason as its origin. After forget, durable
output exclusions prevent a stale answer from being re-registered or saved as a
new origin, including after restart. Neither path promises to retract an answer
already delivered or context already sent to an external model.

The normal single-family path needs no extra confirmation. When there are linked
families, `forget` requires the user's explicit confirmation of the exact preview
`targets` (`ForgetTarget(memory_id,row_version)`). It rechecks those identities,
versions and overlaps in the deletion transaction; omitted/new/changed targets
raise `forget_preview_stale`. The UI may cancel. This does not perform semantic
paraphrase discovery or silently cascade destructive changes.

Logical exclusion commits first. The same owner then optimizes FTS and checkpoints
and truncates WAL. Foreground forget does not run full-database `VACUUM`.
SQLite secure-delete and FTS5
secure-delete are enabled with external-content FTS and transactional delete
triggers. Blocked cleanup remains `cleanup_pending` durably and is retried on
restart or `cleanup()`. A reader holding an old SQLite snapshot can delay physical
cleanup; logical recall exclusion is already effective. This does not claim
filesystem forensic erasure, backup/snapshot removal, clearing already returned
Python DTOs, deleting Host chat display, or retracting external-model requests.

## Semantic recall and bounded index work

Multilingual semantic retrieval is the default M1 channel alongside FTS; a missing
or loading embedder is an explicit degraded state, never complete recall. No
character knowledge corpus or external vector database is involved. FTS projects
Latin words and CJK bigrams; indexed single characters are queried only for actual
single-character runs. User input is compiled into bounded literal FTS terms.

`MemoryStore(path,*,embedder=None,max_text_chars=32768,scan_timeout_ms=250,
semantic_threshold=None)` opens immediately without loading a model. Attach a
Host-owned loaded resource with `configure_embedder(embedder)` offloop. Share that
resource with other Host users instead of loading duplicate models. The small
`Embedder` protocol has `version`, `dimensions`, `split_passage(text)`,
`embed_passages(texts)`, `embed_query(query)`, and
`prepare_query(query,*,context=())`. Passage chunks must be nonempty,
contiguous and concatenate to the full input; incomplete splitting fails visibly.
The version must identify weights, tokenizer, pooling, normalisation and prefixes.
A changed version deletes incompatible vectors and sets active entries pending.

`LocalE5Embedder(model_path,*,version,max_tokens=512,batch_size=8)` accepts an
already local model directory only. It uses local-files-only loading with no
remote code, CPU inference, `query: `/`passage: ` prefixes, normalized vectors and
explicit token-length checks. Long passages split at measured codepoint
boundaries without silent truncation. `prepare_query` bounds current input first,
then optional recent context, using actual tokenizer offsets and checking the
complete `query: ` prefix plus special tokens. It does not use UTF-8 bytes as
model tokens. Hosts sharing another model wrapper can reuse the exported pure
`prepare_embedding_query(tokenizer,query,*,max_tokens,context=(),prefix='query: ')`.
It needs a fast tokenizer's offset mapping for oversized input. Direct
`embed_query` still rejects oversized unprepared input. This optional Torch-backed
E5 adapter belongs to the core package. The reference Amadeus development branch
supplies its CPU Jina ONNX Q4 adapter through the same interface; see the
[versioned architecture and status](architecture-and-status.md).

`run_index_batch(limit=8,max_chunks=128,retry_failed=False)` resumes pending active
rows directly; there is no generic job framework or persisted text queue. Limits
bound items/chunks per call. A too-large first item or provider failure becomes
`failed`; later calls may explicitly retry. Each commit rechecks object version,
scope and lifecycle. Correction/forget invalidate old vectors synchronously;
late results become stale. Only one embedding unit runs at once. Indexing releases
resource ownership between individual passage calls (one chunk per model call).
At most eight queries wait for at most 250 ms each; queries have priority for up
to four consecutive units when background work waits, then indexing gets a unit.
Recall truthfully reports `busy` when bounded admission expires; no duplicate
model is loaded. Host/provider wrappers must not retain another model lock across
the whole indexing invocation.

`recall(access,query,*,now_ms,limit=8,max_chars=4096,recent_context=(),minimum_semantic_score=None,ranking='hybrid')` returns
`RecallResult(candidates,coverage,change_seq)`. Both channels filter scope/state
before top-k. Vectors are versioned SQLite BLOBs; exact normalized cosine is
computed in NumPy batches of at most 256 vectors with bounded top-k state. Search
scans the entire allowed set unless its explicit scan deadline is reached; then
`scan_limited=True` and `semantic='partial'`. `scan_timeout_ms=None` requests a
complete scan. There is no arbitrary recent/ID-ordered permanent subset. Lexical
and semantic ranks combine with reciprocal rank fusion (constant 60) in the
unchanged default `ranking='hybrid'` mode. Explicit read-only lookup can request
`ranking='semantic_first'`: all available semantic candidates sort by their raw
maximum chunk cosine before lexical-only candidates, whose order remains lexical
rank. Lexical hits cannot displace a higher-cosine semantic-only item. Ties use
opaque IDs for stable ordering. Candidate `score` retains the existing RRF
metadata in both modes; `semantic_score` is the actual cosine used to order the
semantic-first group. Neither field grants automatic relevance or use authority.
Unavailable, failed, busy, partial or scan-limited semantics remain observable in
coverage when lexical retrieval supplies some or all results. No score is
invented for lexical-only candidates.
The optional embedder `prepare_query` is invoked before query embedding. Legacy
custom embedders without it still receive the original query; they own their
input-length contract and are not automatically claimed to fit a tokenizer.

`semantic_threshold` optionally excludes cosine candidates before rank fusion;
the returned coverage exposes its value. Default `None` is rank-only selection,
not automatic admission. Each `RecallCandidate` includes `semantic_score`
(actual maximum chunk cosine when present) and `lexical_match` alongside fused
rank `score`. Rank and a lexical hit are not sufficient relevance evidence for
automatic injection. Host admission may return no candidates and should use an
explicit, bounded policy for its configured model; the core imposes no universal
gate. Revalidation retains this retrieval evidence while rereading current
authoritative content. E5 absolute scores are not probabilities; no
universal cutoff or quality benchmark is asserted by this implementation.
For automatic use the Host may supply a per-request `minimum_semantic_score`
(finite cosine in `[-1,1]`). This requires actual semantic evidence at or above
that floor **before** the final fused-rank result limit and character budget;
lexical-only or lower-cosine candidates cannot crowd out admitted semantic-only
results. Omitted/default `None` preserves explicit rank-only candidate search.
The Host still owns model/profile selection and relevance policy. The existing
constructor `semantic_threshold` remains an optional semantic-channel floor
before fusion; a lower request floor cannot restore evidence it excluded. Hosts
using request admission should normally leave the constructor floor as `None`.
Coverage is `ready`, `partial`, `unavailable`, `failed` or `busy`, with counts,
scanned vectors, deadline and character-budget omissions.

Before actual use call `revalidate(access,candidates,*,now_ms,max_chars=4096,
limit=100)`. It reads current authoritative text and rechecks identity, scope,
lifecycle and version; forged/stale DTO bodies are never trusted. Host also must
recheck its own source authorization, exclusions and actual prompt-token budget.
`max_chars` accepts a finite codepoint budget from 0 through 1,000,000 for both
`recall` and `revalidate`; the defaults remain 4096. The budget counts full text
plus any condition (conditions have a 4096-codepoint input cap). Hosts retaining
a larger internal candidate pool must budget that whole pool before applying
their smaller final context quota. For example, 16 entries with a 32768-codepoint
text limit plus 4096-codepoint conditions need 589824 codepoints.
`max_chars` is a payload bound, not a token count. Host applies its response-model
tokenizer or labels its conservative estimate, reserves ordinary conversation
space, and places memory in a separate user-reference area outside persona and
execution rules. Retrieval failure must not fail ordinary chat.

## Exclusive maintenance ownership

`source_policy_recovery_owner(path)` acquires the same nonblocking file owner as
`MemoryStore` and yields the resolved existing database path. It performs no
SQLite open, schema initialization, migration, checkpoint or cleanup. A live
owner raises `MemoryConflict("store_already_owned")`; missing and in-memory
stores raise `MemoryValidationError("recovery_requires_existing_file_store")`.

Use this context only for explicit Host maintenance: verify readable consistent
core authority and configured identity, preserve original core/policy files and
SQLite auxiliaries, then rebuild a derived policy under the held owner. The
interface does not repair core, authorize rebinding a user, or permit dropping
unknown irreversible exclusions. The Host owns those recovery decisions.

## Schema 12 (local unreleased) and read-only Host bootstrap

The local unreleased source tree, still package version 0.1.3, creates schema12.
Opening schema1 through11 with `MemoryStore` transactionally adds the required
committed-source/maintenance and pending-candidate tables and (for schema 1)
`recall_uses`, then updates `store_state.schema_version` to12. Schema12 adds
content-free sealed output bindings, exact raw source snapshots and direct
history-output edges; existing facts are not inferred or rewritten. See
[evidence-api.md](evidence-api.md). Schema3's attempt
outcome CHECK is widened without changing old outcomes or accounting.
Memory text, receipts, existing origin coordinates,
operation outcomes, exclusions and vectors are preserved. M1 API semantics
for explicit saves are unchanged; see [maintenance-api.md](maintenance-api.md) and
[candidate-api.md](candidate-api.md). Pending candidates remain outside M1
reads. Schema5 adds independent default-off source lookup permission and separate
original/pending retrieval caches. It rebuilds schema4's candidate CHECK/evidence
relationship atomically to permit materialized `ready`. Schema6 widens the
candidate CHECK for explicit accepted/rejected states, adds an operation
association/time and a candidate-origin reference, and uses `memory_sources`
for all direct/joint origin lifecycle queries. Existing schema5 retrieval
identities, FTS and vectors are retained. M1
correct/forget transactionally invalidate affected pending proposals and original
projections. Schema7 adds dependent retention/availability and fixed purposes,
default-off source derived-use permission, immutable Host policy approval and
candidate `published` state. Every previous memory becomes explicit. Its CHECK
rebuilds preserve existing evidence, UUIDs, FTS/vectors, accounting and operations;
DDL/copy failures roll back together and FK enforcement is restored. It does not
change production ranking thresholds, fusion, windows or chat switches.
Schema8 adds only the task-local `formation_inputs.input_role`, with historical
rows defaulting to `incremental`. Auxiliary context shares the fixed read set and
budgets, but never updates another source stream's processed cursor. Pending,
reserved, done and unknown schema7 tasks keep their existing IDs, quotas and
accounting; ordinary owner recovery still changes reserved eligibility to unknown.
Migration failures roll back the role column and version together. See
[formation context](design/v1-formation-context.md).
Schema9 adds only `candidate_comparisons`, with a candidate primary key, finite
comparison kind and two ordinal foreign keys into existing `candidate_evidence`.
No Memory body, evidence coordinate, source role or execution ledger is copied.
The derived SQL view `memory_retirement_sources` separates owned assertion
origins from comparison input citations. Explicit comparison correction/its
mutation preview and policy/lookup retirement use this view, leaving cited
originals intact while retiring the comparison's registered outputs. Full
`memory_sources` provenance and forget/privacy use remain unchanged; ordinary
facts retain their previous correction semantics. The view adds no fact state.
Old candidates have no comparison binding. Ordinary submission fingerprints,
identities, content, fees, source roles and search state remain compatible;
failure rolls back the new table/version atomically. Adopted comparison notes
use the existing Memory retention/purpose/availability contract. A corrected
new head without a comparison origin never inherits the old binding; see
[comparison-api.md](comparison-api.md).
Schema10 adds task `work_class` (old tasks warm), nullable attempt
`cold_dispatched_at_ms` and the per-stream/work-class active index. The existing
attempt ledger provides a single-Store rolling24h cold gate, default1/optional2;
reserved attempts keep their slots, terminal expiry uses dispatch or reservation,
and late accounting cannot refresh/refund the slot. No new cost/summary ledger;
see [cold-reflection-api.md](cold-reflection-api.md).
Schema11 adds only `formation_tasks.target_use_mask`, default0 for historical
tasks, for prospective formation planning. `target_uses=None` inherits a frozen
stream/pipeline target; explicit empty requests unconstrained planning and cannot
broaden a historical binding. Source and known-parent purposes filter selected
deltas and constrain fixed context before body access; default unconstrained
formation remains unchanged. The target grants no publication permission and
does not change explicit accept/correct/forget. All actual-read-set, requested-use
and Host-policy publication checks remain unchanged. The single field/version
migrate atomically while preserving prior controls, content, roles, fingerprints,
cold timestamps, costs, FTS and embedding rows. See
[purpose-bound formation](design/v1-purpose-bound-formation.md).
Earlier local 0.1.3 schema2 through11 implementations do not support schema12. Unsupported
versions are rejected with `unsupported_schema` before applying schema SQL.
Eidema 0.1.2's schema-1 guard rejects upgraded stores; do not downgrade or change
the version marker to force an older reader. Preserve an offline backup before
an application deployment if rollback is required.

The schema-2 output-dependency table remains content-free:

```sql
CREATE TABLE recall_uses (
    user_id TEXT NOT NULL,
    memory_id TEXT NOT NULL REFERENCES memories(memory_id) ON DELETE CASCADE,
    row_version INTEGER NOT NULL,
    namespace TEXT NOT NULL,
    record_key TEXT NOT NULL,
    revision INTEGER NOT NULL,
    PRIMARY KEY(user_id,namespace,record_key,revision,memory_id)
);
CREATE INDEX recall_uses_memory ON recall_uses(memory_id);
```

Each row represents a whole output source revision, with implicit NULL start/end
coordinates. The existing Host read-only bootstrap/recovery supports only schemas
1 and2; it must not migrate or be silently connected to schema3 or later. Host
support/deployment for newer schemas requires a separate reviewed integration. The existing
`exclusions` table remains authoritative for forgotten source policy. For schema
2 through 6, the historical retirement projection unions the obsolete-origin query
(the `memory_sources` relation in schema6) with:

```sql
SELECT u.namespace,u.record_key,u.revision,NULL,NULL,m.status_reason
FROM recall_uses u JOIN memories m ON m.memory_id=u.memory_id
WHERE u.user_id=? AND m.state IN ('superseded','retracted');
```

Schema7's authoritative `source_policy` also includes unavailable dependent
output revisions, and excludes dependent raw inputs from inferred retirements.
A Host must use that updated contract rather than copying the historical SQL.

Read `change_seq`, exclusions and both retirement channels from one consistent
snapshot, preserve user identity checks, and fail closed on unsupported or
unreadable state. After forget, deletion cascades remove only use rows for deleted
memory IDs; durable exclusions retain the output source policy. `source_policy`
remains the normal authoritative API and contains no memory/output bodies.

## Validation

`python -m pytest -q` runs deterministic temporary-store synthetic tests, including
Chinese-query/Japanese-memory semantic-only retrieval, scope prefiltering, restart,
replay, stale edits, origin ambiguity, late index results, provider failure,
vector-version changes, managed text cleanup and busy-checkpoint recovery.
Restricted Windows runners can choose an authorised temporary path with
`--basetemp .test-tmp-run`.

`PYTHONPATH=src python tests/local_e5_smoke.py MODEL_DIRECTORY --version EXACT_VERSION`
runs an explicit local-only smoke with two synthetic Japanese memories and a
Chinese query, a bounded positive/negative corpus, and code/multilingual tokenizer
limits. It sets offline environment flags, checks zero lexical hits and semantic
CN-to-JP admission, and reports synthetic scores plus known false negatives. Its
optional `--admission-threshold` defaults to the tested conservative `.84` example;
this does not install a core admission policy. See [local e5 evidence](local-e5-evidence.md).
It is separate from the test suite and is not a benchmark. No real Sessions or
paid calls are used.


## Targeted index work and executor

`run_index_batch` additionally accepts `access` and explicit versioned
`RecallReference` targets. Filtering current scope/version/availability occurs
before the batch limit; an empty target tuple indexes nothing. Omitting targets
preserves the existing global API. Late invalidation, forget and owner closure
cannot restore stale vectors. Indexing does not grant recall/delivery purpose.

The [bounded formation executor](executor-api.md) passes only its batch's memory
references and shares a per-Store nonblocking formation lock. Host resource
coordination still owns device/provider contention; no scheduler, downloader,
production policy or model SDK is installed. Current local schema12 includes
cold execution controls and optional prospective task uses; neither opens a
production chat path or changes M1 publication/explicit-save authority.
