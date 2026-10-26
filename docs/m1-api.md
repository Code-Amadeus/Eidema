# M1 Python contract

Eidema 0.1 implements explicit memories only. Raw chat search, automatic formation,
candidate review, standing instructions and persona growth remain deferred. The
approved [M1 scope](m1-scope.md) governs the older design proposals.

Install into a Python 3.10+ environment with `python -m pip install -e .`. Core
requires NumPy and SQLite with FTS5 secure-delete (SQLite 3.42+). The tested runtime
is Python 3.12 / SQLite 3.49.1. `pip install -e '.[local-embeddings]'` adds the
optional local e5 adapter dependencies; installing dependencies and obtaining
model weights are explicit deployment actions, never runtime downloads.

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
the original chat. A new source revision cannot blindly inherit old coordinates.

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
  entries derived from origins of superseded/retracted memories. The `source` is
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
  previews the exact active target's origin and ID; a fresh forget previews all
  affected origins and active heads, with the same confirmation checks as
  `forget`. This read is not a reservation. Host durably records these exact
  content-free coordinates/IDs before calling the mutator, which rechecks its
  invariants transactionally. Existing retirement lineage is in `source_policy`.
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
`embed_query` still rejects oversized unprepared input. The optional Torch-backed adapter is the
initial deployment; a Torch-free ONNX adapter/packaging remains follow-up work.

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

`recall(access,query,*,now_ms,limit=8,max_chars=4096,recent_context=(),minimum_semantic_score=None)` returns
`RecallResult(candidates,coverage,change_seq)`. Both channels filter scope/state
before top-k. Vectors are versioned SQLite BLOBs; exact normalized cosine is
computed in NumPy batches of at most 256 vectors with bounded top-k state. Search
scans the entire allowed set unless its explicit scan deadline is reached; then
`scan_limited=True` and `semantic='partial'`. `scan_timeout_ms=None` requests a
complete scan. There is no arbitrary recent/ID-ordered permanent subset. Lexical
and semantic ranks combine with reciprocal rank fusion (constant 60).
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
