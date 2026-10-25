# M1: explicit memory lifecycle and hybrid recall

Agreed implementation scope, 2026-10-26. Amadeus M0 is committed separately as
`03294e7df2a63bf09ef723d7fc193318c5a9f30e`. This document scopes implementation;
the broader persona and candidate-review design remains open.

## Deliverable

- An independently installable Eidema Python package using SQLite, consumed by
  a thin Amadeus adapter. No second authoritative memory store in Amadeus.
- An Amadeus memory panel for remember, inspect, correct and forget. The first
  entry point is explicit UI operations, not a new conversational action schema.
- FTS and default multilingual semantic recall of explicitly saved memories, combined
  under scope, lifecycle, context and resource limits. Semantic recall is a
  required default capability; lack of embeddings must be reported as unavailable or
  degraded, never silently presented as complete recall.
- Optional association with a precise, committed M0 message revision/span.
  Standalone panel entries have their own minimal save receipt. Deleting their
  original chat does not delete explicit memory.

## Authority and persistence

Host supplies the user, current Session/character/project, authorization and
clock. The UI cannot choose an arbitrary user or foreign Session scope. Support
current-character, explicitly shared-user and current-project scopes; corrections
retain the target scope. No implicit copying or scope expansion.

Remember/correct requests have stable operation and item identities; retries
return the original outcome or a retired outcome, never another memory. A reused
live key with different input is a conflict. Writes use expected row versions.
Save receipts, memories, evidence and synchronous index changes commit together.

Corrections distinguish a real change (old state superseded) from an erroneous
record (old state retracted). Inspect can show labelled history; normal recall
cannot use an obsolete value as the current one. A forgotten successor never
reactivates its predecessor.

Forget deletes managed text, receipts and derived text/vector entries and retains
only non-content identifiers/coordinates needed to block replay. No forgotten
value, body hash or prompt may survive in the operation ledger or diagnostic log.
Forget targets the chosen correction family. Known overlapping origins in another
independently saved family require a preview and explicit confirmation of the
exact affected heads/versions; no silent destructive cascade. The commit rechecks
the preview, and inaccessible linked scopes fail closed without revealing text.
Known associated source spans are excluded from subsequent Host model projections;
the chat display/archive is a separate product surface. Other unassociated
mentions/paraphrases are not claimed to have been automatically discovered.

SQLite has a single managed connection owner for writes and checkpoints; use
durable transactions and explicit FTS/page/WAL cleanup. Report pending cleanup
honestly. Persist enough state to recover interrupted cleanup and incomplete
embedding work after restart; do not introduce a generic task framework.

## Retrieval and embeddings

Store embeddings as versioned derived data associated with the same memory /
search-document identities. No external vector database. Authoritative scope,
state, evidence and exclusion checks govern both candidate retrieval and final
context assembly. FTS-only fallback remains available with explicit coverage.

Use a multilingual embedding capability, initially compatible with the existing
multilingual-e5-small direction (query/passage prefixes and normalized vectors).
Keep the provider replaceable through a small actual-use interface. Do not require
the character-knowledge FAISS corpus to use memory. Local model loading/indexing
must be bounded and off the conversation event loop; no implicit model download.
Handle long memory text explicitly, without silently truncating embedding input.

Index work may finish after a successful save. The panel distinguishes durable
save from semantic-index readiness. Index jobs recheck version, scope and
exclusion before committing. Changing or forgetting memory invalidates old
vectors immediately, including results still being computed.

Keep memory in a separate user-reference area of the Host frame, outside system
persona and execution rules. Do not change Host language/TTS/permissions via
memory text. Read-only recall can run before turn acceptance; mutations cannot.
Host rechecks validity before use; retrieval errors do not fail ordinary chat.
Already transmitted external-model content cannot be retroactively removed.

## Acceptance

1. Create, inspect and recall a saved memory across Session changes and process
   restart; repeated requests create neither another entry nor another receipt.
2. Two independent items can be corrected/forgotten separately. Stale edits and
   conflicting operation-key reuse are rejected without partial mutation.
3. Change and error-correction produce distinct, inspectable histories. Normal
   recall never reuses a retracted/expired predecessor as the current value.
4. A forget survives restart, retry, FTS/vector rebuild and late index results.
   Associated prompt-history spans are excluded while unrelated text remains.
5. User/character/project isolation applies before top-k and before returning
   content; shared entries have one current lifecycle.
6. Retrieval combines lexical and semantic candidates, including synthetic
   Chinese-query/Japanese-memory cases with a controlled embedder. Real local
   model smoke checks are separate and reported as run or not run; no benchmark.
7. The UI shows durable operation outcomes, conflicts, indexing/degraded state
   and cleanup status. It does not claim success before a commit or expose raw
   internal errors. Scope changes refresh data and stale responses cannot update
   the wrong Session panel.
8. Missing optional dependencies or disabled memory leave existing Chat usable.
   Tests use temporary stores and synthetic content, never real user Sessions.

Out of scope: natural-language mutation proposals, automatic formation, warm-path
persona reasoning, candidate adoption/standing rules, relationship growth,
schedules, automatic semantic conflict resolution, benchmark runs and a custom
benchmark. License selection and public release remain separate decisions.
