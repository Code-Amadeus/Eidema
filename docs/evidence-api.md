# Complete declared evidence and output read sets

This local API assembles the complete canonical records named by authoritative
evidence. It does not certify a statement, repair missing citations, adopt a
pending proposal, call a model, send a payload, or infer event dates. The Host
owns canonical projection identity, Reader metadata, receiver authorization,
actual consumer inputs and immutable output identity.

```python
from eidema import EvidenceDelivery, EvidenceLimits, RecallReference

result = EvidenceDelivery(store).assemble(
    access, [RecallReference(memory_id, row_version)],
    purpose="lookup", limits=EvidenceLimits(
        max_sources=8, max_chars=30000, max_bytes=90000, max_tokens=12000),
    reader=host_reader, authorized=receiver_is_allowed,
    count_tokens=local_tokenizer_count, now_ms=host_now_ms,
)
# Only result.payload is consumer text. groups/read_set/record_inputs are Host
# metadata; do not append them to a prompt outside the measured payload.
```

`reader.read(SourceInput, max_chars=..., max_bytes=...)` returns `SourceContent`
for that exact whole record, with Host-known `speaker_role`/`speaker_ref` or
unknown values. These are sender metadata, not identification of people inside
quotations. `SourceContent` remains importable from `eidema.executor` and the
package root; its shared definition lives in `models`.

`references` is an ordered list/tuple of `RecallReference`, `CandidateReference`
or already pinned `SourceInput`. Necessary support/transition coordinates,
including comparison endpoints, come from authority tables. Caller-modified
statements or evidence DTOs are not accepted. `CandidateReference` additionally
requires `review_pending=True`; only current pending proposals can use that
explicit lookup-review path. No proposal state changes. A Memory must be
current and lookup-eligible. A source must independently retain raw lookup
permission; derived ordinary permission grants no raw access.

## Preflight and output lineage

As of 0.2.0a2, `EvidenceDelivery.can_deliver(access, reference)` checks
whether a lookup reference has a current plan in the Store. It reads no
canonical body and reserves no delivery capacity. To filter ranked notes
before the return quota, use it as a trusted `MemoryStore.recall`
`reference_filter`. Apply the normal Host freshness check at actual delivery.

`store.resolve_output_ancestry(access, outputs, purpose="lookup")` returns the
resolved `read_set` and exact `current_outputs` to recheck against native
Host records. Use `purpose=None` when checking lineage without granting a new
use. `store.output_read_set(access, output)` inspects the sealed direct reads
for a current output revision. `store.filter_output_read_sets` returns the
still-valid, memory-only history allowed for ordinary recall. Keep the Host's
own checks of its pending withdrawals, source versions and receiver authority.

The initial API supports raw delivery and all history inheriting raw reads only
for `purpose="lookup"`. `ordinary` fails explicitly. Memory-only M1 ordinary
use continues to work. All external receiver/use permission must be supplied by
the trusted `authorized()` callback, which must return exactly `True`. Denial
and callback failures occur before Reader body access. The callback is checked
again during reading and before returning the result. Reader and token-counter
callbacks execute outside database write transactions.

Each reference is an indivisible group. All necessary full records must fit;
otherwise `EvidenceGroup.status` is `omitted` or `unavailable`, with a content-free
code. A later group can still fit. Same-version records shared by groups appear
once, but each group's highlights remain separate. A Reader failure for the
same snapshot is reused within the assembly, without an implicit retry.

The fixed JSON contains only complete selected groups, `g0`/`s0` batch aliases,
record text, sender metadata, recorded-time labels and half-open codepoint
highlights. Database identities, policy IDs, Memory/candidate IDs and raw clock
integers remain Host-side. `record_inputs[n]` maps `sN` to its fixed source
snapshot; a complete Host group carries its `group_id` and original reference.
Unavailable/omitted diagnostics are outside consumer JSON. The marker
`completeness="declared_material_only"` expressly makes no sufficiency claim.

All four output budgets are explicit. `count_tokens(final_json)` is a required
local callback returning a nonnegative integer, not an implicit estimate. Chars,
UTF-8 bytes and tokens include every delivered JSON field and metadata value.
No record is truncated. Even the empty JSON must fit. Independent total Reader
limits (`read_sources`, `read_chars`, `read_bytes`) and `max_references` bound
input work; no model, embedding, thread, timer or scheduler is created. Exceptions
from callbacks are converted to body-free codes. Source/selection snapshots are
rechecked at the end, so a read/count callback cannot publish stale material.
The result is a snapshot, not a permission lease; output registration must still
recheck after the consumer finishes.

Only the whole records actually selected into JSON appear in
`result.read_set.sources`. Fetched but omitted records and unselected formation
context do not. A Memory used only to select evidence is revalidated during
assembly but is not reported as Memory text read by the consumer. The Host must
explicitly merge any other Memory bodies or history it actually delivers.
Eidema cannot detect a Host changing canonical text under the same immutable
projection identity; existing quote coordinates are checked against the Reader
record, including bounds and uniqueness, under that Host contract.

## Record time

`format_recorded_time(ms)` is a pure integer/UTC formatter returning
`RecordedTime(status, utc)`: known timestamps use an ISO UTC `Z` label, `None`
is unknown, and valid SQLite integers beyond the date renderer range are
`out_of_range`. Invalid values raise `invalid_recorded_at_ms`. Millisecond
precision is retained when present. For example `1793088240000` becomes
`2026-10-27T08:04:00Z`. Device timezone and execution time are never substituted.
Words such as “today”, “Sunday” or “if tomorrow is windy” remain unchanged.
This is recorded time, never an event-time assertion or Schedule authority.

## Atomic output registration and history

```python
reads = store.capture_read_set(
    access, sources=result.read_set.sources,
    memories=memory_references_actually_delivered,
    outputs=immutable_history_spans_actually_delivered,
    now_ms=host_now_ms, purpose="lookup",
)
# Consumer work happens outside the store. Before first delivery of its result:
store.register_output_use(
    access, reads, source=whole_immutable_output_span,
    now_ms=host_now_ms, purpose="lookup",
)
```

`OutputReadSet(memories=(), sources=(), outputs=())` holds direct reads, not a
flattened second authority ledger. The unified ancestor validator follows
registered historical outputs, even when only a fragment was projected, and
checks all inherited Memory versions, raw snapshots, scope and permission.
Unknown history has no known output dependency; the Host still owns its actual
history projection policy. The `outputs` field contains known whole registered
output identities. It can be captured before an output enters a source feed.
Later broad feed scope or use flags cannot widen its ancestor restrictions.

Registration requires a nonempty read set and a whole immutable output
`SourceSpan`. It validates all direct and inherited dependencies and writes
Memory, raw and historical-output edges in one transaction. Exact complete-set
replay is idempotent; additions, omissions or changed versions conflict with
`recall_use_source_reused`. An output already represented by legacy
`recall_uses` is also sealed, even without a new header. In particular the old
Memory-only registration API cannot append to or shrink a new mixed binding.
The old Memory-only resolver raises `unified_read_set_required` upon encountering
raw dependencies instead of returning a partial/empty answer.

New direct raw/history collections are limited to 1000 combined references;
the ancestor and invalidation walks are limited to 10000 identities. A
prospective output root is counted before insertion, so an accepted output is
immediately revalidatable under the same bound. Exceeding a graph limit fails
the complete owner transaction. Existing accumulated Memory-reference sets
retain their M1 contract without a new dependency-count cap.

Source edits, record-time changes, withdrawal, raw lookup revocation, policy
changes and privacy exclusions invalidate the appropriate outputs and their
successors. Ordinary changes follow necessary evidence; privacy also follows
full formation read sets and traverses previously ordinary-retired nodes.
Whole-record exposure covers excluded fragments outside highlights. Permission
ABA and restart cannot revive an old output. Propagation follows outputs
forward; it does not delete other independent co-used sources or explicit
Memory assets. An independently saved Memory and its Memory-only output can
survive withdrawal of the original chat. A raw-reading output cannot.
These lifecycle paths remain distinct. Ordinary revision/clock changes retire
the exact affected output version and follow necessary evidence. Permission,
policy and withdrawal changes also clear the full analysis read set and prevent
the old output version from reviving, but do not permanently exclude a new
revision built from independent valid evidence. Only explicit `forget` or
`exclude_sources` writes permanent output exclusions into the existing
`exclusions` authority. Those exclusions conservatively cover existing and late
higher revisions of the same canonical record identity without a separately
authorized mapping/projection. A privacy-cleanup marker is not a second
exclusion ledger.

`source_policy`, source retirements and mutation previews expose known affected
output coordinates for Host masking, including raw-only descendants of an
explicit Memory's origin. These are not claims to retract already displayed,
spoken, exported or externally logged text.

Schema12 adds only sealed output identities/tombstones, fixed source-read edges
and historical-output edges. Memory edges remain in `recall_uses`. No raw text,
translation, output body or content hash is stored in these relations. Migration
is atomic and preserves schema11 facts; package version remains 0.1.3. Production
database migration and Host integration are outside this implementation scope.
