# Durable source delivery (local schema 13, isolated Host)

`SourceOutbox` is optional metadata storage inside a Host-owned SQLite database.
It closes the source-commit/delivery seam for a Host that can atomically write its
canonical records and `SourceChange` events in the same transaction. It is not a
scheduler or a source body store. Construction/import opens no database, starts
no thread and performs no SQL/network/model work.

```python
from eidema import SourceOutbox, Maintenance, SourceChange, SourceSpan

outbox = SourceOutbox(host_connection)
host_connection.execute("BEGIN")
try:
    outbox.initialize("committed-chat", scope)
    host_connection.commit()
except BaseException:
    host_connection.rollback()
    raise

# The Host chooses a stable source identity, revision and consecutive position.
host_connection.execute("BEGIN")
try:
    host_connection.execute(
        "UPDATE canonical_records SET body=?, revision=? WHERE record_key=?",
        (canonical_text, 2, "message-1"),
    )
    outbox.append("committed-chat", [
        SourceChange(1, SourceSpan("host-chat", "message-1", 2),
                     "upsert", True, "policy-1", recorded_at_ms=20,
                     lookup_allowed=True, derived_use_mask=3),
    ])
    host_connection.commit()
except BaseException:
    # A failed append does not commit/rollback the Host's canonical write. The
    # Host must roll back its entire source transaction before reporting failure.
    host_connection.rollback()
    raise

receipt = outbox.deliver(access, Maintenance(store), "committed-chat",
                         "qualified-pipeline", limit=100)
```

The Host creates its canonical table; the example does not define a production
record schema. `tests/synthetic_host.py` is a compact reference Host with its own
synthetic records, explicit transaction, reader and permitted source projection.
It uses the public `lookup_input` / `Retrieval.materialize_source` contracts.
Amadeus currently persists JSON Session snapshots, which are not an atomic
durable change feed. Real Session commit integration is unimplemented. This
slice does not read, rewrite or migrate production Session/memory data.

## Transaction and journal contract

`initialize(stream_id, scope)` creates two Host tables and permanently binds a
stream's exact scope. `append(stream_id, changes)` accepts the same metadata-only
`SourceChange` list/tuple contract as `Maintenance.append_changes`, maximum 1000.
Both require a caller-owned transaction. They use a private savepoint for batch
rollback and never commit, roll back or close the outer transaction. They do
not change connection PRAGMAs or the connection row factory. Even initialization
is transactional; the helper never calls SQLite `executescript`.

Positions begin at 1 and are consecutive within a stream. Exact same-position
metadata replay is idempotent. A gap, reordered/conflicting replay, invalid
batch/bound or scope rebinding rejects the entire helper batch. Canonical source
revision and permanent source-stream ownership are validated by the receiver's
existing ingest contract. Outbox rows are immutable through this API. Direct
Host SQL that rewrites/deletes them violates the contract.

Only source identity/revision, action, permission/policy and clock metadata are
journaled. Identifiers and policy labels must be content-free. No text, quote,
body hash, candidate, sender ACK or copy of the canonical fact is stored here.
Revoke/regrant/withdraw transitions each retain their ordered event; they are
never replaced with a latest-state snapshot. The helper never reads a current
source body to reconstruct an event. There is no pruning, source scan,
checkpoint manager, background dispatch or retry loop.

## One bounded delivery

`deliver(access, maintenance, stream_id, pipeline_version, limit=100)` accepts an
integer 1 through 1000 and refuses any open Host transaction, so uncommitted
canonical writes cannot be published. The caller owns serialization across
canonical writes, delivery and memory consumption. Concurrent unsynchronized
writers or source readers are outside this helper's contract.

Delivery uses public `register_stream`, `progress` and `append_changes` calls.
`received_position` is the acknowledgement truth. No sender ACK is persisted;
a crash after receiver commit or a lost return reconciles using receiver state
on the next call, without another logical source version, task or input. Each
positive acknowledged boundary is first replayed through `append_changes` for
exact metadata equality. A missing/different boundary or receiver ahead of the
Host journal raises a visible conflict. Checking one overlap is not verification
of the entire historical prefix: the Host must preserve its immutable journal
and stable stream identity when restoring backups.

`SourceDelivery` returns `stream_id`, `committed_position` (Host journal high
water), `receiver` (`StreamProgress`), `delivered` (newly submitted event count,
excluding the validation overlap), and `caught_up`. A call delivers at most
`limit` new events plus one idempotent overlap. The result's three progress
claims are distinct:

| Value | Meaning |
| --- | --- |
| `caught_up` | The receiver has this serialized committed Host prefix; no pending permission transition is concealed. |
| `processed_position` | Formation work is terminally handled through this cursor, including explicitly abandoned work. |
| Successful formation coverage | Requires inspecting the task ledger and all abandoned ranges; neither progress field alone proves it. |

If a prefix remains, `caught_up=False`; the caller decides when to invoke another
bounded delivery. The reference Host refuses memory consumption until caught up,
delivering withdrawal/policy changes before source projection regardless of
warm/cold/model opportunity. Actual access remains checked on the existing
source-policy, eligibility and forget paths. An outbox alone cannot make
cross-store revocation immediate: production consumers need a Host serialization
and authority-delivery barrier before reading memory.

This is an isolated durable Host-to-Eidema path and finite failure-resolution
foundation. Real Host commits, continuous scheduling, semantic adoption quality
and unified held-out acceptance remain separate work; no automatic publication
of model statements is authorized by a green engineering suite.
