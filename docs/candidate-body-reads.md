# Candidate body output dependencies (schema14)

`OutputReadSet` appends `candidates` as its fourth optional field, after the
existing `memories`, `sources`, and `outputs` fields. These are exact
`CandidateReference(candidate_id, row_version)` values for pending bodies the
consumer actually read. Candidate edges contain metadata only. They do not
replace source reads or publish a candidate as a Memory. Source-only
`EvidenceDelivery` continues to return only the original records it delivered.

```python
reads = store.capture_read_set(
    access, candidates=(candidate_ref,), sources=evidence.read_set.sources,
    now_ms=now_ms, purpose="lookup", review_pending=True,
)
store.register_output_use(
    access, reads, source=answer_source, now_ms=now_ms,
    purpose="lookup", review_pending=True,
)
```

Direct body capture and registration both require explicit lookup review.
Registration rechecks the exact pending version inside its write transaction.
Captured references cannot be registered after invalidation, rejection,
acceptance, publication, or another version change. Exact replay is idempotent;
changing an already registered output's direct read set is rejected.

Lookup history keeps recorded candidate ancestry without another review flag.
Ordinary use remains forbidden through outputs and later formation sources;
lookup review grants no execution authority. Candidate and parent source scope
always constrain derived outputs. The legacy `recall_use_dependencies` Memory
projection raises `unified_read_set_required` when candidate or source ancestry
would be lost. Use `capture_read_set(outputs=...)` for mixed history.

Retiring a candidate version retires its known body readers and descendants.
A newly accepted or published Memory has its own existing reference contract;
old candidate edges never rebind to it. Privacy exclusions cover actual
formation inputs even after bodies have been cleared, while ordinary lifecycle
retirement follows declared evidence coordinates and preserves independent
branches. Schema13 and older databases upgrade transactionally to schema14;
no existing output receives an invented candidate edge. The persistent Host
example forwards `review_pending` for direct body registration.
