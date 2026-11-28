# Architecture

[![Eidema architecture showing the Host, embedded SDK and model adapters](../assets/architecture-overview-crt.svg)](../assets/architecture-overview-crt.svg)

Eidema is an embedded Python library. In Amadeus, it runs in the desktop Host
alongside Session persistence and chat coordination. Another application can
supply its own records, scopes, models, and scheduler through the same SDK.

## Ownership

| Boundary | Owns |
| --- | --- |
| **Host** | Canonical conversations, authenticated identity, character and project scope, permissions, clocks, and the timing of provider requests. The host builds the role prompt and controls output, history and speech delivery. |
| **Eidema** | Saved notes, committed source coordinates and policy revisions, candidates, operation receipts, output dependencies and scheduler checkpoints in one SQLite file. FTS5 and embedding projections can be rebuilt from authorized material. |
| **Adapters** | Embedding inference and generation. An application can choose local models, a remote provider, or lexical search alone. The host decides what can leave its machine. |

A source coordinate pins a committed revision and can identify an exact quote.
The full original remains host-authoritative. Eidema can materialize an
authorized lookup projection and drops that projection when its source state
changes. Recorded time comes from the host. Reported event time is supplied
by evidence or kept unknown. [Evidence delivery and time](design/v1-evidence-delivery-and-time.md).

## Three runtime paths

| Path | Work | Result |
| --- | --- | --- |
| **Hot** | When the Host asks for explicit recall, retrieve scoped notes and permitted originals, assemble evidence within its budget, and recheck current versions. | Evidence and a read set for the Host. The role model answers in its chat flow. A registered output can be checked again before delivery or history reuse. |
| **Warm** | After eligible messages commit, the scheduler can batch new sources for a separate formation request. The executor freezes the authorized input and accounts for its attempt. | Cited candidates. A Host decision can accept an independent save or publish a source-dependent note under an approved policy. |
| **Cold** | On a lower cadence, compare new material with relevant, permitted earlier records. | Proposed changes, corrections or unresolved comparisons for review. One comparison does not automatically replace an independent note. |

In the Amadeus Alpha integration, the retrieval adapter uses CPU Jina ONNX Q4
when the model is installed. A user can separately enable formation using
DeepSeek Flash with low reasoning. That background request uses eligible source
text and metadata. The conversation model retains its own configuration. Both
models sit behind the Host's permission boundary.

A persistent agent's general reminders and scheduled Work belong to the host.
The maintenance runtime wakes bounded memory jobs. See [scheduling
boundaries](design/persistent-agent-scheduling.md).

## Where to start in the source

| Area | Entry points |
| --- | --- |
| Note lifecycle and durable schema | [`store.py`](../src/eidema/store.py), [`schema.sql`](../src/eidema/schema.sql), [note API](m1-api.md) |
| Authorized source ingestion and recovery | [`delivery.py`](../src/eidema/delivery.py), [`maintenance.py`](../src/eidema/maintenance.py), [delivery API](source-delivery-api.md) |
| Local retrieval and evidence assembly | [`lookup.py`](../src/eidema/lookup.py), [`retrieval.py`](../src/eidema/retrieval.py), [`source_vectors.py`](../src/eidema/source_vectors.py), [`evidence.py`](../src/eidema/evidence.py), [evidence API](evidence-api.md) |
| Optional local ONNX embeddings | [`onnx.py`](../src/eidema/onnx.py), [embedding setup](retrieval-api.md#offline-onnx-embeddings) |
| Candidates and background jobs | [`candidates.py`](../src/eidema/candidates.py), [`executor.py`](../src/eidema/executor.py), [`comparisons.py`](../src/eidema/comparisons.py), [`runtime.py`](../src/eidema/runtime.py) |
| Application integration | [Persistent Host example](../examples/persistent_host.py), [integration guide](persistent-host.md), [runtime API](runtime-api.md) |

One active SDK owner manages each store. Embedding and executor work should run
off the foreground event loop. Permission checks and revision invalidation
cover the SDK's records and the output uses registered by its host.
